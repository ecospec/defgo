package restyadapter_test

import (
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/defjs/defgo"
	restyadapter "github.com/defjs/defgo/adapter/resty"
	"github.com/defjs/defgo/sse"
	"resty.dev/v3"
)

type APIError struct {
	Message string `json:"message"`
}

type payload struct {
	Value string `json:"value"`
}

func readBody(t *testing.T, r io.Reader) string {
	t.Helper()
	var b strings.Builder
	if _, err := io.Copy(&b, io.LimitReader(r, 4097)); err != nil {
		t.Error(err)
	}
	if b.Len() > 4096 {
		t.Error("body exceeds test limit")
	}
	return b.String()
}

func transport(t *testing.T, name string) http.RoundTripper {
	t.Helper()
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)
	if name == "stdlib" {
		return base
	}
	return restyadapter.NewRoundTripper(restyadapter.WithTransport(base))
}

func forbiddenTransport(t *testing.T) http.RoundTripper {
	return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		t.Error("transport override was ignored")
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, errors.New("wrong transport")
	})
}

func TestHTTPContracts(t *testing.T) {
	get := defgo.GET[string, payload, APIError]("get", defgo.QuerySpec[string, payload, APIError]{
		Path: "/echo", Builder: func(value string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Query: url.Values{"value": {value}}}, nil
		},
	})
	spec := defgo.BodySpec[payload, payload, APIError]{Path: "/echo", Builder: func(in payload) (defgo.BodyPlacement, error) {
		return defgo.BodyPlacement{Body: in}, nil
	}}
	post := defgo.POST("post", spec)
	del := defgo.DELETE("delete", spec)
	fault := defgo.GET0[payload, APIError]("fault", defgo.QuerySpec0[payload, APIError]{Path: "/fault"})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/fault" {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"message":"invalid"}`)
			return
		}
		var in payload
		switch r.Method {
		case http.MethodGet:
			in.Value = r.URL.Query().Get("value")
		case http.MethodPost, http.MethodDelete:
			if err := jsonv2.UnmarshalRead(io.LimitReader(r.Body, 4096), &in); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
		if err := jsonv2.MarshalWrite(w, in); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	for _, backend := range []string{"stdlib", "resty"} {
		for _, level := range []string{"client", "call"} {
			t.Run(backend+"/"+level, func(t *testing.T) {
				rt := transport(t, backend)
				client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(rt))
				var opts []defgo.CallOption
				if level == "call" {
					client = client.With(defgo.WithTransport(forbiddenTransport(t)))
					opts = append(opts, defgo.WithCallTransport(rt))
				}
				want := payload{Value: "hello + 世界"}
				if out, err := get.Do(t.Context(), client, want.Value, opts...); err != nil || out != want {
					t.Fatalf("GET = %+v, %v", out, err)
				}
				for _, op := range []*defgo.Request[payload, payload, APIError]{post, del} {
					if out, err := op.Do(t.Context(), client, want, opts...); err != nil || out != want {
						t.Fatalf("%s = %+v, %v", op.Method(), out, err)
					}
				}
				_, err := fault.Do(t.Context(), client, opts...)
				status, ok := errors.AsType[*defgo.StatusFault[APIError]](err)
				if !ok || status.Status != 422 || status.Data.Message != "invalid" {
					t.Fatalf("status fault = %v", err)
				}
			})
		}
	}
}

func TestStreamBodyRetry(t *testing.T) {
	for _, backend := range []string{"stdlib", "resty"} {
		t.Run(backend, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.ContentLength != 7 || readBody(t, r.Body) != "payload" {
					t.Errorf("invalid stream request: %s length=%d", r.Method, r.ContentLength)
				}
				if attempts.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, "stream response")
			}))
			defer server.Close()
			var opens atomic.Int32
			var bodies []*trackedBody
			first := &trackedBody{Reader: strings.NewReader("payload")}
			bodies = append(bodies, first)
			in := defgo.StreamBody{Reader: first, ContentType: "text/plain", ContentLength: 7, GetBody: func() (io.ReadCloser, error) {
				opens.Add(1)
				body := &trackedBody{Reader: strings.NewReader("payload")}
				bodies = append(bodies, body)
				return body, nil
			}}
			op := defgo.POST[defgo.StreamBody, defgo.StreamBody, APIError]("stream", defgo.BodySpec[defgo.StreamBody, defgo.StreamBody, APIError]{
				Path: "/", Builder: func(in defgo.StreamBody) (defgo.BodyPlacement, error) {
					return defgo.BodyPlacement{Body: in}, nil
				},
			})
			client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(transport(t, backend)),
				defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Millisecond, Jitter: -1}))
			out, err := op.Do(t.Context(), client, in)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Reader.Close()
			if got := readBody(t, out.Reader); got != "stream response" {
				t.Fatal(got)
			}
			if attempts.Load() != 2 || opens.Load() != 1 {
				t.Fatalf("attempts=%d GetBody=%d", attempts.Load(), opens.Load())
			}
			for _, body := range bodies {
				if body.closes.Load() != 1 {
					t.Fatalf("request close count=%d", body.closes.Load())
				}
			}
		})
	}
}

func TestSSEPostReconnect(t *testing.T) {
	op := sse.POST[payload, string, APIError]("events", sse.BodySpec[payload, string, APIError]{
		Path: "/events", Builder: func(in payload) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in}, nil
		}, Events: sse.NewEventMux[string]().OnText("message", func(s string) string { return s }),
	})
	for _, backend := range []string{"stdlib", "resty"} {
		for _, level := range []string{"http-client", "sse-client", "stream"} {
			t.Run(backend+"/"+level, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				var calls atomic.Int32
				firstRead := make(chan struct{})
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != "POST" || readBody(t, r.Body) != `{"value":"subscribe"}` {
						t.Error("SSE POST payload lost")
					}
					attempt := calls.Add(1)
					wantID, event := "seed", "first"
					if attempt == 2 {
						wantID, event = "1", "second"
					}
					if r.Header.Get("Last-Event-ID") != wantID {
						t.Errorf("Last-Event-ID = %q, want %q", r.Header.Get("Last-Event-ID"), wantID)
					}
					w.Header().Set("Content-Type", "text/event-stream")
					if attempt == 1 {
						// End short of Content-Length to exercise reconnect after a broken stream.
						w.Header().Set("Content-Length", "10000")
					}
					_, _ = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", attempt, event)
					w.(http.Flusher).Flush()
					if attempt == 1 {
						select {
						case <-firstRead:
						case <-r.Context().Done():
						}
					} else {
						<-r.Context().Done()
					}
				}))
				defer server.Close()
				rt := transport(t, backend)
				client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(rt))
				opts := []sse.OpenOption{sse.WithLastEventID("seed"), sse.WithRetry(defgo.RetryOptions{
					MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Millisecond, Jitter: -1,
				})}
				if level != "http-client" {
					client = client.With(defgo.WithTransport(forbiddenTransport(t)))
				}
				if level == "sse-client" {
					client = client.With(sse.WithClientTransport(rt))
				} else if level == "stream" {
					client = client.With(sse.WithClientTransport(forbiddenTransport(t)))
					opts = append(opts, sse.WithTransport(rt))
				}
				stream, err := op.Open(ctx, client, payload{Value: "subscribe"}, opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Close()
				count := 0
				for event, err := range stream.Events() {
					if err != nil {
						t.Fatal(err)
					}
					count++
					if count == 1 {
						if event != "first" {
							t.Fatal(event)
						}
						close(firstRead)
					} else {
						if event != "second" {
							t.Fatal(event)
						}
						break
					}
				}
				if count != 2 || calls.Load() != 2 || stream.LastEventID() != "2" {
					t.Fatalf("events=%d calls=%d id=%q", count, calls.Load(), stream.LastEventID())
				}
			})
		}
	}
}

func TestTLSMiddlewareAndGzip(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Request") != "middleware" || r.Header.Get("X-Default") != "configured" {
			t.Errorf("missing configured headers: %v", r.Header)
		}
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Type", "application/json")
		gz := gzip.NewWriter(w)
		_, _ = io.WriteString(gz, `{"value":"decompressed"}`)
		if err := gz.Close(); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	var requests, responses atomic.Int32
	base := http.DefaultTransport.(*http.Transport).Clone()
	defer base.CloseIdleConnections()
	rt := restyadapter.NewRoundTripper(restyadapter.WithTransport(base), restyadapter.WithConfigure(func(c *resty.Client) {
		c.SetTLSClientConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})
		c.SetTimeout(5 * time.Second)
		c.SetHeader("X-Default", "configured")
		c.SetHeader("Accept-Encoding", "gzip") // Exercise Resty's decompressor, not net/http's.
		c.AddRequestMiddleware(func(_ *resty.Client, r *resty.Request) error {
			requests.Add(1)
			r.SetHeader("X-Request", "middleware")
			return nil
		})
		c.AddResponseMiddleware(func(_ *resty.Client, r *resty.Response) error {
			responses.Add(1)
			r.RawResponse.Header.Set("X-Response", "middleware")
			return nil
		})
	}))
	client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(rt))
	op := defgo.GET0[payload, APIError]("gzip", defgo.QuerySpec0[payload, APIError]{Path: "/"})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			out, meta, err := op.DoMeta(t.Context(), client)
			if err != nil || out.Value != "decompressed" || meta.Headers.Get("X-Response") != "middleware" || meta.Headers.Get("Content-Encoding") != "" {
				t.Errorf("out=%+v meta=%+v err=%v", out, meta, err)
			}
		})
	}
	wg.Wait()
	if requests.Load() != 8 || responses.Load() != 8 {
		t.Fatalf("middleware calls: %d/%d", requests.Load(), responses.Load())
	}
}

func TestClientCloneAndRequestHeaders(t *testing.T) {
	original := resty.New().SetHeader("X-Default", "original")
	defer original.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "%s|%s|%s", r.Header.Get("X-Default"), strings.Join(r.Header.Values("X-Values"), ","), r.Host)
	}))
	defer server.Close()
	rt := restyadapter.NewRoundTripper(nil, restyadapter.WithClient(original), restyadapter.WithClient(nil),
		restyadapter.WithTransport(nil), restyadapter.WithConfigure(nil), restyadapter.WithConfigure(func(c *resty.Client) {
			if c == original {
				t.Fatal("WithClient did not clone")
			}
			c.SetHeader("X-Default", "clone")
			c.AddRequestMiddleware(func(_ *resty.Client, r *resty.Request) error {
				r.Header["X-Values"][0] = "changed"
				return nil
			})
		}))
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "virtual.test"
	req.Header["X-Values"] = []string{"first", "second"}
	res, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if got := readBody(t, res.Body); got != "clone|changed,second|virtual.test" {
		t.Fatal(got)
	}
	if original.Header().Get("X-Default") != "original" || req.Header["X-Values"][0] != "first" || len(req.Header["X-Values"]) != 2 {
		t.Fatal("caller headers mutated")
	}
	res2, err := original.R().Get(server.URL)
	if err != nil || res2.String() != "original||"+strings.TrimPrefix(server.URL, "http://") {
		t.Fatalf("original client changed: %v %v", res2, err)
	}
}

func TestCancellationAndTimeout(t *testing.T) {
	for _, mode := range []string{"cancel", "context-timeout", "resty-timeout", "body-timeout", "close-cancels"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(started)
				if mode == "body-timeout" || mode == "close-cancels" {
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}))
			defer server.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			watchdog := time.AfterFunc(5*time.Second, cancel)
			defer watchdog.Stop()
			timeout := 5 * time.Second
			if mode == "context-timeout" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 100*time.Millisecond)
				defer stop()
			} else if mode == "resty-timeout" || mode == "body-timeout" {
				timeout = 100 * time.Millisecond
			}
			base := transport(t, "stdlib")
			var sentContext context.Context
			rt := restyadapter.NewRoundTripper(restyadapter.WithTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				sentContext = r.Context()
				return base.RoundTrip(r)
			})), restyadapter.WithConfigure(func(c *resty.Client) { c.SetTimeout(timeout) }))
			if mode == "cancel" {
				go func() {
					select {
					case <-started:
						cancel()
					case <-ctx.Done():
					}
				}()
			}
			req, err := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := rt.RoundTrip(req)
			if mode == "body-timeout" || mode == "close-cancels" {
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				if mode == "close-cancels" {
					if err := res.Body.Close(); err != nil {
						t.Fatal(err)
					}
					select {
					case <-sentContext.Done():
					case <-time.After(time.Second):
						t.Fatal("closing body did not cancel Resty timeout context")
					}
					return
				}
				_, err = res.Body.Read(make([]byte, 1))
			} else if res != nil {
				t.Fatal("error returned a response")
			}
			want := context.DeadlineExceeded
			if mode == "cancel" {
				want = context.Canceled
			}
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
}

type trackedBody struct {
	io.Reader
	closes atomic.Int32
}

func (b *trackedBody) Close() error { b.closes.Add(1); return nil }

func TestErrorsCloseBodies(t *testing.T) {
	boom := errors.New("middleware failed")
	for _, mode := range []string{"nil-request", "nil-url", "request-middleware", "response-middleware", "raw-response-error", "transport", "invalid-method"} {
		t.Run(mode, func(t *testing.T) {
			body := &trackedBody{Reader: strings.NewReader("payload")}
			responseBody := &trackedBody{Reader: strings.NewReader("response")}
			underlying := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				_ = r.Body.Close()
				if mode == "transport" {
					return nil, boom
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: responseBody, Request: r}, nil
			})
			rt := restyadapter.NewRoundTripper(restyadapter.WithTransport(underlying), restyadapter.WithConfigure(func(c *resty.Client) {
				if mode == "request-middleware" {
					c.AddRequestMiddleware(func(*resty.Client, *resty.Request) error { return boom })
				}
				if mode == "response-middleware" || mode == "raw-response-error" {
					c.AddResponseMiddleware(func(_ *resty.Client, res *resty.Response) error {
						if mode == "raw-response-error" {
							res.Body = nil
						}
						return boom
					})
				}
			}))
			req := &http.Request{Method: "POST", URL: &url.URL{Scheme: "http", Host: "example.test"}, Body: body, ContentLength: 7}
			if mode == "nil-request" {
				req = nil
			} else if mode == "nil-url" {
				req.URL = nil
			} else if mode == "invalid-method" {
				req.Method = "invalid method"
			}
			res, err := rt.RoundTrip(req)
			if err == nil || res != nil {
				t.Fatalf("response=%v err=%v", res, err)
			}
			if mode != "nil-request" && body.closes.Load() != 1 {
				t.Fatalf("request close count=%d", body.closes.Load())
			}
			if (mode == "response-middleware" || mode == "raw-response-error") && (responseBody.closes.Load() != 1 || !errors.Is(err, boom)) {
				t.Fatalf("response close count=%d err=%v", responseBody.closes.Load(), err)
			}
		})
	}
}

func TestGetDeleteBodiesAndHost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "header.test" || readBody(t, r.Body) != "payload" {
			t.Errorf("host=%s", r.Host)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	for _, method := range []string{"GET", "DELETE"} {
		for _, length := range []int64{7, -1} {
			t.Run(fmt.Sprintf("%s/%d", method, length), func(t *testing.T) {
				req, err := http.NewRequestWithContext(t.Context(), method, server.URL, strings.NewReader("payload"))
				if err != nil {
					t.Fatal(err)
				}
				req.ContentLength = length
				req.Host = "ignored.test"
				req.Header.Set("Host", "header.test")
				res, err := transport(t, "resty").RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				if res.StatusCode != 204 || res.Body == nil || res.Header == nil || res.Request == nil {
					t.Fatalf("incomplete response: %+v", res)
				}
			})
		}
	}
}

func TestResponseNormalization(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing=%t", missing), func(t *testing.T) {
			body := &trackedBody{Reader: strings.NewReader("")}
			var raw *http.Response
			rt := restyadapter.NewRoundTripper(restyadapter.WithTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if r.Body != nil {
					_ = r.Body.Close()
				}
				raw = &http.Response{StatusCode: 204, Body: body, Request: r}
				return raw, nil
			})), restyadapter.WithConfigure(func(c *resty.Client) {
				c.AddResponseMiddleware(func(_ *resty.Client, res *resty.Response) error {
					if missing {
						res.RawResponse = nil
						return nil
					}
					_ = res.Body.Close()
					res.Body = nil
					res.RawResponse.Request = nil
					return nil
				})
			}))
			req, err := http.NewRequestWithContext(t.Context(), "POST", "http://example.test", http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			res, err := rt.RoundTrip(req)
			if missing {
				if err == nil || res != nil {
					t.Fatalf("missing response: %v %v", res, err)
				}
			} else {
				if err != nil || res.Body != http.NoBody || res.Header == nil || res.Request != req || res == raw {
					t.Fatalf("normalization: %+v %v", res, err)
				}
				_ = res.Body.Close()
				if raw.Header != nil || raw.Request != nil || raw.Body != body {
					t.Fatal("raw response mutated")
				}
			}
			if body.closes.Load() != 1 {
				t.Fatalf("response close count=%d", body.closes.Load())
			}
		})
	}
}

func TestResponseBodyLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "long response")
	}))
	defer server.Close()
	rt := restyadapter.NewRoundTripper(restyadapter.WithConfigure(func(c *resty.Client) {
		c.SetResponseBodyLimit(4)
	}))
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	_, err = io.Copy(io.Discard, io.LimitReader(res.Body, 100))
	if !errors.Is(err, resty.ErrReadExceedsThresholdLimit) {
		t.Fatalf("Resty response limit lost: %v", err)
	}
}
