package reqadapter_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/adapter/req"
	"github.com/defjs/defgo/sse"
	"github.com/imroc/req/v3"
)

type APIError struct {
	Message string `json:"message"`
}

type message struct {
	Value string `json:"value"`
}

// These contracts are shared unchanged by every engine and injection slot.
var getMessage = defgo.GET[string, message, APIError]("get", defgo.QuerySpec[string, message, APIError]{
	Path: "/message/{id}",
	Builder: func(id string) (defgo.QueryPlacement, error) {
		return defgo.QueryPlacement{Path: map[string]string{"id": id}, Query: url.Values{"q": {"a b", "c"}}, Headers: http.Header{"Authorization": {"Bearer request"}, "Accept": {"application/json"}}}, nil
	},
})

var postMessage = defgo.POST[message, message, APIError]("post", defgo.BodySpec[message, message, APIError]{
	Path: "/message",
	Builder: func(in message) (defgo.BodyPlacement, error) {
		return defgo.BodyPlacement{Body: in}, nil
	},
})

var upload = defgo.POST[defgo.StreamBody, defgo.Text, APIError]("upload", defgo.BodySpec[defgo.StreamBody, defgo.Text, APIError]{
	Path: "/upload",
	Builder: func(in defgo.StreamBody) (defgo.BodyPlacement, error) {
		return defgo.BodyPlacement{Body: in}, nil
	},
})

var download = defgo.GET0[defgo.StreamBody, APIError]("download", defgo.QuerySpec0[defgo.StreamBody, APIError]{Path: "/download"})

var events = sse.POST[message, string, APIError]("events", sse.BodySpec[message, string, APIError]{
	Path: "/events",
	Builder: func(in message) (defgo.BodyPlacement, error) {
		return defgo.BodyPlacement{Body: in, Headers: http.Header{"Authorization": {"Bearer request"}}}, nil
	},
	Events: sse.NewEventMux[string]().OnText("message", func(s string) string { return s }),
})

func readText(t *testing.T, r io.Reader) string {
	t.Helper()
	var b bytes.Buffer
	if _, err := io.Copy(&b, io.LimitReader(r, 1<<20)); err != nil {
		t.Errorf("read body: %v", err)
	}
	if b.Len() == 1<<20 {
		t.Error("test body exceeded limit")
	}
	return b.String()
}

func equal(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v; want %#v", got, want)
	}
}

func serve(t *testing.T, secure bool, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	var server *httptest.Server
	if secure {
		server = httptest.NewTLSServer(handler)
	} else {
		server = httptest.NewServer(handler)
	}
	t.Cleanup(server.Close)
	return server
}

func engine(t *testing.T, name string, server *httptest.Server) http.RoundTripper {
	t.Helper()
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if server.TLS != nil {
		config.RootCAs = x509.NewCertPool()
		config.RootCAs.AddCert(server.Certificate())
	}
	var transport http.RoundTripper
	if name == "stdlib" {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.TLSClientConfig = config
		transport = tr
	} else {
		transport = reqadapter.NewRoundTripper(reqadapter.WithConfigure(func(c *req.Client) {
			c.SetTLSClientConfig(config)
			for _, key := range []string{"Accept", "Content-Type", "Authorization", "Last-Event-ID"} {
				c.SetCommonHeader(key, "client-default")
			}
		}))
	}
	t.Cleanup(transport.(interface{ CloseIdleConnections() }).CloseIdleConnections)
	return transport
}

var wrongTransport = defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		r.Body.Close()
	}
	return nil, errors.New("wrong transport selected")
})

func TestHTTPContracts(t *testing.T) {
	for _, name := range []string{"stdlib", "req"} {
		for _, secure := range []bool{false, true} {
			for _, slot := range []string{"client", "call"} {
				t.Run(fmt.Sprintf("%s/TLS=%t/%s", name, secure, slot), func(t *testing.T) {
					server := serve(t, secure, func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						switch r.URL.Path {
						case "/message/42":
							equal(t, r.Method, "GET")
							equal(t, r.URL.Query()["q"], []string{"a b", "c"})
							equal(t, r.Header.Get("Authorization"), "Bearer request")
							equal(t, r.Header.Get("Accept"), "application/json")
							io.WriteString(w, `{"value":"get"}`)
						case "/message":
							equal(t, r.Method, "POST")
							equal(t, r.Header.Get("Content-Type"), "application/json")
							equal(t, readText(t, r.Body), `{"value":"post"}`)
							io.WriteString(w, `{"value":"post"}`)
						case "/message/error":
							w.WriteHeader(http.StatusUnprocessableEntity)
							io.WriteString(w, `{"message":"invalid"}`)
						default:
							t.Errorf("unexpected path: %s", r.URL.Path)
						}
					})
					transport := engine(t, name, server)
					client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(transport))
					var opts []defgo.CallOption
					if slot == "call" {
						client = client.With(defgo.WithTransport(wrongTransport))
						opts = []defgo.CallOption{defgo.WithCallTransport(transport)}
					}
					out, err := getMessage.Do(t.Context(), client, "42", opts...)
					if err != nil {
						t.Fatal(err)
					}
					equal(t, out.Value, "get")
					out, err = postMessage.Do(t.Context(), client, message{"post"}, opts...)
					if err != nil {
						t.Fatal(err)
					}
					equal(t, out.Value, "post")
					_, err = getMessage.Do(t.Context(), client, "error", opts...)
					fault, ok := errors.AsType[*defgo.StatusFault[APIError]](err)
					if !ok {
						t.Fatalf("expected typed status fault, got %v", err)
					}
					equal(t, fault.Status, 422)
					equal(t, fault.Data.Message, "invalid")
					equal(t, fault.URL, server.URL+"/message/error?q=a+b&q=c")
				})
			}
		}
	}
}

func TestStreamContracts(t *testing.T) {
	for _, name := range []string{"stdlib", "req"} {
		for _, secure := range []bool{false, true} {
			for _, slot := range []string{"client", "call"} {
				t.Run(fmt.Sprintf("%s/TLS=%t/%s", name, secure, slot), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					uploadStarted := make(chan struct{})
					downloadRead := make(chan struct{})
					var attempts atomic.Int32
					server := serve(t, secure, func(w http.ResponseWriter, r *http.Request) {
						switch r.URL.Path {
						case "/upload":
							equal(t, r.Method, "POST")
							equal(t, r.Header.Get("Content-Type"), "application/octet-stream")
							if r.ContentLength == 6 {
								equal(t, readText(t, r.Body), "replay")
								if attempts.Add(1) == 1 {
									w.Header().Set("Content-Type", "application/json")
									w.WriteHeader(http.StatusServiceUnavailable)
									io.WriteString(w, `{"message":"retry"}`)
									return
								}
							} else {
								first := make([]byte, 5)
								_, err := io.ReadFull(r.Body, first)
								equal(t, err, nil)
								equal(t, string(first), "first")
								close(uploadStarted)
								equal(t, readText(t, r.Body), "second")
							}
							w.Header().Set("Content-Type", "text/plain")
							io.WriteString(w, "uploaded")
						case "/download":
							w.Header().Set("Content-Type", "application/octet-stream")
							io.WriteString(w, "first")
							w.(http.Flusher).Flush()
							select {
							case <-downloadRead:
								io.WriteString(w, "second")
							case <-r.Context().Done():
							}
						}
					})
					transport := engine(t, name, server)
					client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(transport))
					var opts []defgo.CallOption
					if slot == "call" {
						client = client.With(defgo.WithTransport(wrongTransport))
						opts = []defgo.CallOption{defgo.WithCallTransport(transport)}
					}
					reader, writer := io.Pipe()
					defer reader.Close()
					stop := context.AfterFunc(ctx, func() { writer.CloseWithError(ctx.Err()) })
					defer stop()
					var wg sync.WaitGroup
					wg.Go(func() {
						defer writer.Close()
						if _, err := io.WriteString(writer, "first"); err != nil {
							t.Error(err)
							return
						}
						select {
						case <-uploadStarted:
							if _, err := io.WriteString(writer, "second"); err != nil {
								t.Error(err)
							}
						case <-ctx.Done():
							t.Error("upload was buffered before sending")
						}
					})
					out, err := upload.Do(ctx, client, defgo.StreamBody{Reader: reader, ContentType: "application/octet-stream", ContentLength: -1}, opts...)
					wg.Wait()
					if err != nil {
						t.Fatal(err)
					}
					equal(t, out, defgo.Text("uploaded"))
					var replays int
					retry := append([]defgo.CallOption{}, opts...)
					retry = append(retry, defgo.WithCallRetry(defgo.RetryOptions{MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Nanosecond, Jitter: -1}))
					out, err = upload.Do(ctx, client, defgo.StreamBody{
						Reader: io.NopCloser(strings.NewReader("replay")), ContentType: "application/octet-stream", ContentLength: 6,
						GetBody: func() (io.ReadCloser, error) {
							replays++
							return io.NopCloser(strings.NewReader("replay")), nil
						},
					}, retry...)
					if err != nil {
						t.Fatal(err)
					}
					equal(t, out, defgo.Text("uploaded"))
					equal(t, attempts.Load(), int32(2))
					equal(t, replays, 1)
					body, err := download.Do(ctx, client, opts...)
					if err != nil {
						t.Fatal(err)
					}
					defer body.Reader.Close()
					first := make([]byte, 5)
					if _, err := io.ReadFull(body.Reader, first); err != nil {
						t.Fatal(err)
					}
					equal(t, string(first), "first")
					close(downloadRead)
					equal(t, readText(t, body.Reader), "second")
				})
			}
		}
	}
}

func TestSSEContracts(t *testing.T) {
	for _, name := range []string{"stdlib", "req"} {
		for _, secure := range []bool{false, true} {
			for _, slot := range []string{"http-client", "sse-client", "sse-call"} {
				t.Run(fmt.Sprintf("%s/TLS=%t/%s", name, secure, slot), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					firstRead := make(chan struct{})
					var attempts atomic.Int32
					server := serve(t, secure, func(w http.ResponseWriter, r *http.Request) {
						equal(t, r.Method, "POST")
						equal(t, r.URL.Path, "/events")
						equal(t, r.Header.Get("Accept"), "text/event-stream")
						equal(t, r.Header.Get("Content-Type"), "application/json")
						equal(t, r.Header.Get("Authorization"), "Bearer request")
						equal(t, readText(t, r.Body), `{"value":"subscribe"}`)
						w.Header().Set("Content-Type", "text/event-stream")
						if attempts.Add(1) == 1 {
							equal(t, r.Header.Get("Last-Event-ID"), "seed")
							io.WriteString(w, "id: 42\nretry: 1\ndata: first\n\n")
							w.(http.Flusher).Flush()
							select {
							case <-firstRead:
								// Abort without a final chunk, producing a reconnectable read error.
								panic(http.ErrAbortHandler)
							case <-r.Context().Done():
								return
							}
						}
						equal(t, r.Header.Get("Last-Event-ID"), "42")
						io.WriteString(w, "id: 43\ndata: second\n\n")
					})
					transport := engine(t, name, server)
					client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(transport))
					opts := []sse.OpenOption{sse.WithLastEventID("seed"), sse.WithRetry(defgo.RetryOptions{MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Nanosecond, Jitter: -1})}
					if slot != "http-client" {
						client = client.With(defgo.WithTransport(wrongTransport), sse.WithClientTransport(transport))
					}
					if slot == "sse-call" {
						client = client.With(sse.WithClientTransport(wrongTransport))
						opts = append(opts, sse.WithTransport(transport))
					}
					stream, err := events.Open(ctx, client, message{"subscribe"}, opts...)
					if err != nil {
						t.Fatal(err)
					}
					defer stream.Close()
					var got []string
					for event, err := range stream.Events() {
						if err != nil {
							t.Fatal(err)
						}
						got = append(got, event)
						if len(got) == 1 {
							close(firstRead)
						}
					}
					equal(t, got, []string{"first", "second"})
					equal(t, attempts.Load(), int32(2))
					equal(t, stream.LastEventID(), "43")
					equal(t, stream.Meta().Attempt, 2)
				})
			}
		}
	}
}

func TestContextPropagation(t *testing.T) {
	for _, name := range []string{"stdlib", "req"} {
		for _, timeout := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/timeout=%t", name, timeout), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				server := serve(t, false, func(w http.ResponseWriter, r *http.Request) {
					if !timeout {
						cancel()
					}
					<-r.Context().Done()
				})
				client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(engine(t, name, server)))
				_, err := getMessage.Do(ctx, client, "42")
				want := context.Canceled
				if timeout {
					want = context.DeadlineExceeded
				}
				if !errors.Is(err, want) {
					t.Fatalf("got %v; want %v", err, want)
				}
			})
		}
	}
}

func TestClientIsolationAndRequestClone(t *testing.T) {
	server := serve(t, true, func(w http.ResponseWriter, r *http.Request) {
		equal(t, r.Method, "POST")
		equal(t, r.Host, "virtual.example")
		equal(t, r.URL.RawQuery, "q=hello+world")
		equal(t, r.ContentLength, int64(7))
		equal(t, readText(t, r.Body), "payload")
		equal(t, r.Header.Get("User-Agent"), "configured")
		equal(t, r.Header.Get("X-Wrapper"), "yes")
		equal(t, r.Header.Get("Authorization"), "Bearer request")
		equal(t, r.Header.Get("Accept"), "request/type")
		equal(t, r.Header.Get("Content-Type"), "request/type")
		equal(t, r.Header.Get("Last-Event-ID"), "request-id")
		w.Header().Set("Content-Type", "text/plain; charset=iso-8859-1")
		w.Write([]byte{0xe9})
	})
	source := req.C().SetCommonHeader("User-Agent", "original").SetTLSClientConfig(&tls.Config{MinVersion: tls.VersionTLS12})
	defer source.GetTransport().CloseIdleConnections()
	for _, key := range []string{"Accept", "Content-Type", "Authorization", "Last-Event-ID"} {
		source.SetCommonHeader(key, "default")
	}
	originalHeaders := source.Headers.Clone()
	originalTransport := source.GetTransport()
	var configured *req.Client
	var original *http.Request
	transport := reqadapter.NewRoundTripper(
		reqadapter.WithConfigure(func(c *req.Client) {
			configured = c
			c.SetCommonHeader("User-Agent", "configured")
			roots := x509.NewCertPool()
			roots.AddCert(server.Certificate())
			c.SetTLSClientConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})
			c.GetTransport().WrapRoundTripFunc(func(next http.RoundTripper) req.HttpRoundTripFunc {
				return func(r *http.Request) (*http.Response, error) {
					if r == original || r.URL == original.URL || r.Body != original.Body || r.GetBody == nil || r.Context() != original.Context() {
						t.Error("request clone lost or aliased fields")
					}
					replay, err := r.GetBody()
					if err != nil {
						return nil, err
					}
					equal(t, readText(t, replay), "payload")
					replay.Close()
					r.Header.Set("X-Wrapper", "yes")
					resp, err := next.RoundTrip(r)
					if resp != nil {
						resp.Request = nil
					}
					return resp, err
				}
			})
		}),
		reqadapter.WithClient(source),
	)
	defer transport.(interface{ CloseIdleConnections() }).CloseIdleConnections()
	if configured == source || configured.GetTransport() == originalTransport {
		t.Fatal("client or transport was not cloned")
	}
	equal(t, source.Headers, originalHeaders)
	if source.GetTLSClientConfig().RootCAs != nil {
		t.Fatal("source TLS config was mutated")
	}
	source.SetCommonHeader("User-Agent", "source-mutated")
	configured.SetCommonHeader("User-Agent", "configured-mutated")
	var err error
	original, err = http.NewRequestWithContext(t.Context(), "POST", server.URL+"/?q=hello+world", strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	original.Host = "virtual.example"
	original.Header = http.Header{"Authorization": {"Bearer request"}, "Accept": {"request/type"}, "Content-Type": {"request/type"}, "Last-Event-ID": {"request-id"}}
	before := original.Header.Clone()
	resp, err := transport.RoundTrip(original)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	equal(t, readText(t, resp.Body), string([]byte{0xe9}))
	equal(t, original.Header, before)
	if resp.Request == nil || resp.Request == original || resp.Request.URL.String() != original.URL.String() {
		t.Fatal("response request was not populated from the clone")
	}
}

func TestTransportOptionsAndHeaderPresence(t *testing.T) {
	tr := req.T()
	var configured bool
	var calls atomic.Int32
	adapter := reqadapter.NewRoundTripper(nil, reqadapter.WithClient(nil), reqadapter.WithTransport(nil), reqadapter.WithConfigure(nil), reqadapter.WithTransportConfigure(nil),
		reqadapter.WithTransport(tr),
		reqadapter.WithConfigure(func(c *req.Client) {
			equal(t, c.GetTransport(), tr)
			c.Headers = http.Header{"Authorization": {"default"}, "X-Empty": {"default"}, "X-Multi": {"one", "two"}}
		}),
		reqadapter.WithTransportConfigure(func(got *req.Transport) {
			if got != tr {
				t.Fatal("wrong transport configured")
			}
			configured = true
			got.WrapRoundTripFunc(func(next http.RoundTripper) req.HttpRoundTripFunc {
				return func(r *http.Request) (*http.Response, error) {
					calls.Add(1)
					if r.Header.Get("X-Case") == "present" {
						if _, exists := r.Header["Authorization"]; exists {
							t.Error("default overwrote lower-case header")
						}
						equal(t, r.Header["authorization"], []string{"request"})
						equal(t, r.Header["X-Empty"], []string(nil))
					} else {
						equal(t, r.Header.Get("Authorization"), "default")
					}
					equal(t, r.Header["X-Multi"], []string{"one", "two"})
					r.Header["X-Multi"][0] = "mutated"
					return next.RoundTrip(r)
				}
			})
		}),
	)
	defer adapter.(interface{ CloseIdleConnections() }).CloseIdleConnections()
	if !configured {
		t.Fatal("transport callback was not invoked")
	}
	server := serve(t, false, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			r, err := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
			if err != nil {
				t.Error(err)
				return
			}
			if i%2 == 0 {
				r.Header = http.Header{"authorization": {"request"}, "X-Empty": nil, "X-Case": {"present"}}
			} else {
				r.Header = nil
			}
			resp, err := adapter.RoundTrip(r)
			if err != nil {
				t.Error(err)
				return
			}
			resp.Body.Close()
		})
	}
	wg.Wait()
	equal(t, calls.Load(), int32(12))
	equal(t, tr.Headers["X-Multi"], []string{"one", "two"})
}

type closedBody struct {
	io.Reader
	closed atomic.Int32
}

func (b *closedBody) Close() error { b.closed.Add(1); return nil }

func TestInvalidRequests(t *testing.T) {
	transport := reqadapter.NewRoundTripper()
	defer transport.(interface{ CloseIdleConnections() }).CloseIdleConnections()
	for _, r := range []*http.Request{nil, {}, {Body: &closedBody{Reader: strings.NewReader("body")}}, {URL: &url.URL{Scheme: "unsupported", Host: "example.test"}, Body: &closedBody{Reader: strings.NewReader("body")}}} {
		resp, err := transport.RoundTrip(r)
		if resp != nil || err == nil {
			t.Fatalf("RoundTrip(%v) = %v, %v", r, resp, err)
		}
		if r != nil && r.Body != nil {
			equal(t, r.Body.(*closedBody).closed.Load(), int32(1))
		}
	}
}
