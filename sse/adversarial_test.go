package sse_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
	"github.com/ecospec/defgo/sse"
)

type brokenMidStreamBody struct {
	payload string
	pos     int
}

func (b *brokenMidStreamBody) Read(p []byte) (int, error) {
	if b.pos < len(b.payload) {
		n := copy(p, b.payload[b.pos:])
		b.pos += n
		return n, nil
	}
	return 0, io.ErrUnexpectedEOF
}

func (b *brokenMidStreamBody) Close() error { return nil }

func TestAdversarial_RT10_ServerRetryFieldAndImmediateDropStorm(t *testing.T) {
	t.Run("retry field honors IgnoreRetryAfter and MaxRetryAfter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
			operation := sse.GET[struct{}, string]("/events", sse.WithEvents(evMux))

			var calls atomic.Int32
			c := defgotest.NewClient(
				defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					calls.Add(1)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {"text/event-stream"}},
						Body:       &brokenMidStreamBody{payload: "retry: 9223372036854\ndata: hi\n\n"},
					}, nil
				}),
				defgo.WithRetry(defgo.RetryOptions{
					MaxRetries:       1,
					BaseDelay:        time.Millisecond,
					MaxDelay:         10 * time.Millisecond,
					MaxRetryAfter:    20 * time.Millisecond,
					IgnoreRetryAfter: true,
					Jitter:           -1,
				}),
			)

			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
			defer cancel()

			stream, err := operation.Open(ctx, c, struct{}{})
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()

			var got []string
			var streamErr error
			for ev, err := range stream.Events() {
				if err != nil {
					streamErr = err
					break
				}
				got = append(got, ev)
			}
			if errors.Is(streamErr, context.DeadlineExceeded) || calls.Load() < 2 || len(got) < 2 {
				t.Fatalf("RT-10a failed: err=%v calls=%d got=%v", streamErr, calls.Load(), got)
			}
		})
	})

	t.Run("mid-stream zero-event drop storm honors MaxRetries", func(t *testing.T) {
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		operation := sse.GET[struct{}, string]("/events", sse.WithEvents(evMux))

		var calls atomic.Int32
		c := defgotest.NewClient(
			defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if calls.Add(1) >= 6 {
					return defgotest.SSEResponse()(r)
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body:       &brokenMidStreamBody{payload: "retry: 1\n"},
				}, nil
			}),
			defgo.WithRetry(defgo.RetryOptions{
				MaxRetries: 1,
				BaseDelay:  time.Millisecond,
				Jitter:     -1,
			}),
		)

		stream, err := operation.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		var gotErr error
		for _, err := range stream.Events() {
			if err != nil {
				gotErr = err
				break
			}
		}
		if calls.Load() != 2 || !errors.Is(gotErr, io.ErrUnexpectedEOF) {
			t.Fatalf("RT-10b failed: calls=%d err=%v", calls.Load(), gotErr)
		}
	})

	t.Run("connection closed before backoff sleep on 503 retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b1 := body("retry-later")
			var calls atomic.Int32
			var closedBeforeSleep bool
			c := defgotest.NewClient(
				defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					if calls.Add(1) == 1 {
						return response(http.StatusServiceUnavailable, "text/plain", b1), nil
					}
					closedBeforeSleep = b1.closed.Load() == 1
					return defgotest.SSEResponse(defgotest.SSEFrame{Data: "ok"})(r)
				}),
				defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: 50 * time.Millisecond, Jitter: -1}),
			)
			stream, err := op().Open(t.Context(), c, struct{}{})
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			if !closedBeforeSleep || len(collect(t, stream)) != 1 {
				t.Fatalf("closedBeforeSleep=%v", closedBeforeSleep)
			}
		})
	})
}

func TestAdversarial_RT11_SSEReconnectMiddlewareAuthAndRecoveryEdges(t *testing.T) {
	t.Run("BasicAuth preserved on reconnect", func(t *testing.T) {
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		operation := sse.GET[struct{}, string]("/events", sse.WithEvents(evMux))

		var authHeaders []string
		c := defgotest.NewClient(
			defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				authHeaders = append(authHeaders, r.Header.Get("Authorization"))
				if len(authHeaders) == 1 {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {"text/event-stream"}},
						Body:       &brokenMidStreamBody{payload: "retry: 1\ndata: first\n\n"},
					}, nil
				}
				return defgotest.SSEResponse(defgotest.SSEFrame{Data: "second"})(r)
			}),
			defgo.WithMiddleware(middleware.BasicAuth("alice", "secret")),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
		)

		stream, err := operation.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		if got := collect(t, stream); len(got) != 2 {
			t.Fatalf("got=%v", got)
		}
		if len(authHeaders) != 2 || authHeaders[1] == "" || authHeaders[1] != authHeaders[0] {
			t.Fatalf("RT-11: authHeaders=%v", authHeaders)
		}
	})

	t.Run("reconnect 401 middleware recovery branches", func(t *testing.T) {
		for _, mode := range []string{"non-refreshing-401", "refresh-fails", "post-refresh-fails", "outer-veto-with-resp", "outer-veto-after-conn"} {
			t.Run(mode, func(t *testing.T) {
				var tok atomic.Value
				tok.Store("t1")
				var calls atomic.Int32
				refreshErr := errors.New("refresh boom")
				var mws []defgo.Middleware

				switch mode {
				case "non-refreshing-401":
					mws = append(mws, middleware.BasicAuth("u", "p"))
				case "refresh-fails":
					mws = append(mws, middleware.RefreshingBearer(
						middleware.WithTokenReader(func() string { return tok.Load().(string) }),
						middleware.WithTokenRefresher(func(context.Context, string) (string, error) { return "", refreshErr }),
					))
				case "post-refresh-fails":
					mws = append(mws, middleware.RefreshingBearer(
						middleware.WithTokenReader(func() string { return tok.Load().(string) }),
						middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
							tok.Store("t2")
							return "t2", nil
						}),
					))
				case "outer-veto-with-resp":
					mws = append(mws, func(next http.RoundTripper) http.RoundTripper {
						return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
							if calls.Load() >= 1 {
								return &http.Response{StatusCode: 500, Body: body("veto-body")}, errors.New("veto")
							}
							return next.RoundTrip(r)
						})
					})
				case "outer-veto-after-conn":
					mws = append(mws,
						func(next http.RoundTripper) http.RoundTripper {
							return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
								resp, err := next.RoundTrip(r)
								if calls.Load() >= 2 && err == nil {
									return resp, errors.New("late veto")
								}
								return resp, err
							})
						},
						middleware.RefreshingBearer(
							middleware.WithTokenReader(func() string { return tok.Load().(string) }),
							middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
								tok.Store("t2")
								return "t2", nil
							}),
						),
					)
				}

				resp2Body := body("data: two\n\n")
				c := defgotest.NewClient(
					defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
						n := calls.Add(1)
						if n == 1 {
							return response(200, "text/event-stream", &brokenMidStreamBody{payload: "data: one\n\n"}), nil
						}
						if mode == "post-refresh-fails" && n >= 3 {
							return nil, errors.New("network down")
						}
						if r.Header.Get("Authorization") != "Bearer t2" {
							return response(http.StatusUnauthorized, "application/json", body(`{"err":"unauth"}`)), nil
						}
						return response(200, "text/event-stream", resp2Body), nil
					}),
					defgo.WithMiddleware(mws...),
					defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
				)
				stream, err := op().Open(t.Context(), c, struct{}{})
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Close()
				var gotErr error
				for _, err := range stream.Events() {
					if err != nil {
						gotErr = err
					}
				}
				if gotErr == nil {
					t.Fatal("expected error")
				}
				if mode == "outer-veto-after-conn" && resp2Body.closed.Load() != 1 {
					t.Fatal("vetoed reconnect body not closed")
				}
			})
		}
	})

	t.Run("RefreshingBearer POST Open with Rewind reuses GetBody cleanly", func(t *testing.T) {
		var tok atomic.Value
		tok.Store("t1")
		var rewinds atomic.Int32
		type postStream struct {
			Body defgo.StreamBody `body:"stream"`
		}
		var calls atomic.Int32
		c := defgotest.NewClient(
			defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				b, _ := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if string(b) != "payload" {
					t.Fatalf("body=%q", b)
				}
				if calls.Add(1) == 1 {
					return response(http.StatusUnauthorized, "text/plain", body("unauth")), nil
				}
				return defgotest.SSEResponse(defgotest.SSEFrame{Data: "ok"})(r)
			}),
			defgo.WithMiddleware(middleware.RefreshingBearer(
				middleware.WithTokenReader(func() string { return tok.Load().(string) }),
				middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
					tok.Store("t2")
					return "t2", nil
				}),
			)),
		)
		postOp := sse.POST[postStream, string]("/events", sse.WithEvents(mux()))
		stream, err := postOp.Open(t.Context(), c, postStream{Body: defgo.StreamBody{
			Reader: io.NopCloser(strings.NewReader("payload")),
			Rewind: func() (io.ReadCloser, error) {
				rewinds.Add(1)
				return io.NopCloser(strings.NewReader("payload")), nil
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		if got := collect(t, stream); len(got) != 1 || rewinds.Load() != 1 {
			t.Fatalf("got=%v rewinds=%d", got, rewinds.Load())
		}
	})
}

func TestAdversarial_RT05b_SSERewindAndResolveErrorsAfterPick(t *testing.T) {
	ep1 := "https://ep1.example.test"
	ep2 := "https://ep2.example.test"

	var ep1Calls, ep2Calls atomic.Int32
	rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "ep1.example.test" {
			n := ep1Calls.Add(1)
			if n == 1 {
				return defgotest.TextResponse(http.StatusServiceUnavailable, "down")(r)
			}
			return defgotest.SSEResponse(defgotest.SSEFrame{Data: "ep1"})(r)
		}
		ep2Calls.Add(1)
		return defgotest.TextResponse(http.StatusTooManyRequests, "ep2-429")(r)
	})

	b := balancer.NewP2C(&balancer.P2COptions{
		PendingOnly: true,
		Outlier: &balancer.OutlierOptions{
			ConsecutiveFailures: 1,
			BaseEjectionTime:    15 * time.Millisecond,
			MaxPenalty:          15 * time.Millisecond,
			JitterRatio:         0,
			HalfOpen:            true,
			IsFailure:           func(d balancer.DoneInfo) bool { return d.Status == http.StatusServiceUnavailable },
		},
	})
	c := defgo.NewClient(defgo.WithEndpoints(ep1, ep2), defgo.WithTransport(rt), defgo.WithBalancer(b))

	type postIn struct {
		Body defgo.StreamBody `body:"stream"`
	}
	evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
	operation := sse.POST[postIn, string]("/events", sse.WithEvents(evMux))

	for ep1Calls.Load() == 0 {
		s, err := operation.Open(t.Context(), c, postIn{Body: defgo.StreamBody{Reader: io.NopCloser(strings.NewReader("hi"))}})
		if err == nil {
			_ = s.Close()
		}
	}
	time.Sleep(25 * time.Millisecond)

	for range 16 {
		var rc atomic.Int32
		s, err := operation.Open(
			t.Context(), c,
			postIn{Body: defgo.StreamBody{
				Reader: io.NopCloser(strings.NewReader("first")),
				Rewind: func() (io.ReadCloser, error) {
					if rc.Add(1) >= 1 {
						return nil, errors.New("rewind boom")
					}
					return io.NopCloser(strings.NewReader("x")), nil
				},
			}},
			sse.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1, Methods: []string{"POST"}, StatusCodes: []int{429, 503}}),
		)
		if err == nil {
			_ = s.Close()
		}
	}

	before := ep1Calls.Load()
	for range 64 {
		s, err := operation.Open(t.Context(), c, postIn{Body: defgo.StreamBody{Reader: io.NopCloser(strings.NewReader("hi"))}})
		if err == nil {
			_ = s.Close()
		}
	}
	if ep1Calls.Load() == before {
		t.Fatalf("RT-05b: ep1 blackholed (ep1Calls=%d, ep2Calls=%d)", ep1Calls.Load(), ep2Calls.Load())
	}

	// Also ensure ResolveEndpointURL error after PickEndpoint releases PickResult cleanly.
	var pickDoneCount atomic.Int32
	cResolve := defgo.NewClient(
		defgo.WithEndpoints("wss://bad-scheme.example.test"),
		defgo.WithBalancer(balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
			return balancer.PickResult{
				Endpoint: info.Members[0].URL,
				Done: func(d balancer.DoneInfo) {
					if d.Attempted || d.Code != balancer.PickFaultOK || d.Err == nil {
						t.Errorf("unexpected DoneInfo: %+v", d)
					}
					pickDoneCount.Add(1)
				},
			}, nil
		})),
	)
	if _, err := op().Open(t.Context(), cResolve, struct{}{}); err == nil || pickDoneCount.Load() != 1 {
		t.Fatalf("err=%v doneCount=%d", err, pickDoneCount.Load())
	}
}

func TestAdversarial_R2_SSE01_RedirectsAndMiddlewareFailurePreservesHealth(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)

	newOutlierClient := func(ejCount *atomic.Int32, rt http.RoundTripper, mw ...defgo.Middleware) *defgo.Client {
		b := balancer.NewP2C(&balancer.P2COptions{
			PendingOnly: true,
			Outlier: &balancer.OutlierOptions{
				ConsecutiveFailures: 1,
				BaseEjectionTime:    time.Second,
				HalfOpen:            true,
				IsFailure: func(d balancer.DoneInfo) bool {
					if d.Code != balancer.PickFaultOK {
						ejCount.Add(1)
						return true
					}
					return false
				},
			},
		})
		return defgo.NewClient(
			defgo.WithEndpoints("https://api.example.test"),
			defgo.WithTransport(rt),
			defgo.WithBalancer(b),
			defgo.WithMiddleware(mw...),
		)
	}

	t.Run("Redirects follows target path and preserves endpoint health", func(t *testing.T) {
		var ejCount, v1Hits, v2Hits atomic.Int32
		rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/v1/events":
				v1Hits.Add(1)
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": {"/v2/events"}},
					Body:       http.NoBody,
				}, nil
			case "/v2/events":
				v2Hits.Add(1)
				return defgotest.SSEResponse(defgotest.SSEFrame{Data: "redirected"})(r)
			default:
				return defgotest.TextResponse(http.StatusNotFound, "not found")(r)
			}
		})
		c := newOutlierClient(&ejCount, rt, middleware.Redirects(nil))
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		stream, err := sse.GET[struct{}, string]("/v1/events", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatalf("unexpected open error: %v", err)
		}
		defer stream.Close()
		if got := collect(t, stream); len(got) != 1 || got[0] != "redirected" {
			t.Fatalf("events = %v", got)
		}
		if v1Hits.Load() != 1 || v2Hits.Load() != 1 || ejCount.Load() != 0 {
			t.Fatalf("v1=%d v2=%d ejects=%d", v1Hits.Load(), v2Hits.Load(), ejCount.Load())
		}
	})

	t.Run("POST 302 redirect and loop failure preserve health", func(t *testing.T) {
		var ejCount atomic.Int32
		rtLoop := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusFound,
				Header:     http.Header{"Location": {"/v1/events"}},
				Body:       http.NoBody,
			}, nil
		})
		cLoop := newOutlierClient(&ejCount, rtLoop, middleware.Redirects(middleware.WithMaxRedirects(2)))
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		type postIn struct {
			Body string `body:"json"`
		}
		if _, err := sse.POST[postIn, string]("/v1/events", sse.WithEvents(evMux)).Open(t.Context(), cLoop, postIn{Body: "x"}); err == nil || ejCount.Load() != 0 {
			t.Fatalf("expected ErrTooManyRedirects with 0 ejects, got err=%v ejects=%d", err, ejCount.Load())
		}
	})

	t.Run("IdP refresh failure after 401 does not eject healthy origin endpoint", func(t *testing.T) {
		var ejCount atomic.Int32
		rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":"expired"}`)),
			}, nil
		})
		c := newOutlierClient(&ejCount, rt, middleware.RefreshingBearer(
			middleware.WithTokenReader(func() string { return "expired" }),
			middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
				return "", errors.New("idp down")
			}),
		))
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		if _, err := sse.GET[struct{}, string]("/events", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{}); err == nil || ejCount.Load() != 0 {
			t.Fatalf("expected error with 0 ejects, got err=%v ejects=%d", err, ejCount.Load())
		}
	})
}

func TestAdversarial_R2_SL_SSE_RedirectWith401RefreshAndReconnect(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)

	t.Run("redirected SSE reconnect follows redirect and handles 401 refresh", func(t *testing.T) {
		var tok atomic.Value
		tok.Store("t1")
		var v1Reqs, v2Reqs, refreshCalls atomic.Int32
		rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/v1/events":
				v1Reqs.Add(1)
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": {"/v2/events"}},
					Body:       http.NoBody,
				}, nil
			case "/v2/events":
				n := v2Reqs.Add(1)
				// On open (n==1) t1 is accepted so refresh happens during reconnect after redirect (n==2).
				if n >= 2 && r.Header.Get("Authorization") != "Bearer t2" {
					return &http.Response{
						StatusCode: http.StatusUnauthorized,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("stale")),
					}, nil
				}
				if n == 1 {
					return response(http.StatusOK, "text/event-stream", &brokenMidStreamBody{payload: "id: 1\ndata: one\n\n"}), nil
				}
				return defgotest.SSEResponse(defgotest.SSEFrame{Data: "two"})(r)
			default:
				return defgotest.TextResponse(http.StatusNotFound, "404")(r)
			}
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.test"),
			defgo.WithTransport(rt),
			defgo.WithMiddleware(
				middleware.Redirects(nil),
				middleware.RefreshingBearer(
					middleware.WithTokenReader(func() string { return tok.Load().(string) }),
					middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
						refreshCalls.Add(1)
						tok.Store("t2")
						return "t2", nil
					}),
				),
			),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
		)
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		stream, err := sse.GET[struct{}, string]("/v1/events", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatalf("unexpected open error: %v", err)
		}
		defer stream.Close()

		got := collect(t, stream)
		if len(got) != 2 || got[0] != "one" || got[1] != "two" || refreshCalls.Load() != 1 || v1Reqs.Load() != 2 {
			t.Fatalf("got=%v refreshes=%d v1=%d v2=%d", got, refreshCalls.Load(), v1Reqs.Load(), v2Reqs.Load())
		}
	})

	t.Run("same-origin redirect plus 401 refresh preserves token header on reconnect", func(t *testing.T) {
		var tok atomic.Value
		tok.Store("t1")
		var v1Reqs, refreshCalls atomic.Int32
		rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/v1/events":
				if v1Reqs.Add(1) == 1 {
					return &http.Response{
						StatusCode: http.StatusFound,
						Header:     http.Header{"Location": {"/v2/events"}},
						Body:       http.NoBody,
					}, nil
				}
				if gotAuth := r.Header.Get("Authorization"); gotAuth != "Bearer t2" {
					return defgotest.TextResponse(http.StatusUnauthorized, "missing t2: "+gotAuth)(r)
				}
				return defgotest.SSEResponse(defgotest.SSEFrame{Data: "two"})(r)
			case "/v2/events":
				if r.Header.Get("Authorization") != "Bearer t2" {
					return &http.Response{
						StatusCode: http.StatusUnauthorized,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("stale")),
					}, nil
				}
				return response(http.StatusOK, "text/event-stream", &brokenMidStreamBody{payload: "id: 1\ndata: one\n\n"}), nil
			default:
				return defgotest.TextResponse(http.StatusNotFound, "404")(r)
			}
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.test"),
			defgo.WithTransport(rt),
			defgo.WithMiddleware(
				middleware.Redirects(nil),
				middleware.RefreshingBearer(
					middleware.WithTokenReader(func() string { return tok.Load().(string) }),
					middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
						refreshCalls.Add(1)
						tok.Store("t2")
						return "t2", nil
					}),
				),
			),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
		)
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		stream, err := sse.GET[struct{}, string]("/v1/events", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatalf("unexpected open error: %v", err)
		}
		defer stream.Close()

		got := collect(t, stream)
		if len(got) != 2 || got[0] != "one" || got[1] != "two" || refreshCalls.Load() != 1 {
			t.Fatalf("got=%v refreshes=%d", got, refreshCalls.Load())
		}
	})

	t.Run("POST 307 redirect on reconnect preserves GetBody and cross-origin preserves origin headers", func(t *testing.T) {
		type postIn struct {
			Body struct {
				Prompt string `json:"prompt"`
			} `body:"json"`
		}
		var bodies []string
		var v1Calls atomic.Int32
		rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Host {
			case "api.example.test":
				var b []byte
				if r.Body != nil {
					b, _ = io.ReadAll(r.Body)
				}
				bodies = append(bodies, string(b))
				if r.URL.Path == "/v1/events" {
					if v1Calls.Add(1) == 1 {
						return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {"/v2/events"}}, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {"https://cdn.example.test/v3/events"}}, Body: http.NoBody}, nil
				}
				if r.Header.Get("Authorization") == "" {
					return defgotest.TextResponse(http.StatusUnauthorized, "missing auth")(r)
				}
				return response(http.StatusOK, "text/event-stream", &brokenMidStreamBody{payload: "id: 1\ndata: one\n\n"}), nil
			case "cdn.example.test":
				if r.Header.Get("Authorization") != "" {
					return defgotest.TextResponse(http.StatusBadRequest, "leaked auth cross-origin")(r)
				}
				var b []byte
				if r.Body != nil {
					b, _ = io.ReadAll(r.Body)
				}
				bodies = append(bodies, string(b))
				return defgotest.SSEResponse(defgotest.SSEFrame{Data: "cdn"})(r)
			default:
				return defgotest.TextResponse(http.StatusNotFound, "404")(r)
			}
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.test"),
			defgo.WithTransport(rt),
			defgo.WithMiddleware(
				middleware.Redirects(nil),
				middleware.BasicAuth("alice", "secret"),
			),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1, Methods: []string{http.MethodPost}}),
		)
		evMux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
		op := sse.POST[postIn, string]("/v1/events", sse.WithEvents(evMux))
		stream, err := op.Open(t.Context(), c, postIn{Body: struct {
			Prompt string `json:"prompt"`
		}{Prompt: "hi"}})
		if err != nil {
			t.Fatalf("unexpected open error: %v", err)
		}
		defer stream.Close()

		got := collect(t, stream)
		if len(got) != 2 || got[0] != "one" || got[1] != "cdn" {
			t.Fatalf("got=%v bodies=%q", got, bodies)
		}
		if len(bodies) != 4 || bodies[3] != bodies[0] {
			t.Fatalf("expected 307 POST GetBody preserved across reconnect, bodies=%q", bodies)
		}
	})

	t.Run("non-replay HTTP status on reconnect with middleware does not rerun middleware", func(t *testing.T) {
		var calls, outerCalls atomic.Int32
		c := defgotest.NewClient(
			defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if calls.Add(1) == 1 {
					return response(http.StatusOK, "text/event-stream", &brokenMidStreamBody{payload: "data: one\n\n"}), nil
				}
				return defgotest.TextResponse(http.StatusNotFound, "gone")(r)
			}),
			defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
				return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					outerCalls.Add(1)
					return next.RoundTrip(r)
				})
			}),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
		)
		stream, err := op().Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		var gotErr error
		for _, err := range stream.Events() {
			gotErr = err
		}
		var he *defgo.HTTPError
		if !errors.As(gotErr, &he) || he.StatusCode != http.StatusNotFound || outerCalls.Load() != 1 {
			t.Fatalf("err=%v outerCalls=%d", gotErr, outerCalls.Load())
		}
	})
}
