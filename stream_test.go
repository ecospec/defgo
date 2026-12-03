package defgo_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/ecospec/defgo"
	"github.com/ecospec/defgo/middleware"
)

type countedStream struct {
	io.Reader
	closes int
}

func (s *countedStream) Close() error { s.closes++; return nil }

type seekStream struct {
	*strings.Reader
	closes, probes, rewinds int
	probeErr, rewindErr     error
}

func (s *seekStream) Close() error { s.closes++; return nil }

func (s *seekStream) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekCurrent {
		s.probes++
		if s.probeErr != nil {
			return 0, s.probeErr
		}
	} else {
		s.rewinds++
		if s.rewindErr != nil {
			return 0, s.rewindErr
		}
	}
	return s.Reader.Seek(offset, whence)
}

type streamIn struct {
	Body StreamBody `body:"stream,omitzero"`
}

func streamRequest() *Request[streamIn, struct{}] {
	return PUT[streamIn, struct{}]("/")
}

func TestStreamReplay(t *testing.T) {
	for _, kind := range []string{"rewind", "rewind-only", "seek"} {
		for _, flow := range []string{"retry", "middleware-retry", "refresh", "refresh-and-retry"} {
			for _, injected := range []bool{false, true} {
				name := fmtName(kind, flow, injected)
				t.Run(name, func(t *testing.T) {
					var readers []*countedStream
					rewindCalls := 0
					fresh := func() *countedStream {
						r := &countedStream{Reader: strings.NewReader("payload")}
						readers = append(readers, r)
						return r
					}
					body := StreamBody{ContentType: "text/plain", ContentLength: 7}
					seeker := &seekStream{Reader: strings.NewReader("prefix:payload")}
					if _, err := seeker.Reader.Seek(7, io.SeekStart); err != nil {
						t.Fatal(err)
					}
					if kind == "seek" {
						body.Reader = seeker
					} else {
						body.Rewind = func() (io.ReadCloser, error) { rewindCalls++; return fresh(), nil }
						if kind == "rewind" {
							body.Reader = fresh()
						}
					}
					var mws []Middleware
					if injected {
						if kind == "rewind-only" {
							return
						}
						mws = append(mws, func(next http.RoundTripper) http.RoundTripper {
							return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
								r2 := r.Clone(r.Context())
								r2.Header.Set("Content-Type", "text/plain")
								r2.ContentLength = 7
								if kind == "seek" {
									r2.Body = io.NopCloser(seeker)
									r2.GetBody = func() (io.ReadCloser, error) {
										_, err := seeker.Seek(7, io.SeekStart)
										return io.NopCloser(seeker), err
									}
								} else {
									r2.Body = fresh()
									r2.GetBody = body.Rewind
								}
								return next.RoundTrip(r2)
							})
						})
					}
					if flow == "middleware-retry" {
						mws = append(mws, func(next http.RoundTripper) http.RoundTripper {
							return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
								if r.GetBody == nil {
									t.Error("replayable stream missing GetBody")
								}
								return next.RoundTrip(r)
							})
						})
					}
					token, refreshes := "old", 0
					if strings.HasPrefix(flow, "refresh") {
						mws = append(mws, middleware.RefreshingBearer(
							middleware.WithTokenReader(func() string { return token }),
							middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
								refreshes++
								token = "new"
								return token, nil
							}),
						))
					}
					calls := 0
					c := stubClient(func(r *http.Request) (*http.Response, error) {
						calls++
						if kind == "seek" && seeker.closes != 0 {
							t.Fatal("underlying seeker closed before operation ended")
						}
						if got := readTest(r.Body); got != "payload" {
							t.Fatalf("send %d body=%q", calls, got)
						}
						if r.ContentLength != 7 || r.Header.Get("Content-Type") != "text/plain" {
							t.Fatal(r.ContentLength, r.Header)
						}
						if err := r.Body.Close(); err != nil {
							t.Fatal(err)
						}
						status := 204
						if calls == 1 {
							status = 503
							if strings.HasPrefix(flow, "refresh") {
								status = 401
							}
						} else if calls == 2 && flow == "refresh-and-retry" {
							status = 503
						}
						return rawResponse(status, "", ""), nil
					}, WithMiddleware(mws...), WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
					op := streamRequest()
					in := streamIn{Body: body}
					if injected {
						in = streamIn{}
					}
					_, err := op.Do(t.Context(), c, in)
					wantCalls := 2
					if flow == "refresh-and-retry" {
						wantCalls = 3
					}
					if err != nil || calls != wantCalls {
						t.Fatal(err, calls)
					}
					if strings.HasPrefix(flow, "refresh") && refreshes != 1 {
						t.Fatal("refreshes", refreshes)
					}
					if kind == "seek" && !injected {
						if seeker.closes != 1 || seeker.probes != 1 || seeker.rewinds != calls-1 {
							t.Fatal(seeker)
						}
					} else if !injected {
						wantRewinds := calls
						if kind == "rewind" {
							wantRewinds--
						}
						if rewindCalls != wantRewinds {
							t.Fatal("rewind calls", rewindCalls, wantRewinds)
						}
						for _, reader := range readers {
							if reader.closes != 1 {
								t.Fatal("close count", reader.closes)
							}
						}
					}
				})
			}
		}
	}
}

func fmtName(kind, flow string, injected bool) string {
	if injected {
		return kind + "/" + flow + "/injected=true"
	}
	return kind + "/" + flow + "/injected=false"
}

func TestNonReplayableStreamRetryCriteria(t *testing.T) {
	for _, mode := range []string{"retry", "no-policy", "no-retries", "zero-retries", "status400", "method", "hook-false", "hook-true", "retry-after", "ignore-retry-after", "hook-error", "hook-panic", "cancel", "network", "probe-failed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				policy := RetryOptions{
					MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1,
					Budget: &RetryBudgetOptions{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second},
				}
				sentinel := mode == "retry" || mode == "hook-true" || mode == "ignore-retry-after" || mode == "network" || mode == "probe-failed"
				switch mode {
				case "no-retries":
					policy.NoRetries = true
				case "zero-retries":
					policy.MaxRetries = -1
				case "method":
					policy.Methods = []string{"GET"}
				case "hook-false":
					policy.ShouldRetry = func(RetryContext) (bool, error) { return false, nil }
				case "hook-true":
					policy.ShouldRetry = func(rc RetryContext) (bool, error) {
						if rc.Retryable {
							t.Error("400 marked retryable")
						}
						return true, nil
					}
				case "hook-error":
					policy.ShouldRetry = func(RetryContext) (bool, error) { return false, errors.New("hook") }
				case "hook-panic":
					policy.ShouldRetry = func(RetryContext) (bool, error) { panic("hook") }
				case "ignore-retry-after":
					policy.IgnoreRetryAfter = true
				}
				reader := &countedStream{Reader: strings.NewReader("payload")}
				body := StreamBody{Reader: reader, ContentLength: 7}
				seeker := &seekStream{Reader: strings.NewReader("payload"), probeErr: errors.New("not seekable")}
				if mode == "probe-failed" {
					body.Reader = seeker
				}
				calls := 0
				var opts []ClientOption
				if mode != "no-policy" {
					opts = append(opts, WithRetry(policy))
				}
				c := stubClient(func(r *http.Request) (*http.Response, error) {
					calls++
					if got := readTest(r.Body); got != "payload" {
						t.Fatal(got)
					}
					_ = r.Body.Close()
					if mode == "cancel" {
						cancel()
					}
					if mode == "network" {
						return nil, errors.New("connection failed")
					}
					status := 503
					if mode == "status400" || mode == "hook-true" {
						status = 400
					}
					resp := rawResponse(status, "", "")
					if mode == "retry-after" || mode == "ignore-retry-after" {
						resp.Header.Set("Retry-After", "120")
					}
					return resp, nil
				}, opts...)
				_, err := streamRequest().Do(ctx, c, streamIn{Body: body})
				if calls != 1 || errors.Is(err, ErrStreamNotSeekable) != sentinel {
					t.Fatal(calls, err)
				}
				if mode == "status400" || mode == "no-policy" || mode == "no-retries" || mode == "zero-retries" || mode == "method" || mode == "hook-false" || mode == "retry-after" {
					if httpErr, ok := errors.AsType[*HTTPError](err); !ok || httpErr.StatusCode == 0 {
						t.Fatalf("expected *HTTPError, got %v", err)
					}
				}
				if mode == "hook-error" || mode == "hook-panic" {
					if err == nil || !strings.Contains(err.Error(), "hook") {
						t.Fatal(err)
					}
				}
				if mode == "cancel" && !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				if mode == "probe-failed" {
					if seeker.closes != 1 || seeker.probes != 1 || seeker.rewinds != 0 {
						t.Fatal(seeker)
					}
				} else if reader.closes != 1 {
					t.Fatal("close count", reader.closes)
				}
			})
		})
	}
}

func TestStreamRefusesMiddlewareReplay(t *testing.T) {
	reader := &countedStream{Reader: strings.NewReader("payload")}
	body := StreamBody{Reader: reader, ContentLength: 7}
	calls := 0
	mw := Middleware(func(next http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if _, err := next.RoundTrip(req); err != nil {
				return nil, err
			}
			return next.RoundTrip(req.Clone(req.Context()))
		})
	})
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		calls++
		readTest(r.Body)
		_ = r.Body.Close()
		return rawResponse(401, "", ""), nil
	}, WithMiddleware(mw))
	_, err := streamRequest().Do(t.Context(), c, streamIn{Body: body})
	if !errors.Is(err, ErrStreamNotSeekable) || calls != 1 || reader.closes != 1 {
		t.Fatal(err, calls, reader.closes)
	}
}

func TestStreamRewindAndSeekFailures(t *testing.T) {
	boom := errors.New("reopen failed")
	for _, mode := range []string{"nil-stream", "rewind-error-first", "rewind-error-retry", "rewind-nil-first", "rewind-nil-retry", "seek-error"} {
		t.Run(mode, func(t *testing.T) {
			reader := &countedStream{Reader: strings.NewReader("payload")}
			body := StreamBody{ContentLength: 7}
			seeker := &seekStream{Reader: strings.NewReader("payload"), rewindErr: boom}
			if mode == "seek-error" {
				body.Reader = seeker
			} else if mode != "nil-stream" {
				if strings.HasSuffix(mode, "retry") {
					body.Reader = reader
				}
				body.Rewind = func() (io.ReadCloser, error) {
					if strings.Contains(mode, "error") {
						return nil, boom
					}
					return nil, nil
				}
			}
			calls := 0
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				calls++
				readTest(r.Body)
				_ = r.Body.Close()
				return rawResponse(503, "", ""), nil
			}, WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
			_, err := streamRequest().Do(t.Context(), c, streamIn{Body: body})
			wantCalls := 0
			if strings.HasSuffix(mode, "retry") || mode == "seek-error" {
				wantCalls = 1
			}
			if err == nil || calls != wantCalls || errors.Is(err, ErrStreamNotSeekable) != (mode == "seek-error") {
				t.Fatal(err, calls)
			}
			if strings.Contains(mode, "error") && !errors.Is(err, boom) {
				t.Fatal("lost cause", err)
			}
			if mode == "seek-error" && seeker.closes != 1 {
				t.Fatal("seeker leaked")
			}
			if strings.HasSuffix(mode, "retry") && reader.closes != 1 {
				t.Fatal("reader leaked")
			}
		})
	}
}

func TestUnusedStreamClosed(t *testing.T) {
	for _, mode := range []string{"short-circuit", "raw-override", "missing-param", "no-endpoint"} {
		t.Run(mode, func(t *testing.T) {
			reader := &countedStream{Reader: strings.NewReader("payload")}
			body := StreamBody{Reader: reader, Rewind: func() (io.ReadCloser, error) {
				t.Error("unused Rewind called")
				return nil, nil
			}}
			var mws []Middleware
			if mode == "short-circuit" {
				mws = append(mws, func(http.RoundTripper) http.RoundTripper {
					return RoundTripperFunc(func(*http.Request) (*http.Response, error) {
						return &http.Response{StatusCode: 204, Header: make(http.Header), Body: http.NoBody}, nil
					})
				})
			}
			if mode == "raw-override" {
				mws = append(mws, func(next http.RoundTripper) http.RoundTripper {
					return RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
						r2 := req.Clone(req.Context())
						r2.Body = io.NopCloser(strings.NewReader("override"))
						return next.RoundTrip(r2)
					})
				})
			}
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				if readTest(r.Body) != "override" {
					t.Error("incorrect raw body")
				}
				_ = r.Body.Close()
				return rawResponse(204, "", ""), nil
			}, WithMiddleware(mws...))
			if mode == "no-endpoint" {
				c = NewClient()
			}
			var err error
			if mode == "missing-param" {
				type missingPathIn struct {
					ID   string     `path:"id"`
					Body StreamBody `body:"stream"`
				}
				_, err = PUT[missingPathIn, struct{}]("/{id}").Do(t.Context(), c, missingPathIn{ID: "..", Body: body})
			} else {
				_, err = streamRequest().Do(t.Context(), c, streamIn{Body: body})
			}
			if mode == "missing-param" || mode == "no-endpoint" {
				if err == nil {
					t.Fatal("expected error")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if reader.closes != 1 {
				t.Fatal("unused reader close count", reader.closes)
			}
		})
	}
}

func TestPipeStreamIsNotReplayable(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if _, err := io.WriteString(writer, "payload"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	calls := 0
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		calls++
		if readTest(r.Body) != "payload" {
			t.Fatal("pipe payload")
		}
		_ = r.Body.Close()
		return rawResponse(503, "", ""), nil
	}, WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
	_, err = streamRequest().Do(t.Context(), c, streamIn{Body: StreamBody{Reader: reader, ContentLength: 7}})
	httpErr, hasHTTP := errors.AsType[*HTTPError](err)
	if !errors.Is(err, ErrStreamNotSeekable) || !hasHTTP || httpErr.StatusCode != 503 || calls != 1 {
		t.Fatal(err, calls)
	}
	if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatal("pipe not closed", err)
	}
}

func TestDecodeJSONLargeAndEdgeCases(t *testing.T) {
	type payload struct {
		Value string `json:"value"`
	}
	largeVal := strings.Repeat("z", 6000)
	largeJSON := `{"value":"` + largeVal + `"}   `
	op := GET[struct{}, payload]("/")

	// Valid >4KB JSON across repeated calls (reusing small buffer & decoder pools) with JSON options.
	cStrict := NewClient(WithEndpoints("http://example.test"), WithJSONOptions(jsonv2.RejectUnknownMembers(true)), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", largeJSON), nil
	})))
	for range 3 {
		out, err := op.Do(t.Context(), cStrict, struct{}{})
		if err != nil || out.Value != largeVal {
			t.Fatalf("large valid JSON: len=%d err=%v", len(out.Value), err)
		}
	}

	// Valid >4KB JSON with download progress callback.
	var lastN, lastTotal int64
	out, err := op.Do(t.Context(), cStrict, struct{}{}, WithDownloadProgress(func(n, total int64) {
		lastN, lastTotal = n, total
	}))
	if err != nil || out.Value != largeVal || lastN != int64(len(largeJSON)) || lastTotal != int64(len(largeJSON)) {
		t.Fatalf("large progress JSON: len=%d lastN=%d lastTotal=%d err=%v", len(out.Value), lastN, lastTotal, err)
	}

	for _, tc := range []struct {
		name      string
		body      string
		limit     int64
		strict    bool
		progress  bool
		wantLarge bool
	}{
		{"trailing valid token >4KB", `{"value":"` + largeVal + `"} {"extra":1}`, 0, false, false, false},
		{"trailing garbage >4KB", `{"value":"` + largeVal + `"} garbage`, 0, false, false, false},
		{"malformed >4KB", `{"value":"` + largeVal, 0, false, false, false},
		{"unknown field >4KB", `{"value":"` + largeVal + `","unknown":1}`, 0, true, false, false},
		{"too large >4KB", `{"value":"` + largeVal + `"}`, 5000, false, false, true},
		{"trailing too large >4KB", `{"value":"` + largeVal + `"}   `, 4096, false, false, true},
		{"empty with progress", "", 0, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := []ClientOption{
				WithEndpoints("http://example.test"),
				WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
					return rawResponse(200, "application/json", tc.body), nil
				})),
			}
			if tc.limit > 0 {
				opts = append(opts, WithMaxResponseBytes(tc.limit))
			}
			if tc.strict {
				opts = append(opts, WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
			}
			var callOpts []CallOption
			if tc.progress {
				callOpts = append(callOpts, WithDownloadProgress(func(int64, int64) {}))
			}
			_, err := op.Do(t.Context(), NewClient(opts...), struct{}{}, callOpts...)
			if err == nil || errors.Is(err, ErrBodyTooLarge) != tc.wantLarge {
				t.Fatalf("%s: wantLarge=%v err=%v", tc.name, tc.wantLarge, err)
			}
		})
	}
}
