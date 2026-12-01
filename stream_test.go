package defgo_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	. "github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/middleware"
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

func streamRequest(body StreamBody) *Request0[NoBody, NoBody] {
	return PUT0[NoBody, NoBody]("stream", BodySpec0[NoBody, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: body}, nil }})
}

func TestStreamReplay(t *testing.T) {
	for _, kind := range []string{"factory", "factory-only", "seek"} {
		for _, flow := range []string{"retry", "interceptor-retry", "refresh", "refresh-and-retry"} {
			for _, injected := range []bool{false, true} {
				t.Run(kind+"/"+flow+"/injected="+map[bool]string{false: "false", true: "true"}[injected], func(t *testing.T) {
					var readers []*countedStream
					factoryCalls := 0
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
						body.GetBody = func() (io.ReadCloser, error) { factoryCalls++; return fresh(), nil }
						if kind == "factory" {
							body.Reader = fresh()
						}
					}
					var hooks []Interceptor
					if injected {
						hooks = append(hooks, HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
							r = r.Clone()
							r.Body = body
							return next(ctx, r)
						}))
					}
					if flow == "interceptor-retry" {
						hooks = append(hooks, HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
							if !r.Replayable {
								t.Error("replayable stream flagged false")
							}
							return next(ctx, r)
						}))
					}
					token, refreshes := "old", 0
					if strings.HasPrefix(flow, "refresh") {
						hooks = append(hooks, middleware.RefreshingBearerHTTP(
							middleware.WithTokenReader(func() string { return token }),
							middleware.WithTokenRefresher(func(context.Context, string) (string, error) { refreshes++; token = "new"; return token, nil }),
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
					}, WithInterceptors(hooks...), WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
					op := streamRequest(body)
					if injected {
						op = PUT0[NoBody, NoBody]("injected", BodySpec0[NoBody, NoBody]{Path: "/"})
					}
					_, err := op.Do(t.Context(), c)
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
					if kind == "seek" {
						if seeker.closes != 1 || seeker.probes != 1 || seeker.rewinds != calls-1 {
							t.Fatal(seeker)
						}
					} else {
						wantFactories := calls
						if kind == "factory" {
							wantFactories--
						}
						if factoryCalls != wantFactories {
							t.Fatal("factory calls", factoryCalls, wantFactories)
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

func TestNonReplayableStreamRetryCriteria(t *testing.T) {
	for _, mode := range []string{"retry", "no-policy", "no-retries", "zero-retries", "status400", "method", "hook-false", "hook-true", "retry-after", "ignore-retry-after", "hook-error", "hook-panic", "cancel", "network", "probe-failed"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			policy := RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1, Budget: &balancer.RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second, Now: func() time.Duration { return 0 }}}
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
				r.Body.Close()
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
			_, err := streamRequest(body).Do(ctx, c)
			wantCode := FaultHTTPStatus
			if mode == "hook-error" || mode == "hook-panic" {
				wantCode = FaultExtHookFailed
			}
			if mode == "cancel" {
				wantCode = FaultNetAborted
			}
			if mode == "network" {
				wantCode = FaultNetUnreachable
			}
			requireCode(t, err, wantCode)
			if calls != 1 || errors.Is(err, ErrStreamNotSeekable) != sentinel {
				t.Fatal(calls, err)
			}
			if mode != "no-policy" && !c.RetryBudget().AllowRetry() {
				t.Fatal("non-replayable stream consumed retry budget")
			}
			if mode == "probe-failed" {
				if seeker.closes != 1 || seeker.probes != 1 || seeker.rewinds != 0 {
					t.Fatal(seeker)
				}
			} else if reader.closes != 1 {
				t.Fatal("close count", reader.closes)
			}
		})
	}
}

func TestStreamRefusesInterceptorReplay(t *testing.T) {
	for _, injected := range []bool{false, true} {
		reader := &countedStream{Reader: strings.NewReader("payload")}
		body := StreamBody{Reader: reader, ContentLength: 7}
		calls := 0
		hook := HTTPInterceptor(func(ctx context.Context, req *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
			if injected {
				req.Body = body
			}
			first := req.Clone()
			if _, err := next(ctx, first); err != nil {
				return nil, err
			}
			if first.Replayable {
				t.Error("consumed stream still marked replayable")
			}
			return next(ctx, req.Clone())
		})
		c := stubClient(func(r *http.Request) (*http.Response, error) {
			calls++
			readTest(r.Body)
			r.Body.Close()
			return rawResponse(401, "", ""), nil
		}, WithInterceptors(hook))
		op := streamRequest(body)
		if injected {
			op = PUT0[NoBody, NoBody]("injected", BodySpec0[NoBody, NoBody]{Path: "/"})
		}
		_, err := op.Do(t.Context(), c)
		requireCode(t, err, FaultReqBuildFailed)
		if !errors.Is(err, ErrStreamNotSeekable) || calls != 1 || reader.closes != 1 {
			t.Fatal(err, calls, reader.closes)
		}
	}
}

func TestStreamFactoryAndSeekFailures(t *testing.T) {
	boom := errors.New("reopen failed")
	for _, mode := range []string{"nil-stream", "factory-error-first", "factory-error-retry", "factory-nil-first", "factory-nil-retry", "seek-error"} {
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
				body.GetBody = func() (io.ReadCloser, error) {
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
				r.Body.Close()
				return rawResponse(503, "", ""), nil
			}, WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
			_, err := streamRequest(body).Do(t.Context(), c)
			requireCode(t, err, FaultReqBuildFailed)
			wantCalls := 0
			if strings.HasSuffix(mode, "retry") || mode == "seek-error" {
				wantCalls = 1
			}
			if calls != wantCalls || errors.Is(err, ErrStreamNotSeekable) != (mode == "seek-error") {
				t.Fatal(calls, err)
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
			body := StreamBody{Reader: reader, GetBody: func() (io.ReadCloser, error) { t.Error("unused factory called"); return nil, nil }}
			var hooks []Interceptor
			if mode == "short-circuit" {
				hooks = append(hooks, HTTPInterceptor(func(context.Context, *HTTPRequest, HTTPNext) (*HTTPResponse, error) {
					return MakeResponse(204, nil, nil), nil
				}))
			}
			if mode == "raw-override" {
				hooks = append(hooks, HTTPInterceptor(func(ctx context.Context, req *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
					req.RawBody = []byte("override")
					return next(ctx, req)
				}))
			}
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				if readTest(r.Body) != "override" {
					t.Error("incorrect raw body")
				}
				r.Body.Close()
				return rawResponse(204, "", ""), nil
			}, WithInterceptors(hooks...))
			if mode == "no-endpoint" {
				c = NewClient()
			}
			op := streamRequest(body)
			if mode == "missing-param" {
				op = PUT0[NoBody, NoBody]("missing", BodySpec0[NoBody, NoBody]{Path: "/{id}", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: body}, nil }})
			}
			_, err := op.Do(t.Context(), c)
			if mode == "missing-param" {
				requireCode(t, err, FaultReqBuildFailed)
			} else if mode == "no-endpoint" {
				requireCode(t, err, FaultNetUnreachable)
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
		r.Body.Close()
		return rawResponse(503, "", ""), nil
	}, WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
	_, err = streamRequest(StreamBody{Reader: reader, ContentLength: 7}).Do(t.Context(), c)
	if !errors.Is(err, ErrStreamNotSeekable) || CodeOf(err) != FaultHTTPStatus || calls != 1 {
		t.Fatal(err, calls)
	}
	if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatal("pipe not closed", err)
	}
}
