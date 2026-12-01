package middleware_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/internal/testutil"
	. "github.com/defjs/defgo/middleware"
)

func okNext(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
	return defgo.MakeResponse(200, nil, nil), nil
}
func TestBasicAuth(t *testing.T) {
	for _, existing := range []string{"", "custom"} {
		want := "Basic dXNlcjpwYXNz"
		if existing != "" {
			want = existing
		}
		headers := make(http.Header)
		if existing != "" {
			headers.Set("Authorization", existing)
		}
		req := &defgo.HTTPRequest{Headers: headers}
		_, err := BasicAuthHTTP("user", "pass")(t.Context(), req, func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			if r.Headers.Get("Authorization") != want {
				t.Fatal(r.Headers)
			}
			return defgo.MakeResponse(200, nil, nil), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = BasicAuthSSE("user", "pass")(t.Context(), &defgo.SSERequest{Headers: headers}, func(_ context.Context, r *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
			if r.Headers.Get("Authorization") != want {
				t.Fatal(r.Headers)
			}
			return &defgo.SSEOpenInfo{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if req.Headers.Get("Authorization") != existing {
			t.Fatal("mutated original")
		}
	}
	_, err := BasicAuthHTTP("u", "p")(t.Context(), &defgo.HTTPRequest{}, okNext)
	if err != nil {
		t.Fatal(err)
	}
	_, err = BasicAuthSSE("u", "p")(t.Context(), &defgo.SSERequest{}, func(context.Context, *defgo.SSERequest) (*defgo.SSEOpenInfo, error) { return &defgo.SSEOpenInfo{}, nil })
	if err != nil {
		t.Fatal(err)
	}
}
func TestBulkheadFIFOOverflowAndCancellation(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		limit := ConcurrencyLimitHTTP(1, 3)
		release := make(chan struct{})
		var order []int
		var wg sync.WaitGroup
		next := func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			order = append(order, r.Attempt)
			<-release
			return defgo.MakeResponse(200, nil, nil), nil
		}
		wg.Go(func() {
			_, err := limit(t.Context(), &defgo.HTTPRequest{Attempt: 0}, next)
			if err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		cancelled, cancel := context.WithCancel(t.Context())
		for i := 1; i <= 3; i++ {
			ctx := t.Context()
			if i == 2 {
				ctx = cancelled
			}
			wg.Go(func() {
				_, err := limit(ctx, &defgo.HTTPRequest{Attempt: i}, next)
				if i == 2 {
					if !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
				} else if err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()
		}
		_, err := limit(t.Context(), &defgo.HTTPRequest{Attempt: 4}, next)
		if defgo.CodeOf(err) != defgo.FaultExtInterceptorFailed || !errors.Is(err, ErrBulkheadOverflow) {
			t.Fatal(err)
		}
		overflow, ok := errors.AsType[*BulkheadOverflowError](err)
		if !ok || overflow.MaxConcurrency != 1 || overflow.MaxQueue != 3 || overflow.Key != "" {
			t.Fatal(overflow)
		}
		if !strings.Contains(overflow.Error(), "queue=3") {
			t.Fatal(overflow)
		}
		cancel()
		synctest.Wait()
		release <- struct{}{}
		synctest.Wait()
		release <- struct{}{}
		synctest.Wait()
		release <- struct{}{}
		wg.Wait()
		if !slices.Equal(order, []int{0, 1, 3}) {
			t.Fatal(order)
		}
		if _, err := limit(t.Context(), &defgo.HTTPRequest{}, okNext); err != nil {
			t.Fatal("leaked permit", err)
		}
	})
}
func TestBulkheadCancellationHandoff(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	for range 100 {
		limit := ConcurrencyLimitHTTP(1, 1)
		entered := make(chan struct{})
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = limit(t.Context(), &defgo.HTTPRequest{}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				close(entered)
				<-release
				return defgo.MakeResponse(200, nil, nil), nil
			})
		})
		<-entered
		ctx, cancel := context.WithCancel(t.Context())
		wg.Go(func() { _, _ = limit(ctx, &defgo.HTTPRequest{}, okNext) })
		wg.Go(func() { cancel() })
		close(release)
		wg.Wait()
		if _, err := limit(t.Context(), &defgo.HTTPRequest{}, okNext); err != nil {
			t.Fatal("permit leaked", err)
		}
	}
}
func TestBulkheadKeysAndInvalidLimit(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		limit := ConcurrencyLimitHTTP(1, 0, WithBulkheadKey(func(r defgo.HTTPRequest) string { return r.Path }))
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = limit(t.Context(), &defgo.HTTPRequest{Path: "a"}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				<-release
				return defgo.MakeResponse(200, nil, nil), nil
			})
		})
		synctest.Wait()
		if _, err := limit(t.Context(), &defgo.HTTPRequest{Path: "b"}, okNext); err != nil {
			t.Fatal(err)
		}
		if _, err := limit(t.Context(), &defgo.HTTPRequest{Path: "a"}, okNext); !errors.Is(err, ErrBulkheadOverflow) {
			t.Fatal(err)
		}
		close(release)
		wg.Wait()
	})
	if _, err := ConcurrencyLimitHTTP(0, 0)(t.Context(), &defgo.HTTPRequest{}, okNext); defgo.CodeOf(err) != defgo.FaultExtInterceptorFailed {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ConcurrencyLimitHTTP(1, -1)(ctx, &defgo.HTTPRequest{}, okNext); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func TestBulkheadReleasesDuringRetryBackoff(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int64
		limit := ConcurrencyLimitHTTP(1, 0)
		var wg sync.WaitGroup
		c := defgo.NewClient(defgo.WithEndpoint("http://test"), defgo.WithInterceptors(limit), defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Hour, MaxDelay: time.Hour, Jitter: -1}), defgo.WithTransportFunc(func(*http.Request) (*http.Response, error) {
			status := 200
			if requests.Add(1) == 1 {
				status = 503
			}
			return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
		}))
		op := defgo.GET0[defgo.NoBody, defgo.NoBody]("retry", defgo.QuerySpec0[defgo.NoBody, defgo.NoBody]{Path: "/"})
		wg.Go(func() {
			if _, err := op.Do(t.Context(), c); err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		if requests.Load() != 1 {
			t.Fatal(requests.Load())
		}
		if _, err := op.Do(t.Context(), c, defgo.WithCallRetry(defgo.RetryOptions{NoRetries: true})); err != nil {
			t.Fatal("bulkhead held during sleep", err)
		}
		wg.Wait()
		if requests.Load() != 3 {
			t.Fatal(requests.Load())
		}
	})
}
func TestIdempotencyDefaultsAndLRU(t *testing.T) {
	interceptor := IdempotencyKeyHTTP("")
	for _, method := range []string{"POST", "patch", "GET"} {
		r := &defgo.HTTPRequest{Method: method, CorrelationID: "stable"}
		for range 2 {
			_, err := interceptor(t.Context(), r, func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				want := "stable"
				if method == "GET" {
					want = ""
				}
				if r.Headers.Get("Idempotency-Key") != want {
					t.Fatal(r.Headers)
				}
				return okNext(t.Context(), r)
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if r.Headers.Get("Idempotency-Key") != "" {
			t.Fatal("mutated original")
		}
	}
	var calls atomic.Int64
	custom := IdempotencyKeyHTTP("X-Key", func(r defgo.HTTPRequest) string { return fmt.Sprintf("%s-%d", r.CorrelationID, calls.Add(1)) })
	invoke := func(id string) string {
		t.Helper()
		var key string
		_, err := custom(t.Context(), &defgo.HTTPRequest{Method: "POST", CorrelationID: id}, func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			key = r.Headers.Get("X-Key")
			return okNext(t.Context(), r)
		})
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	first := invoke("first")
	if invoke("first") != first || calls.Load() != 1 {
		t.Fatal("no memoization")
	}
	_, err := custom(t.Context(), &defgo.HTTPRequest{Method: "POST", CorrelationID: "first", Headers: http.Header{"X-Key": {"existing"}}}, func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
		if r.Headers.Get("X-Key") != "existing" {
			t.Fatal(r.Headers)
		}
		return okNext(t.Context(), r)
	})
	if err != nil || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
	for i := range 4095 {
		invoke(fmt.Sprint(i))
	}
	if invoke("first") != first {
		t.Fatal("early eviction")
	}
	invoke("new")
	if invoke("0") == "0-2" {
		t.Fatal("LRU did not evict oldest")
	}
	if invoke("first") != first {
		t.Fatal("recent entry evicted")
	}
	var wg sync.WaitGroup
	before := calls.Load()
	for range 32 {
		wg.Go(func() { invoke("concurrent") })
	}
	wg.Wait()
	if calls.Load() != before+1 {
		t.Fatal(calls.Load(), before)
	}
}
func TestIdempotencyAcrossAutomaticRetries(t *testing.T) {
	var calls, keys int
	var sent []string
	c := defgo.NewClient(defgo.WithEndpoint("http://test"), defgo.WithInterceptors(IdempotencyKeyHTTP("", func(defgo.HTTPRequest) string { keys++; return fmt.Sprint(keys) })), defgo.WithRetry(defgo.RetryOptions{Methods: []string{"POST"}, BaseDelay: time.Nanosecond, Jitter: -1}), defgo.WithTransportFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		sent = append(sent, r.Header.Get("Idempotency-Key"))
		status := 200
		if calls == 1 {
			status = 503
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
	}))
	op := defgo.POST0[defgo.NoBody, defgo.NoBody]("retry", defgo.BodySpec0[defgo.NoBody, defgo.NoBody]{Path: "/"})
	if _, err := op.Do(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	if keys != 1 || !slices.Equal(sent, []string{"1", "1"}) {
		t.Fatal(keys, sent)
	}
}
func TestRefreshingBearerCases(t *testing.T) {
	missing := RefreshingBearerHTTP()
	if _, err := missing(t.Context(), &defgo.HTTPRequest{}, okNext); defgo.CodeOf(err) != defgo.FaultExtInterceptorFailed {
		t.Fatal(err)
	}
	for _, mode := range []string{"success", "error", "panic", "nonreplayable", "custom", "external"} {
		t.Run(mode, func(t *testing.T) {
			token := "old"
			refreshes, calls := 0, 0
			opts := []RefreshingBearerOption{WithTokenReader(func() string { return token }), WithTokenRefresher(func(context.Context, string) (string, error) {
				refreshes++
				if mode == "error" {
					return "", errors.New("refresh failed")
				}
				if mode == "panic" {
					panic("refresh")
				}
				token = "new"
				return token, nil
			})}
			header := "Authorization"
			if mode == "custom" {
				header = "X-Token"
				opts = append(opts, WithRefreshHeader(header), WithShouldRefresh(func(r *defgo.HTTPResponse) bool { return r.Status == 403 }))
			}
			interceptor := RefreshingBearerHTTP(opts...)
			req := &defgo.HTTPRequest{Replayable: mode != "nonreplayable"}
			resp, err := interceptor(t.Context(), req, func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				calls++
				if calls == 1 {
					if r.Headers.Get(header) != "Bearer old" {
						t.Fatal(r.Headers)
					}
					status := 401
					if mode == "custom" {
						status = 403
					}
					if mode == "external" {
						token = "new"
					}
					return defgo.MakeResponse(status, nil, nil), nil
				}
				if r.Headers.Get(header) != "Bearer new" {
					t.Fatal(r.Headers)
				}
				return defgo.MakeResponse(200, nil, nil), nil
			})
			if mode == "error" || mode == "panic" {
				if defgo.CodeOf(err) != defgo.FaultExtInterceptorFailed || calls != 1 {
					t.Fatal(err, calls)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "nonreplayable" {
				if calls != 1 || refreshes != 0 {
					t.Fatal(calls, refreshes)
				}
				return
			}
			if resp.Status != 200 || calls != 2 {
				t.Fatal(resp, calls)
			}
			want := 1
			if mode == "external" {
				want = 0
			}
			if refreshes != want {
				t.Fatal(refreshes)
			}
			if req.Headers.Get(header) != "" {
				t.Fatal("mutated original")
			}
		})
	}
}
func TestRefreshingBearerConcurrent(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		var refreshes atomic.Int64
		var token atomic.Value
		token.Store("old")
		var arrivals atomic.Int64
		ready := make(chan struct{})
		interceptor := RefreshingBearerHTTP(WithTokenReader(func() string { return token.Load().(string) }), WithTokenRefresher(func(context.Context, string) (string, error) {
			refreshes.Add(1)
			time.Sleep(time.Second)
			token.Store("new")
			return "new", nil
		}))
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				resp, err := interceptor(t.Context(), &defgo.HTTPRequest{Replayable: true}, func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
					if r.Headers.Get("Authorization") == "Bearer old" {
						if arrivals.Add(1) == 32 {
							close(ready)
						}
						<-ready
						return defgo.MakeResponse(401, nil, nil), nil
					}
					return defgo.MakeResponse(200, nil, nil), nil
				})
				if err != nil || resp.Status != 200 {
					t.Error(resp, err)
				}
			})
		}
		wg.Wait()
		if refreshes.Load() != 1 {
			t.Fatal(refreshes.Load())
		}
	})
}
func TestRefreshWaiterCancellation(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var wg sync.WaitGroup
		interceptor := RefreshingBearerHTTP(WithTokenReader(func() string { return "old" }), WithTokenRefresher(func(context.Context, string) (string, error) { <-release; return "new", nil }))
		next := func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			status := 200
			if r.Headers.Get("Authorization") == "Bearer old" {
				status = 401
			}
			return defgo.MakeResponse(status, nil, nil), nil
		}
		wg.Go(func() {
			if _, err := interceptor(t.Context(), &defgo.HTTPRequest{Replayable: true}, next); err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		wg.Go(func() {
			_, err := interceptor(ctx, &defgo.HTTPRequest{Replayable: true}, next)
			if !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		})
		synctest.Wait()
		cancel()
		synctest.Wait()
		close(release)
		wg.Wait()
	})
}
func TestResponseBodiesClosedBeforeReplay(t *testing.T) {
	var closed atomic.Int64
	interceptor := RefreshingBearerHTTP(WithTokenReader(func() string { return "old" }), WithTokenRefresher(func(context.Context, string) (string, error) {
		if closed.Load() != 1 {
			t.Error("401 body still open")
		}
		return "new", nil
	}))
	c := defgo.NewClient(defgo.WithEndpoint("http://test"), defgo.WithInterceptors(interceptor), defgo.WithTransportFunc(func(r *http.Request) (*http.Response, error) {
		status := 200
		if r.Header.Get("Authorization") == "Bearer old" {
			status = 401
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: &countedBody{Reader: strings.NewReader("payload"), closed: &closed}}, nil
	}))
	op := defgo.GET0[string, string]("refresh", defgo.QuerySpec0[string, string]{Path: "/"})
	if out, err := op.Do(t.Context(), c); err != nil || out != "payload" {
		t.Fatal(out, err)
	}
	if closed.Load() != 2 {
		t.Fatal(closed.Load())
	}
}

type countedBody struct {
	io.Reader
	closed *atomic.Int64
}

func (b *countedBody) Close() error { b.closed.Add(1); return nil }

func TestRefreshFailureCanRecoverOnLaterCall(t *testing.T) {
	var attempts int
	interceptor := RefreshingBearerHTTP(WithTokenReader(func() string { return "old" }), WithTokenRefresher(func(context.Context, string) (string, error) {
		attempts++
		if attempts == 1 {
			return "", errors.New("temporary failure")
		}
		return "new", nil
	}))
	next := func(_ context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
		status := 200
		if r.Headers.Get("Authorization") == "Bearer old" {
			status = 401
		}
		return defgo.MakeResponse(status, nil, nil), nil
	}
	req := &defgo.HTTPRequest{Replayable: true}
	if _, err := interceptor(t.Context(), req, next); defgo.CodeOf(err) != defgo.FaultExtInterceptorFailed {
		t.Fatal(err)
	}
	resp, err := interceptor(t.Context(), req, next)
	if err != nil || resp.Status != 200 || attempts != 2 {
		t.Fatal(resp, err, attempts)
	}
}

func TestRefreshingBearerDelayedUnauthorized(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprint(failed), func(t *testing.T) {
			var refreshes atomic.Int32
			refreshErr := errors.New("refresh unavailable")
			interceptor := RefreshingBearerHTTP(
				WithTokenReader(func() string { return "old" }),
				WithTokenRefresher(func(context.Context, string) (string, error) {
					refreshes.Add(1)
					if failed {
						return "", refreshErr
					}
					return "new", nil
				}),
			)
			entered, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			next := func(_ context.Context, req *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				status := 200
				if req.Headers.Get("Authorization") == "Bearer old" {
					status = 401
				}
				return defgo.MakeResponse(status, nil, nil), nil
			}
			go func() {
				first := true
				resp, err := interceptor(t.Context(), &defgo.HTTPRequest{Replayable: true}, func(ctx context.Context, req *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
					if first {
						first = false
						close(entered)
						<-release
					}
					return next(ctx, req)
				})
				if err == nil && resp.Status != 200 {
					err = fmt.Errorf("status = %d", resp.Status)
				}
				done <- err
			}()
			<-entered
			_, ownerErr := interceptor(t.Context(), &defgo.HTTPRequest{Replayable: true}, next)
			close(release)
			delayedErr := <-done
			if errors.Is(ownerErr, refreshErr) != failed || errors.Is(delayedErr, refreshErr) != failed {
				t.Fatalf("owner = %v, delayed = %v", ownerErr, delayedErr)
			}
			if !failed && (ownerErr != nil || delayedErr != nil) {
				t.Fatalf("%v, %v", ownerErr, delayedErr)
			}
			if refreshes.Load() != 1 {
				t.Fatalf("refreshes = %d", refreshes.Load())
			}
		})
	}
}
