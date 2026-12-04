package middleware_test

import (
	"context"
	"errors"
	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	. "github.com/ecospec/defgo/middleware"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func newHTTPReq(ctx context.Context, method, rawURL string, body io.ReadCloser) *http.Request {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		panic(err)
	}
	return req
}

func okRT() http.RoundTripper {
	return defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	})
}

type countedBody struct {
	io.Reader
	closed *atomic.Int64
}

func (b *countedBody) Close() error { b.closed.Add(1); return nil }

func TestBasicAuth(t *testing.T) {
	for _, existing := range []string{"", "custom"} {
		want := "Basic dXNlcjpwYXNz"
		if existing != "" {
			want = existing
		}
		req := newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)
		if existing != "" {
			req.Header.Set("Authorization", existing)
		}
		mw := BasicAuth("user", "pass")(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") != want {
				t.Fatal(r.Header)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		}))
		if _, err := mw.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
		if req.Header.Get("Authorization") != existing {
			t.Fatal("mutated original")
		}
	}
	reqNilHeader := &http.Request{Method: http.MethodGet}
	reqNilHeader.Header = nil
	rt := BasicAuth("u", "p")(okRT())
	if _, err := rt.RoundTrip(reqNilHeader); err != nil {
		t.Fatal(err)
	}
	reqWithHdr := newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)
	reqWithHdr.Header.Set("X-Trace", "1")
	_, _ = BasicAuth("u", "p")(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		r.Header.Add("X-Trace", "2")
		if r.Header.Get("Authorization") == "" || len(r.Header["X-Trace"]) != 2 {
			t.Fatal(r.Header)
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	})).RoundTrip(reqWithHdr)
	if len(reqWithHdr.Header["X-Trace"]) != 1 || reqWithHdr.Header.Get("Authorization") != "" {
		t.Fatalf("mutated request headers: %v", reqWithHdr.Header)
	}
}

func TestIdempotencyKeyDefaultsAndCustom(t *testing.T) {
	mw := IdempotencyKey("")
	for _, method := range []string{"POST", "patch", "GET"} {
		r := newHTTPReq(t.Context(), method, "https://example.test/", nil)
		_, err := mw(defgo.RoundTripperFunc(func(got *http.Request) (*http.Response, error) {
			key := got.Header.Get("Idempotency-Key")
			if method == "GET" {
				if key != "" {
					t.Fatalf("unexpected GET idempotency key: %q", key)
				}
			} else if len(key) != 36 {
				t.Fatalf("expected UUID key for %s, got %q", method, key)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		})).RoundTrip(r)
		if err != nil {
			t.Fatal(err)
		}
		if r.Header.Get("Idempotency-Key") != "" {
			t.Fatal("mutated original")
		}
	}

	var calls atomic.Int64
	custom := IdempotencyKey("X-Key", func(*http.Request) string {
		if n := calls.Add(1); n == 1 {
			return "k-1"
		}
		return ""
	})
	rt := custom(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Key") == "" && calls.Load() == 1 {
			t.Fatal("expected generated X-Key")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	}))
	if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)); err != nil {
		t.Fatal(err)
	}
	existing := newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)
	existing.Header.Set("X-Key", "existing")
	if _, err := custom(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Key") != "existing" {
			t.Fatal(r.Header)
		}
		return okRT().RoundTrip(r)
	})).RoundTrip(existing); err != nil {
		t.Fatal(err)
	}
	nilHeaderReq := &http.Request{Method: http.MethodPost}
	nilHeaderReq.Header = nil
	if _, err := IdempotencyKey("X-Key", func(*http.Request) string { return "gen" })(okRT()).RoundTrip(nilHeaderReq); err != nil {
		t.Fatal(err)
	}
}

func TestIdempotencyAcrossAutomaticRetries(t *testing.T) {
	var calls, keys int
	var sent []string
	c := defgo.NewClient(
		defgo.WithEndpoints("http://test"),
		defgo.WithMiddleware(IdempotencyKey("", func(*http.Request) string { keys++; return strconv.Itoa(keys) })),
		defgo.WithRetry(defgo.RetryOptions{Methods: []string{"POST"}, BaseDelay: time.Nanosecond, Jitter: -1}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			sent = append(sent, r.Header.Get("Idempotency-Key"))
			status := 200
			if calls == 1 {
				status = 503
			}
			return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
		})),
	)
	op := defgo.POST[struct{}, struct{}]("/", defgo.WithMeta(map[string]any{"name": "retry"}))
	if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if keys != 1 || !slices.Equal(sent, []string{"1", "1"}) {
		t.Fatal(keys, sent)
	}
}

func TestBulkheadFIFOOverflowAndCancellation(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		limit := ConcurrencyLimit(1, 3)
		release := make(chan struct{})
		var order []int
		var wg sync.WaitGroup
		rt := limit(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
			order = append(order, attempt)
			<-release
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		}))
		makeReq := func(ctx context.Context, attempt int) *http.Request {
			r := newHTTPReq(ctx, http.MethodGet, "https://example.test/", nil)
			r.Header.Set("X-Attempt", strconv.Itoa(attempt))
			return r
		}
		wg.Go(func() {
			if _, err := rt.RoundTrip(makeReq(t.Context(), 0)); err != nil {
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
				_, err := rt.RoundTrip(makeReq(ctx, i))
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
		overflowBody := &countedBody{Reader: strings.NewReader("drop"), closed: new(atomic.Int64)}
		_, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", overflowBody))
		if !errors.Is(err, ErrBulkheadOverflow) || overflowBody.closed.Load() != 1 {
			t.Fatal(err, overflowBody.closed.Load())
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
		if _, err := limit(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
			t.Fatal("leaked permit", err)
		}
	})
}

type handoffCancelCtx struct {
	context.Context
	errCalls atomic.Int32
}

func (c *handoffCancelCtx) Done() <-chan struct{} { return nil }
func (c *handoffCancelCtx) Err() error {
	if c.errCalls.Add(1) == 1 {
		return nil
	}
	return context.Canceled
}

func TestBulkheadCancellationHandoff(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	t.Run("deterministic", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limit := ConcurrencyLimit(1, 1)
			release := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				if _, err := limit(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
					<-release
					return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
				})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()

			waiterBody := &countedBody{Reader: strings.NewReader("waiter"), closed: new(atomic.Int64)}
			hctx := &handoffCancelCtx{Context: t.Context()}
			wg.Go(func() {
				_, err := limit(okRT()).RoundTrip(newHTTPReq(hctx, http.MethodPost, "https://example.test/", waiterBody))
				if !errors.Is(err, context.Canceled) {
					t.Errorf("got err = %v, want context.Canceled", err)
				}
			})
			synctest.Wait()

			close(release)
			wg.Wait()
			if waiterBody.closed.Load() != 1 || hctx.errCalls.Load() != 2 {
				t.Fatalf("closed=%d errCalls=%d", waiterBody.closed.Load(), hctx.errCalls.Load())
			}
			if _, err := limit(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
				t.Fatal("permit leaked", err)
			}
		})
	})

	t.Run("concurrent", func(t *testing.T) {
		for range 20 {
			entered := make(chan struct{})
			release := make(chan struct{})
			var wg sync.WaitGroup
			limit := ConcurrencyLimit(1, 1)
			blockingRT := limit(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				close(entered)
				<-release
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
			}))
			wg.Go(func() {
				_, _ = blockingRT.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
			})
			<-entered
			ctx, cancel := context.WithCancel(t.Context())
			wg.Go(func() {
				_, _ = limit(okRT()).RoundTrip(newHTTPReq(ctx, http.MethodGet, "https://example.test/", nil))
			})
			wg.Go(func() { cancel() })
			close(release)
			wg.Wait()
			if _, err := limit(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
				t.Fatal("permit leaked", err)
			}
		}
	})
}

func TestBulkheadKeysAndInvalidLimit(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		limit := ConcurrencyLimit(1, 0, nil, WithBulkheadKey(func(r *http.Request) string { return r.URL.Path }))
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = limit(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				<-release
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
			})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/a", nil))
		})
		synctest.Wait()
		if _, err := limit(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/b", nil)); err != nil {
			t.Fatal(err)
		}
		if _, err := limit(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/a", nil)); !errors.Is(err, ErrBulkheadOverflow) {
			t.Fatal(err)
		}
		close(release)
		wg.Wait()
	})
	if _, err := ConcurrencyLimit(0, 0)(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err == nil || !strings.Contains(err.Error(), "positive") {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ConcurrencyLimit(1, -1)(okRT()).RoundTrip(newHTTPReq(ctx, http.MethodGet, "https://example.test/", nil)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestBulkheadReleasesDuringRetryBackoff(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int64
		limit := ConcurrencyLimit(1, 0)
		var wg sync.WaitGroup
		c := defgo.NewClient(
			defgo.WithEndpoints("http://test"),
			defgo.WithAttemptMiddleware(limit),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Hour, MaxDelay: time.Hour, Jitter: -1}),
			defgo.WithTransport(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				status := 200
				if requests.Add(1) == 1 {
					status = 503
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
			})),
		)
		op := defgo.GET[struct{}, struct{}]("/", defgo.WithMeta(map[string]any{"name": "retry"}))
		wg.Go(func() {
			if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		if requests.Load() != 1 {
			t.Fatal(requests.Load())
		}
		if _, err := op.Do(t.Context(), c, struct{}{}, defgo.WithCallRetry(defgo.RetryOptions{NoRetries: true})); err != nil {
			t.Fatal("bulkhead held during sleep", err)
		}
		wg.Wait()
		if requests.Load() != 3 {
			t.Fatal(requests.Load())
		}
	})
}

func TestRefreshingBearerCases(t *testing.T) {
	missing := RefreshingBearer()
	if _, err := missing(okRT()).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err == nil || !strings.Contains(err.Error(), "required") {
		t.Fatal(err)
	}
	for _, mode := range []string{"success", "error", "panic", "nonreplayable", "getbody-err", "custom", "external"} {
		t.Run(mode, func(t *testing.T) {
			token := "old"
			refreshes, calls := 0, 0
			opts := []RefreshingBearerOption{
				nil,
				WithTokenReader(func() string { return token }),
				WithTokenRefresher(func(context.Context, string) (string, error) {
					refreshes++
					if mode == "error" {
						return "", errors.New("refresh failed")
					}
					if mode == "panic" {
						panic("refresh")
					}
					token = "new"
					return token, nil
				}),
			}
			header := "Authorization"
			if mode == "custom" {
				header = "X-Token"
				opts = append(opts, WithRefreshHeader(header), WithShouldRefresh(func(r *http.Response) bool { return r.StatusCode == 403 }))
			}
			mw := RefreshingBearer(opts...)
			req := newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)
			switch mode {
			case "nonreplayable":
				req.Body = io.NopCloser(strings.NewReader("once"))
				req.GetBody = nil
			case "getbody-err":
				req.Body = io.NopCloser(strings.NewReader("payload"))
				req.GetBody = func() (io.ReadCloser, error) { return nil, errors.New("rewind boom") }
			default:
				req.Body = io.NopCloser(strings.NewReader("payload"))
				req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("payload")), nil }
			}
			rt := mw(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					if r.Header.Get(header) != "Bearer old" {
						t.Fatal(r.Header)
					}
					status := 401
					if mode == "custom" {
						status = 403
					}
					if mode == "external" {
						token = "new"
					}
					return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
				}
				if r.Header.Get(header) != "Bearer new" {
					t.Fatal(r.Header)
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
			}))
			resp, err := rt.RoundTrip(req)
			if mode == "error" || mode == "panic" || mode == "getbody-err" {
				if err == nil || calls != 1 {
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
			if resp.StatusCode != 200 || calls != 2 {
				t.Fatal(resp, calls)
			}
			want := 1
			if mode == "external" {
				want = 0
			}
			if refreshes != want {
				t.Fatal(refreshes)
			}
			if req.Header.Get(header) != "" {
				t.Fatal("mutated original")
			}
		})
	}
	nilHdr := &http.Request{Method: http.MethodGet}
	if _, err := RefreshingBearer(WithTokenReader(func() string { return "t" }), WithTokenRefresher(func(context.Context, string) (string, error) { return "t", nil }))(okRT()).RoundTrip(nilHdr); err != nil {
		t.Fatal(err)
	}
}

func TestRefreshingBearerConcurrent(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		var refreshes atomic.Int64
		var token atomic.Value
		token.Store("old")
		var arrivals atomic.Int64
		ready := make(chan struct{})
		mw := RefreshingBearer(
			WithTokenReader(func() string { return token.Load().(string) }),
			WithTokenRefresher(func(context.Context, string) (string, error) {
				refreshes.Add(1)
				time.Sleep(time.Second)
				token.Store("new")
				return "new", nil
			}),
		)
		rt := mw(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") == "Bearer old" {
				if arrivals.Add(1) == 32 {
					close(ready)
				}
				<-ready
				return &http.Response{StatusCode: 401, Header: make(http.Header), Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		}))
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				resp, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
				if err != nil || resp.StatusCode != 200 {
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
	defer defgotest.AssertNoGoroutineLeaks(t)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var wg sync.WaitGroup
		mw := RefreshingBearer(
			WithTokenReader(func() string { return "old" }),
			WithTokenRefresher(func(context.Context, string) (string, error) { <-release; return "new", nil }),
		)
		rt := mw(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			status := 200
			if r.Header.Get("Authorization") == "Bearer old" {
				status = 401
			}
			return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
		}))
		wg.Go(func() {
			if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		wg.Go(func() {
			_, err := rt.RoundTrip(newHTTPReq(ctx, http.MethodGet, "https://example.test/", nil))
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
	mw := RefreshingBearer(
		WithTokenReader(func() string { return "old" }),
		WithTokenRefresher(func(context.Context, string) (string, error) {
			if closed.Load() != 1 {
				t.Error("401 body still open")
			}
			return "new", nil
		}),
	)
	c := defgo.NewClient(
		defgo.WithEndpoints("http://test"),
		defgo.WithMiddleware(mw),
		defgo.WithTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			status := 200
			if r.Header.Get("Authorization") == "Bearer old" {
				status = 401
			}
			return &http.Response{
				StatusCode: status,
				Header:     http.Header{"Content-Type": {"text/plain"}},
				Body:       &countedBody{Reader: strings.NewReader("payload"), closed: &closed},
			}, nil
		})),
	)
	op := defgo.GET[struct{}, string]("/", defgo.WithMeta(map[string]any{"name": "refresh"}))
	if out, err := op.Do(t.Context(), c, struct{}{}); err != nil || out != "payload" {
		t.Fatal(out, err)
	}
	if closed.Load() != 2 {
		t.Fatal(closed.Load())
	}
}

func TestRefreshFailureCanRecoverOnLaterCall(t *testing.T) {
	var attempts int
	mw := RefreshingBearer(
		WithTokenReader(func() string { return "old" }),
		WithTokenRefresher(func(context.Context, string) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errors.New("temporary failure")
			}
			return "new", nil
		}),
	)
	rt := mw(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		status := 200
		if r.Header.Get("Authorization") == "Bearer old" {
			status = 401
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
	}))
	if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err == nil || !strings.Contains(err.Error(), "temporary failure") {
		t.Fatal(err)
	}
	resp, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
	if err != nil || resp.StatusCode != 200 || attempts != 2 {
		t.Fatal(resp, err, attempts)
	}
}

func TestRefreshingBearerDelayedUnauthorized(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(strconv.FormatBool(failed), func(t *testing.T) {
			var refreshes atomic.Int32
			refreshErr := errors.New("refresh unavailable")
			mw := RefreshingBearer(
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
			next := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				status := 200
				if req.Header.Get("Authorization") == "Bearer old" {
					status = 401
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
			})
			go func() {
				first := true
				resp, err := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
					if first {
						first = false
						close(entered)
						<-release
					}
					return next.RoundTrip(req)
				})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
				if err == nil && resp.StatusCode != 200 {
					err = errors.New("unexpected non-200 status")
				}
				done <- err
			}()
			<-entered
			_, ownerErr := mw(next).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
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
