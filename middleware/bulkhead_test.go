package middleware_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	. "github.com/ecospec/defgo/middleware"
)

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

func TestBulkheadCancellationHandoff(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	for range 100 {
		rt := ConcurrencyLimit(1, 1)(okRT())
		entered := make(chan struct{})
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = ConcurrencyLimit(1, 1)(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				return nil, nil
			})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
		})
		wg.Wait()
		wg = sync.WaitGroup{}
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
		if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
			t.Fatal("permit leaked", err)
		}
	}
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
