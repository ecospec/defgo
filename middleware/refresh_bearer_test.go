package middleware_test

import (
	"context"
	"errors"
	"io"
	"net/http"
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
