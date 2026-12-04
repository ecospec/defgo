package middleware_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/middleware"
)

func TestAdversarialRT07RefreshingBearerAndBulkhead(t *testing.T) {
	t.Run("RT-07a owner context cancel does not poison healthy peer", func(t *testing.T) {
		var token atomic.Value
		token.Store("expired")
		var refreshes atomic.Int32
		refreshStarted := make(chan struct{}, 1)
		releaseRefresh := make(chan struct{})

		mw := middleware.RefreshingBearer(
			middleware.WithTokenReader(func() string { return token.Load().(string) }),
			middleware.WithTokenRefresher(func(ctx context.Context, stale string) (string, error) {
				if err := ctx.Err(); err != nil {
					return "", err
				}
				refreshes.Add(1)
				select {
				case refreshStarted <- struct{}{}:
				default:
				}
				<-releaseRefresh
				token.Store("fresh")
				return "fresh", nil
			}),
		)
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Header.Get("Authorization") != "Bearer fresh" {
				return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		}))

		ownerCtx, cancelOwner := context.WithCancel(context.Background())
		ownerErrCh := make(chan error, 1)
		go func() {
			_, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/a", nil).WithContext(ownerCtx))
			ownerErrCh <- err
		}()
		<-refreshStarted

		peerDone := make(chan error, 1)
		go func() {
			resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/b", nil))
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			peerDone <- err
		}()

		// Give peer a brief moment to join the in-flight singleflight wait before canceling ownerCtx.
		time.Sleep(15 * time.Millisecond)
		cancelOwner()
		if err := <-ownerErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected owner context.Canceled, got %v", err)
		}
		close(releaseRefresh)
		if err := <-peerDone; err != nil {
			t.Fatalf("healthy peer poisoned by owner cancel: %v", err)
		}
		if refreshes.Load() != 1 {
			t.Fatalf("refreshes = %d, want 1", refreshes.Load())
		}
	})

	t.Run("RT-07b sequential post-failure recovery clears failed flight", func(t *testing.T) {
		// Note: intentional anti-thundering-herd coalescing for pre-flight seen!=flight callers
		// is preserved by TestRefreshingBearerDelayedUnauthorized; post-failure sequential
		// callers observe seen==flight and trigger a new refresh cleanly.
		var refreshes atomic.Int32
		mw := middleware.RefreshingBearer(
			middleware.WithTokenReader(func() string { return "stale" }),
			middleware.WithTokenRefresher(func(ctx context.Context, stale string) (string, error) {
				if refreshes.Add(1) == 1 {
					return "", errors.New("transient idp error")
				}
				return "recovered", nil
			}),
		)
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Header.Get("Authorization") != "Bearer recovered" {
				return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
		}))
		if _, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/1", nil)); err == nil {
			t.Fatal("expected first failure")
		}
		resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/2", nil))
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("sequential recovery failed: resp=%v err=%v", resp, err)
		}
	})

	t.Run("RT-07c ConcurrencyLimit keyFn panic does not deadlock", func(t *testing.T) {
		mw := middleware.ConcurrencyLimit(1, 0, middleware.WithBulkheadKey(func(req *http.Request) string {
			if req.URL.Path == "/panic" {
				panic("bad key")
			}
			return "ok"
		}))
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
		}))
		func() {
			defer func() { _ = recover() }()
			_, _ = rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/panic", nil))
		}()
		resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/ok", nil))
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("bulkhead deadlocked after keyFn panic: resp=%v err=%v", resp, err)
		}
	})

	t.Run("RT-07a sole waiter cancel abandons flight cleanly and pre-canceled ctx exits", func(t *testing.T) {
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		mw := middleware.RefreshingBearer(
			middleware.WithTokenReader(func() string { return "stale" }),
			middleware.WithTokenRefresher(func(ctx context.Context, stale string) (string, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				<-release
				return "", ctx.Err()
			}),
		)
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
		}))
		// Pre-canceled right after 401 hits ctx.Err() at top of refresh loop
		cctx, ccancel := context.WithCancel(context.Background())
		rtPre := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			ccancel()
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
		}))
		if _, err := rtPre.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/pre", nil).WithContext(cctx)); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		// Sole waiter abandons flight, and second waiter arriving sees f.abandoned and restarts cleanly
		ctx1, cancel1 := context.WithCancel(context.Background())
		err1Ch := make(chan error, 1)
		go func() {
			_, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/sole", nil).WithContext(ctx1))
			err1Ch <- err
		}()
		<-started
		// Waiter 2 joins BEFORE ctx1 cancels, then ctx1 cancels, then ctx2 cancels or stays to watch f.abandoned!
		//Wait: if waiter 1 is SOLE waiter (`waiters == 1`), cancel1 abandons flight; then waiter 2 enters while flight abandoned or wakes after release!
		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected err1 context.Canceled, got %v", err)
		}
		// Now flight is abandoned (`f.abandoned == true`), start waiter 2 before closing release so waiter 2 hits `if f.abandoned`!
		ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel2()
		err2Ch := make(chan error, 1)
		go func() {
			_, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/after", nil).WithContext(ctx2))
			err2Ch <- err
		}()
		time.Sleep(10 * time.Millisecond)
		close(release)
		if err := <-err2Ch; err == nil {
			t.Fatal("expected deadline/cancel error")
		}
	})
}

func TestAdversarialRT08HTTPTracePoolRace(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var logs bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewJSONHandler(&syncWriter{mu: &logMu, w: &logs}, nil))

	mw := middleware.HTTPTrace(logger)
	var oldHooks atomic.Int32
	baseRT := http.DefaultTransport
	rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/async-late-hook" {
			ct := httptrace.ContextClientTrace(req.Context())
			go func() {
				if ct != nil && ct.ConnectStart != nil {
					ct.ConnectStart("tcp", "127.0.0.1:80")
				}
				if ct != nil && ct.GotConn != nil {
					ct.GotConn(httptrace.GotConnInfo{Reused: true})
				}
			}()
			return nil, errors.New("aborted before response")
		}
		return baseRT.RoundTrip(req)
	}))

	var wg sync.WaitGroup
	for i := range 24 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			path := "/ok"
			if id%3 == 0 {
				path = "/async-late-hook"
			}
			if id == 1 {
				path = "/pending-hook"
			}
			ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
				GotConn: func(httptrace.GotConnInfo) { oldHooks.Add(1) },
			})
			req := httptest.NewRequest(http.MethodGet, srv.URL+path, nil).WithContext(ctx)
			if path == "/pending-hook" {
				// Trigger pending connect & dns state directly via a separate mock RT below
			}
			req.RequestURI = ""
			resp, err := rt.RoundTrip(req)
			if err == nil && resp != nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}(i)
	}
	wg.Wait()
	if oldHooks.Load() == 0 {
		t.Fatal("expected existing httptrace hooks to fire cleanly")
	}

	// Verify incomplete DNS/Connect traces retire pooled slogTrace safely.
	pendingRT := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		ct := httptrace.ContextClientTrace(req.Context())
		if req.URL.Path == "/pending-connect" && ct != nil && ct.ConnectStart != nil {
			ct.ConnectStart("tcp", "127.0.0.1:80")
		}
		if req.URL.Path == "/pending-dns" && ct != nil && ct.DNSStart != nil {
			ct.DNSStart(httptrace.DNSStartInfo{Host: "example.com"})
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody}, nil
	}))
	for _, p := range []string{"/pending-connect", "/pending-dns"} {
		resp, err := pendingRT.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com"+p, nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
}

type syncWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func TestAdversarialRT09SlogSecretRedaction(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	mw := middleware.Slog(logger)
	rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New(`failed /v1/cb?accessToken=tok123&next=https%3A%2F%2Falice%3Apw123%40evil.test%2F%3Fapi_key%3Dk999`)
	}))
	req := httptest.NewRequest(http.MethodGet, "https://api.example.com/cb?password_hash=ph1&passwordHash=phCamel&accessToken=tok123", nil)
	req.Header.Set("X-Password-Hash", "super-hash")
	req.Header.Set("X-Credential", "cred-val")
	req.Header.Set("Cookie", "sid=secretcookie")
	ctx := defgo.WithCallInfo(req.Context(), defgo.CallInfo{
		Kind:   "http",
		Method: "GET",
		Meta:   map[string]any{"apiToken": "meta-secret", "passwordHash": "phCamel", "url": "/rel?clientSecret=sec"},
	})
	_, _ = rt.RoundTrip(req.WithContext(ctx))
	out := buf.String()
	for _, secret := range []string{"tok123", "pw123", "k999", "ph1", "phCamel", "super-hash", "cred-val", "secretcookie", "meta-secret", "=sec"} {
		if strings.Contains(out, secret) {
			t.Fatalf("leaked secret %q in slog output:\n%s", secret, out)
		}
	}
}
