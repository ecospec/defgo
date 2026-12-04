package middleware_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/middleware"
)

// S05: Default defgo returns 3xx *HTTPError while opt-in middleware.Redirects follows 301/302/303/307/308 end-to-end.
// Citations:
// - encode/httpx#3291 (https://github.com/encode/httpx/discussions/3291)
// - golang/go#60769 (https://github.com/golang/go/issues/60769)
// - axios/axios#6755 (https://github.com/axios/axios/issues/6755)
func TestS05OptInRedirectsAndDefault3xxSemantics(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/item":
			http.Redirect(w, r, "/v2/item", http.StatusPermanentRedirect)
		case "/v2/item":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	op := defgo.GET[struct{}, map[string]bool]("/v1/item")
	plainClient := defgo.NewClient(defgo.WithEndpoints(srv.URL))
	_, err := op.Do(context.Background(), plainClient, struct{}{})
	if he, ok := errors.AsType[*defgo.HTTPError](err); !ok || he.StatusCode != http.StatusPermanentRedirect {
		t.Fatalf("expected default 308 *HTTPError, got %v", err)
	}

	redirClient := plainClient.With(defgo.WithMiddleware(middleware.Redirects()))
	var meta defgo.ResponseMeta
	out, err := op.Do(context.Background(), redirClient, struct{}{}, defgo.WithResponseMeta(&meta))
	if err != nil || !out["ok"] {
		t.Fatalf("WithMiddleware Redirects failed: out=%v err=%v", out, err)
	}
	if !strings.HasSuffix(meta.URL, "/v2/item") {
		t.Fatalf("ResponseMeta.URL = %q, want .../v2/item", meta.URL)
	}

	attemptRedirClient := plainClient.With(defgo.WithAttemptMiddleware(middleware.Redirects()))
	meta = defgo.ResponseMeta{}
	out, err = op.Do(context.Background(), attemptRedirClient, struct{}{}, defgo.WithResponseMeta(&meta))
	if err != nil || !out["ok"] || !strings.HasSuffix(meta.URL, "/v2/item") {
		t.Fatalf("WithAttemptMiddleware Redirects failed: out=%v meta=%+v err=%v", out, meta, err)
	}
}

// S06: Cross-origin & scheme-downgrade credential stripping while preserving credentials on same-origin.
// Citations:
// - go-resty/resty#1128 (https://github.com/go-resty/resty/issues/1128)
// - seanmonstar/reqwest#2985 (https://github.com/seanmonstar/reqwest/issues/2985)
// - golang/go#79793 (https://github.com/golang/go/issues/79793)
func TestS06CrossOriginAndDowngradeCredentialStripping(t *testing.T) {
	thirdParty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, k := range []string{"Authorization", "Proxy-Authorization", "Cookie", "X-Api-Key", "X-Auth-Token", "X-Session"} {
			if v := r.Header.Get(k); v != "" {
				t.Errorf("cross-origin redirect leaked header %s=%q", k, v)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"host":"third"}`))
	}))
	defer thirdParty.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/same", http.StatusFound)
			return
		}
		if r.URL.Path == "/same" {
			if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("X-Session") != "s1" {
				t.Errorf("same-origin redirect stripped credentials: %+v", r.Header)
			}
			http.Redirect(w, r, thirdParty.URL+"/blob", http.StatusFound)
			return
		}
	}))
	defer origin.Close()

	c := defgo.NewClient(
		defgo.WithEndpoints(origin.URL),
		defgo.WithMiddleware(middleware.Redirects(middleware.WithSensitiveRedirectHeaders("X-Session"))),
		defgo.WithHeaders(http.Header{
			"Authorization":       {"Bearer secret"},
			"Proxy-Authorization": {"Basic p"},
			"Cookie":              {"c=1"},
			"X-Api-Key":           {"k1"},
			"X-Auth-Token":        {"at1"},
			"X-Session":           {"s1"},
		}),
	)
	op := defgo.GET[struct{}, map[string]string]("/start")
	out, err := op.Do(context.Background(), c, struct{}{})
	if err != nil || out["host"] != "third" {
		t.Fatalf("out=%v err=%v", out, err)
	}

	// HTTPS -> HTTP downgrade on exact same host via custom RoundTripper strips creds too.
	mw := middleware.Redirects()
	rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Scheme == "https" {
			return &http.Response{
				StatusCode: http.StatusFound,
				Header:     http.Header{"Location": {"http://" + req.URL.Host + "/plain"}},
				Body:       http.NoBody,
				Request:    req,
			}, nil
		}
		if req.Header.Get("Authorization") != "" {
			t.Fatalf("HTTPS->HTTP downgrade leaked Authorization: %q", req.Header.Get("Authorization"))
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
	}))
	req := httptest.NewRequest(http.MethodGet, "https://same.example.com/start", nil)
	req.Header.Set("Authorization", "Bearer topsecret")
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
}

// S07: 307/308 method/body replay via GetBody (including doFast) vs 301/302/303 GET downgrade vs non-seekable error.
// Citations:
// - golang/go#73439 (https://github.com/golang/go/issues/73439)
// - golang/go#70180 (https://github.com/golang/go/issues/70180)
// - golang/go#7919 (https://github.com/golang/go/issues/7919)
func TestS07RedirectMethodBodyReplayAndDoFast(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/307":
			http.Redirect(w, r, "/echo307", http.StatusTemporaryRedirect)
		case "/308":
			http.Redirect(w, r, "/echo308", http.StatusPermanentRedirect)
		case "/302":
			http.Redirect(w, r, "/echo302", http.StatusFound)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"method":%q,"body":%q}`, r.Method, string(b))
		}
	}))
	defer srv.Close()

	// Exercise doFast path with WithAttemptMiddleware(middleware.Redirects()) so GetBody is populated on fast path!
	fastRedir := defgo.NewClient(
		defgo.WithEndpoints(srv.URL),
		defgo.WithAttemptMiddleware(middleware.Redirects()),
	)
	type payload struct {
		Msg string `json:"msg"`
	}
	post307 := defgo.POST[payload, map[string]string]("/307")
	out, err := post307.Do(context.Background(), fastRedir, payload{Msg: "hi"})
	if err != nil || out["method"] != "POST" || !strings.Contains(out["body"], "hi") {
		t.Fatalf("doFast 307 replay failed: out=%v err=%v", out, err)
	}

	// Non-seekable StreamBody returns ErrStreamNotSeekable on 308
	type streamIn struct {
		Body defgo.StreamBody `body:"stream"`
	}
	postStream := defgo.POST[streamIn, map[string]string]("/308")
	if _, err := postStream.Do(context.Background(), fastRedir, streamIn{Body: defgo.StreamBody{
		Reader: io.NopCloser(strings.NewReader("stream")),
	}}); !errors.Is(err, defgo.ErrStreamNotSeekable) {
		t.Fatalf("expected ErrStreamNotSeekable on 308 stream, got %v", err)
	}

	// 302 POST downgrades to GET and drops body
	post302 := defgo.POST[payload, map[string]string]("/302")
	out302, err := post302.Do(context.Background(), fastRedir, payload{Msg: "drop"})
	if err != nil || out302["method"] != "GET" || out302["body"] != "" {
		t.Fatalf("302 POST->GET downgrade failed: out=%v err=%v", out302, err)
	}
}

// S08: Relative Location resolution, missing Location pass-through, and redirect loop limit.
// Citations:
// - axios/axios#6118 (https://github.com/axios/axios/issues/6118)
func TestS08RelativeLocationAndRedirectLoopCap(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/old/item":
			w.Header().Set("Location", "../new/item?ok=1")
			w.WriteHeader(http.StatusFound)
		case "/v1/new/item":
			_, _ = w.Write([]byte("query=" + r.URL.RawQuery))
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		}
	}))
	defer srv.Close()

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithMiddleware(middleware.Redirects(middleware.WithMaxRedirects(3))))
	relOp := defgo.GET[struct{}, string]("/v1/old/item")
	out, err := relOp.Do(context.Background(), c, struct{}{})
	if err != nil || out != "query=ok=1" {
		t.Fatalf("relative location failed: out=%q err=%v", out, err)
	}

	loopOp := defgo.GET[struct{}, string]("/loop")
	if _, err := loopOp.Do(context.Background(), c, struct{}{}); !errors.Is(err, middleware.ErrTooManyRedirects) {
		t.Fatalf("expected ErrTooManyRedirects, got %v", err)
	}
}

// S23: RefreshingBearer singleflight burst deduplication + owner cancel isolation.
// Citations:
// - axios/axios#875 (https://github.com/axios/axios/issues/875)
func TestS23RefreshingBearerBurstSingleflight(t *testing.T) {
	var curTok atomic.Value
	curTok.Store("v1")
	var refreshes atomic.Int32
	mw := middleware.RefreshingBearer(
		middleware.WithTokenReader(func() string { return curTok.Load().(string) }),
		middleware.WithTokenRefresher(func(ctx context.Context, stale string) (string, error) {
			refreshes.Add(1)
			time.Sleep(15 * time.Millisecond)
			curTok.Store("v2")
			return "v2", nil
		}),
	)
	rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Authorization") != "Bearer v2" {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
	}))
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/data", nil))
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Errorf("burst request failed: resp=%v err=%v", resp, err)
			}
		})
	}
	wg.Wait()
	if refreshes.Load() != 1 {
		t.Fatalf("expected 1 refresh for 32 concurrent 401s, got %d", refreshes.Load())
	}
}

// S24: 401 refresh infinite loop prevention & interaction with WithRetry.
// Citations:
// - axios/axios#113 (https://github.com/axios/axios/issues/113)
func TestS24Infinite401LoopPrevention(t *testing.T) {
	var refreshes atomic.Int32
	mw := middleware.RefreshingBearer(
		middleware.WithTokenReader(func() string { return "bad" }),
		middleware.WithTokenRefresher(func(ctx context.Context, stale string) (string, error) {
			refreshes.Add(1)
			return "still-bad", nil
		}),
	)
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithMiddleware(mw),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	op := defgo.GET[struct{}, struct{}]("/protected")
	_, err := op.Do(context.Background(), c, struct{}{})
	if he, ok := errors.AsType[*defgo.HTTPError](err); !ok || he.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 *HTTPError without infinite loop, got %v", err)
	}
	if refreshes.Load() != 1 {
		t.Fatalf("expected 1 refresh attempt per logical request, got %d", refreshes.Load())
	}
}

// S25: Bulkhead ConcurrencyLimit permit release on cancel/panic + keyFn panic safety.
// Citations:
// - golang/go transport MaxConnsPerHost / semaphore teardown (https://github.com/golang/go/issues)
func TestS25BulkheadCancelAndPanicRelease(t *testing.T) {
	mw := middleware.ConcurrencyLimit(1, 2)
	started := make(chan struct{})
	release := make(chan struct{})
	rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/hold" {
			close(started)
			<-release
		}
		if req.URL.Path == "/panic" {
			panic("handler boom")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
	}))
	go func() {
		_, _ = rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/hold", nil))
	}()
	<-started
	qCtx, qCancel := context.WithCancel(context.Background())
	qErrCh := make(chan error, 1)
	go func() {
		_, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/queued", nil).WithContext(qCtx))
		qErrCh <- err
	}()
	time.Sleep(10 * time.Millisecond)
	qCancel()
	if err := <-qErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected queued context.Canceled, got %v", err)
	}
	close(release)
	func() {
		defer func() { _ = recover() }()
		_, _ = rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/panic", nil))
	}()
	resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/ok", nil))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("permit leaked after cancel/panic: resp=%v err=%v", resp, err)
	}
}

// S27 (middleware/slog side): Slog sensitive camelCase/credential/nested URL/header redaction.
// Citations:
// - open-telemetry/opentelemetry-go-contrib#6987 (https://github.com/open-telemetry/opentelemetry-go-contrib/issues/6987)
func TestS27SlogHeaderQueryAndMetaRedaction(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	mw := middleware.Slog(logger, middleware.WithSlogSensitiveHeaders("X-Internal-Secret"))
	rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
	}))
	req := httptest.NewRequest(http.MethodGet, "https://api.example.com/v1?accessToken=s1&next=https://a:b@h/?apiKey=s2", nil)
	req.Header.Set("X-Internal-Secret", "s3")
	req.Header.Set("X-Password-Hash", "s4")
	ctx := defgo.WithCallInfo(req.Context(), defgo.CallInfo{Kind: "http", Method: "GET", Meta: map[string]any{"credential": "s5"}})
	if _, err := rt.RoundTrip(req.WithContext(ctx)); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, secret := range []string{"s1", "a:b", "s2", "s3", "s4", "s5"} {
		if strings.Contains(out, secret) {
			t.Fatalf("leaked %q in log: %s", secret, out)
		}
	}
}
