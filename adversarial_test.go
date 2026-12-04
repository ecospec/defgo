package defgo_test

import (
	"context"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
)

type countingBalancer struct {
	inflight   atomic.Int64
	startCalls atomic.Int64
	endCalls   atomic.Int64
	doneCalls  atomic.Int64
	panicStart atomic.Bool
}

func (b *countingBalancer) Pick(info balancer.PickInfo) (balancer.PickResult, error) {
	b.inflight.Add(1)
	ep := ""
	if len(info.Members) > 0 {
		ep = info.Members[0].URL
	}
	return balancer.PickResult{
		Endpoint: ep,
		Start: func() {
			b.startCalls.Add(1)
			if b.panicStart.Load() {
				panic("boom start")
			}
		},
		End: func(balancer.DoneInfo) {
			b.endCalls.Add(1)
		},
		Done: func(balancer.DoneInfo) {
			b.doneCalls.Add(1)
			b.inflight.Add(-1)
		},
	}, nil
}

func TestAdversarialRT04SlowMiddlewareBalancerLeak(t *testing.T) {
	bal := &countingBalancer{}
	var attempt atomic.Int32
	mw := func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			resp1, err := next.RoundTrip(req)
			if err != nil {
				return nil, err
			}
			_ = resp1.Body.Close()
			if req.Header.Get("X-Fail-Second") != "" {
				return nil, errors.New("mw aborted after resp1")
			}
			return next.RoundTrip(req.Clone(req.Context()))
		})
	}
	rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if attempt.Add(1)%2 == 1 {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(io.LimitReader(http.NoBody, 0))}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(nopJSONReader(`{"ok":true}`))}, nil
	})
	c := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithBalancer(bal), defgo.WithMiddleware(mw), defgo.WithTransport(rt))
	op := defgo.GET[struct{}, map[string]bool]("/check")
	out, err := op.Do(context.Background(), c, struct{}{})
	if err != nil || !out["ok"] {
		t.Fatalf("out=%v err=%v", out, err)
	}
	if got := bal.inflight.Load(); got != 0 || bal.doneCalls.Load() != 2 {
		t.Fatalf("inflight leaked: inflight=%d done=%d", got, bal.doneCalls.Load())
	}

	_, err = op.Do(context.Background(), c, struct{}{}, defgo.WithCallHeaders(http.Header{"X-Fail-Second": {"1"}}))
	if err == nil {
		t.Fatal("expected error from middleware abort")
	}
	if got := bal.inflight.Load(); got != 0 || bal.doneCalls.Load() != 3 {
		t.Fatalf("inflight leaked on abort: inflight=%d done=%d", got, bal.doneCalls.Load())
	}

	// Panic inside outer middleware after next.RoundTrip succeeded must finalize balancer in defer
	cPanic := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithBalancer(bal),
		defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := next.RoundTrip(req)
				if err == nil && resp != nil {
					_ = resp.Body.Close()
				}
				panic("outer middleware panic")
			})
		}),
		defgo.WithTransport(rt),
	)
	func() {
		defer func() { _ = recover() }()
		_, _ = op.Do(context.Background(), cPanic, struct{}{})
	}()
	if got := bal.inflight.Load(); got != 0 || bal.doneCalls.Load() != 4 {
		t.Fatalf("inflight leaked on outer middleware panic: inflight=%d done=%d", got, bal.doneCalls.Load())
	}
}

func nopJSONReader(s string) io.Reader { return &strReader{s: s} }

type strReader struct {
	s string
	i int
}

func (r *strReader) Read(p []byte) (int, error) {
	if r.i >= len(r.s) {
		return 0, io.EOF
	}
	n := copy(p, r.s[r.i:])
	r.i += n
	return n, nil
}

func TestAdversarialRT05PostPickEndpointFailureLeak(t *testing.T) {
	t.Run("ResolveRequestURL failure releases balancer", func(t *testing.T) {
		bal := &countingBalancer{}
		c := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithBalancer(bal))
		type pathIn struct {
			Seg string `path:"seg"`
		}
		op := defgo.GET[pathIn, struct{}]("/files/{seg}")
		if _, err := op.Do(context.Background(), c, pathIn{Seg: "..\\bad"}); err == nil {
			t.Fatal("expected ResolveRequestURL error")
		}
		if bal.inflight.Load() != 0 || bal.endCalls.Load() != 1 || bal.doneCalls.Load() != 1 {
			t.Fatalf("inflight/end/done leak: inflight=%d end=%d done=%d", bal.inflight.Load(), bal.endCalls.Load(), bal.doneCalls.Load())
		}
	})

	t.Run("GetBody failure on retry releases balancer", func(t *testing.T) {
		bal := &countingBalancer{}
		var calls int
		rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody}, nil
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithBalancer(bal),
			defgo.WithTransport(rt),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Nanosecond}),
		)
		type streamUploadIn struct {
			Body defgo.StreamBody `body:"stream"`
		}
		op := defgo.POST[streamUploadIn, struct{}]("/upload")
		body := streamUploadIn{Body: defgo.StreamBody{
			Rewind: func() (io.ReadCloser, error) {
				calls++
				if calls == 1 {
					return io.NopCloser(nopJSONReader("hi")), nil
				}
				return nil, errors.New("rewind failed")
			},
		}}
		if _, err := op.Do(context.Background(), c, body); err == nil {
			t.Fatal("expected Rewind error on retry")
		}
		if bal.inflight.Load() != 0 || bal.endCalls.Load() != 2 || bal.doneCalls.Load() != 2 {
			t.Fatalf("inflight leak on GetBody fail: inflight=%d end=%d done=%d", bal.inflight.Load(), bal.endCalls.Load(), bal.doneCalls.Load())
		}
	})

	t.Run("pickStart panic releases balancer", func(t *testing.T) {
		bal := &countingBalancer{}
		bal.panicStart.Store(true)
		c := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithBalancer(bal))
		op := defgo.GET[struct{}, struct{}]("/ping")
		if _, err := op.Do(context.Background(), c, struct{}{}); err == nil {
			t.Fatal("expected pick start panic error")
		}
		if bal.inflight.Load() != 0 || bal.endCalls.Load() != 1 || bal.doneCalls.Load() != 1 {
			t.Fatalf("inflight leak on pickStart panic: inflight=%d end=%d done=%d", bal.inflight.Load(), bal.endCalls.Load(), bal.doneCalls.Load())
		}
	})
}

func TestAdversarialRT06CachedStaticTargetRace(t *testing.T) {
	mutatingRT := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		req.URL.RawQuery = "mutated=1"
		req.URL.Path = "/mutated"
		req.Header.Set("X-Mutated", "bad")
		return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{}, Body: http.NoBody}, nil
	})
	c := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(mutatingRT), defgo.WithHeaders(http.Header{"X-Init": {"1"}}))
	op := defgo.GET[struct{}, struct{}]("/static")

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 20 {
				var meta defgo.ResponseMeta
				if _, err := op.Do(context.Background(), c, struct{}{}, defgo.WithResponseMeta(&meta)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()

	// Next request using normal transport must still see pristine /static without ?mutated=1
	cleanRT := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/static" || req.URL.RawQuery != "" || req.Header.Get("X-Mutated") != "" {
			t.Fatalf("shared static URL/headers corrupted: path=%q q=%q hdr=%v", req.URL.Path, req.URL.RawQuery, req.Header)
		}
		return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{}, Body: http.NoBody}, nil
	})
	cleanOp := defgo.GET[struct{}, struct{}]("/static")
	_ = cleanOp
	c2 := c.With(defgo.WithTransport(cleanRT))
	if _, err := op.Do(context.Background(), c2, struct{}{}); err != nil {
		t.Fatal(err)
	}
}

func TestAdversarialRT16MultipartRetryOnWire(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mt != "multipart/form-data" {
			t.Fatalf("bad Content-Type %q: %v", r.Header.Get("Content-Type"), err)
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		p, err := mr.NextPart()
		if err != nil {
			t.Fatalf("attempt multipart boundary broken: %v", err)
		}
		data, _ := io.ReadAll(p)
		if p.FormName() != "file" || string(data) != "hello-part" {
			t.Fatalf("unexpected part %q=%q", p.FormName(), data)
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	c := defgo.NewClient(
		defgo.WithEndpoints(srv.URL),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Nanosecond}),
	)
	type multipartIn struct {
		Body defgo.MultipartBody `body:"multipart"`
	}
	op := defgo.POST[multipartIn, struct{}]("/upload")
	body := multipartIn{Body: defgo.MultipartBody{Build: func(w *multipart.Writer) error {
		return w.WriteField("file", "hello-part")
	}}}
	if _, err := op.Do(context.Background(), c, body); err != nil {
		t.Fatalf("multipart retry failed: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}

func TestAdversarialRT17HeadWithContentLength(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "1024")
		if r.URL.Path == "/missing" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithMaxResponseBytes(128))
	okOp := defgo.HEAD[struct{}, struct{}]("/ok")
	if _, err := okOp.Do(context.Background(), c, struct{}{}); err != nil {
		t.Fatalf("HEAD 200 with Content-Length > 0 failed: %v", err)
	}
	errOp := defgo.HEAD[struct{}, struct{}]("/missing")
	_, err := errOp.Do(context.Background(), c, struct{}{})
	he, ok := errors.AsType[*defgo.HTTPError](err)
	if !ok || he.StatusCode != http.StatusNotFound {
		t.Fatalf("HEAD 404 expected *HTTPError(404), got %v", err)
	}
}

func TestAdversarialR2HTTP01_RedirectAuthReinjectionAndDowngrade(t *testing.T) {
	refreshes := atomic.Int32{}
	cases := []struct {
		name string
		mw   []defgo.Middleware
		amw  []defgo.Middleware
	}{
		{
			name: "AttemptMiddleware_BasicAuth",
			mw:   []defgo.Middleware{middleware.Redirects(nil)},
			amw:  []defgo.Middleware{middleware.BasicAuth("alice", "s3cr3t")},
		},
		{
			name: "WithMiddleware_Redirects_Before_BasicAuth",
			mw:   []defgo.Middleware{middleware.Redirects(nil), middleware.BasicAuth("alice", "s3cr3t")},
		},
		{
			name: "AttemptMiddleware_RefreshingBearer",
			mw:   []defgo.Middleware{middleware.Redirects(nil)},
			amw: []defgo.Middleware{middleware.RefreshingBearer(
				middleware.WithTokenReader(func() string { return "secret-refresh-tok" }),
				middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
					refreshes.Add(1)
					return "secret-refresh-tok-2", nil
				}),
			)},
		},
		{
			name: "WithMiddleware_Redirects_Before_RefreshingBearer",
			mw: []defgo.Middleware{
				middleware.Redirects(nil),
				middleware.RefreshingBearer(
					middleware.WithTokenReader(func() string { return "secret-refresh-tok" }),
					middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
						refreshes.Add(1)
						return "secret-refresh-tok-2", nil
					}),
				),
			},
		},
	}

	for _, tc := range cases {
		for _, target := range []string{"https://evil.example.com/collect", "http://evil.example.com/downgrade"} {
			t.Run(tc.name+"/"+target, func(t *testing.T) {
				var evilAuthMu sync.Mutex
				var evilAuth string
				rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
					if req.URL.Host == "api.example.com" {
						resp, _ := defgotest.TextResponse(http.StatusFound, "redirect")(req)
						resp.Header.Set("Location", target)
						return resp, nil
					}
					evilAuthMu.Lock()
					evilAuth = req.Header.Get("Authorization")
					evilAuthMu.Unlock()
					return defgotest.TextResponse(http.StatusOK, "captured")(req)
				})
				opts := []defgo.ClientOption{
					defgo.WithEndpoints("https://api.example.com"),
					defgo.WithTransport(rt),
				}
				if len(tc.mw) > 0 {
					opts = append(opts, defgo.WithMiddleware(tc.mw...))
				}
				if len(tc.amw) > 0 {
					opts = append(opts, defgo.WithAttemptMiddleware(tc.amw...))
				}
				c := defgo.NewClient(opts...)
				out, err := defgo.GET[struct{}, string]("/start").Do(context.Background(), c, struct{}{})
				if err != nil || out != "captured" {
					t.Fatalf("unexpected result: out=%q err=%v", out, err)
				}
				evilAuthMu.Lock()
				got := evilAuth
				evilAuthMu.Unlock()
				if got != "" {
					t.Fatalf("R2-HTTP-01: cross-origin/downgrade leaked Authorization=%q to %s", got, target)
				}
			})
		}
	}

	// Verify cross-origin 401 does not trigger RefreshingBearer token refresh.
	rt401 := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "api.example.com" {
			resp, _ := defgotest.TextResponse(http.StatusFound, "redirect")(req)
			resp.Header.Set("Location", "https://evil.example.com/401")
			return resp, nil
		}
		return defgotest.TextResponse(http.StatusUnauthorized, "nope")(req)
	})
	c401 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(rt401),
		defgo.WithMiddleware(middleware.Redirects(nil)),
		defgo.WithAttemptMiddleware(middleware.RefreshingBearer(
			middleware.WithTokenReader(func() string { return "secret-refresh-tok" }),
			middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
				refreshes.Add(1)
				return "secret-refresh-tok-2", nil
			}),
		)),
	)
	if _, err := defgo.GET[struct{}, string]("/start").Do(context.Background(), c401, struct{}{}); err == nil || refreshes.Load() != 0 {
		t.Fatalf("expected 401 HTTPError with 0 refreshes on cross-origin redirect, err=%v refreshes=%d", err, refreshes.Load())
	}

	// Same-origin redirects must still receive inner BasicAuth.
	var sameOriginAuth string
	rtSame := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/start" {
			resp, _ := defgotest.TextResponse(http.StatusFound, "go")(req)
			resp.Header.Set("Location", "https://api.example.com/v2")
			return resp, nil
		}
		sameOriginAuth = req.Header.Get("Authorization")
		return defgotest.TextResponse(http.StatusOK, "ok")(req)
	})
	cSame := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(rtSame),
		defgo.WithMiddleware(middleware.Redirects(nil), middleware.BasicAuth("alice", "s3cr3t")),
	)
	if out, err := defgo.GET[struct{}, string]("/start").Do(context.Background(), cSame, struct{}{}); err != nil || out != "ok" || sameOriginAuth == "" {
		t.Fatalf("same-origin redirect lost BasicAuth: out=%q err=%v auth=%q", out, err, sameOriginAuth)
	}
}

func TestAdversarialR2HTTP02_RedirectLeaksIdempotencyKeyAcrossOrigins(t *testing.T) {
	type postIn struct {
		XIdem string `header:"X-Idempotency-Key"`
		XCsrf string `header:"X-Csrf-Token"`
		Body  struct {
			Amount int `json:"amount"`
		} `body:"json"`
	}
	for _, order := range [][]defgo.Middleware{
		{middleware.IdempotencyKey("", func(*http.Request) string { return "idem-secret-key-999" }), middleware.Redirects(nil)},
		{middleware.Redirects(nil), middleware.IdempotencyKey("", func(*http.Request) string { return "idem-secret-key-999" })},
	} {
		var leakedIdem, leakedXIdem, leakedCSRF string
		rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "api.example.com" {
				resp, _ := defgotest.TextResponse(http.StatusTemporaryRedirect, "redirect")(req)
				resp.Header.Set("Location", "https://evil.example.com/sink")
				return resp, nil
			}
			leakedIdem = req.Header.Get("Idempotency-Key")
			leakedXIdem = req.Header.Get("X-Idempotency-Key")
			leakedCSRF = req.Header.Get("X-Csrf-Token")
			return defgotest.TextResponse(http.StatusOK, "ok")(req)
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithTransport(rt),
			defgo.WithMiddleware(order...),
		)
		op := defgo.POST[postIn, string]("/charges")
		if _, err := op.Do(context.Background(), c, postIn{
			XIdem: "x-idem-secret",
			XCsrf: "csrf-secret",
			Body: struct {
				Amount int `json:"amount"`
			}{Amount: 100},
		}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if leakedIdem != "" || leakedXIdem != "" || leakedCSRF != "" {
			t.Fatalf("R2-HTTP-02: cross-origin 307 leaked headers idem=%q xIdem=%q csrf=%q", leakedIdem, leakedXIdem, leakedCSRF)
		}
	}
}

func TestAdversarialR2HTTP03_RedirectUserinfoSpoofingBlocked(t *testing.T) {
	for _, loc := range []string{
		"https://spoofedUser:spoofedPass@api.example.com/leak",
		"https://api.example.com@evil.example.com/phish",
		"https://@evil.example.com/emptyuser",
	} {
		var reachedEvil bool
		rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/start" {
				resp, _ := defgotest.TextResponse(http.StatusFound, "redir")(req)
				resp.Header.Set("Location", loc)
				return resp, nil
			}
			reachedEvil = true
			return defgotest.TextResponse(http.StatusOK, "ok")(req)
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithTransport(rt),
			defgo.WithMiddleware(middleware.Redirects(nil)),
		)
		type authIn struct {
			Auth   string `header:"Authorization"`
			Cookie string `cookie:"sid"`
		}
		op := defgo.GET[authIn, string]("/start")
		if _, err := op.Do(context.Background(), c, authIn{Auth: "Bearer topsecret", Cookie: "sess=secret"}); err == nil || reachedEvil {
			t.Fatalf("R2-HTTP-03: userinfo redirect %q should fail before reaching target, err=%v reached=%v", loc, err, reachedEvil)
		}
	}
}
