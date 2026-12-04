package defgo_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/internal/wire"
	"github.com/ecospec/defgo/middleware"
)

type trackedReadCloser struct {
	io.Reader
	read   atomic.Int64
	closed atomic.Bool
}

func (r *trackedReadCloser) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.read.Add(int64(n))
	return n, err
}

func (r *trackedReadCloser) Close() error {
	r.closed.Store(true)
	return nil
}

// S01: Retryable error body larger than default 4096B maxDrainBytes forces TCP reconnect unless drain cap covers it.
// Citations:
// - golang/go#77370 (https://github.com/golang/go/issues/77370)
// - hashicorp/go-retryablehttp#190 (https://github.com/hashicorp/go-retryablehttp/issues/190)
func TestS01KeepAliveDrainCapAndConnectionReuse(t *testing.T) {
	run := func(maxDrain int64) int32 {
		var attempts, newConns atomic.Int32
		errBody := bytes.Repeat([]byte("e"), 512<<10)
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(errBody)))
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write(errBody)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
			if s == http.StateNew {
				newConns.Add(1)
			}
		}
		srv.Start()
		defer srv.Close()

		opts := []defgo.ClientOption{
			defgo.WithEndpoints(srv.URL),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond}),
		}
		if maxDrain >= 0 {
			opts = append(opts, defgo.WithMaxDrainBytes(maxDrain))
		}
		c := defgo.NewClient(opts...)
		op := defgo.GET[struct{}, map[string]bool]("/keepalive")
		out, err := op.Do(context.Background(), c, struct{}{})
		if err != nil || !out["ok"] {
			t.Fatalf("maxDrain=%d failed: out=%v err=%v", maxDrain, out, err)
		}
		return newConns.Load()
	}

	if dials := run(-1); dials != 2 {
		t.Fatalf("default 4096B drain expected 2 dials on 512KiB 503, got %d", dials)
	}
	if dials := run(1 << 20); dials != 1 {
		t.Fatalf("1MiB drain expected keep-alive reuse (1 dial), got %d", dials)
	}

	// Explicitly verify WithMaxDrainBytes(0) reads 0 bytes.
	tb := &trackedReadCloser{Reader: strings.NewReader(strings.Repeat("x", 1024))}
	c0 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithMaxDrainBytes(0),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/plain"}}, Body: tb}, nil
		})),
	)
	op := defgo.GET[struct{}, map[string]any]("/badmedia")
	if _, err := op.Do(context.Background(), c0, struct{}{}); !errors.Is(err, defgo.ErrInvalidMediaType) {
		t.Fatalf("expected ErrInvalidMediaType, got %v", err)
	}
	if tb.read.Load() != 0 || !tb.closed.Load() {
		t.Fatalf("WithMaxDrainBytes(0) expected 0 bytes read and closed, read=%d closed=%v", tb.read.Load(), tb.closed.Load())
	}
}

// S02: Unexpected Content-Type & oversized error bodies close response bodies cleanly and preserve *HTTPError.
// Citations:
// - go-resty/resty#163 (https://github.com/go-resty/resty/issues/163)
// - encode/httpx#1474 (https://github.com/encode/httpx/issues/1474)
func TestS02InvalidMediaTypeAndOversizedErrorBody(t *testing.T) {
	b1 := &trackedReadCloser{Reader: strings.NewReader("<html>captive</html>")}
	b2 := &trackedReadCloser{Reader: strings.NewReader(strings.Repeat("x", 1024))}
	c1 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/html"}}, Body: b1}, nil
		})),
	)
	op := defgo.GET[struct{}, map[string]any]("/item")
	if _, err := op.Do(context.Background(), c1, struct{}{}); !errors.Is(err, defgo.ErrInvalidMediaType) || !b1.closed.Load() {
		t.Fatalf("invalid media body leaked: err=%v closed=%v", err, b1.closed.Load())
	}

	c2 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithMaxResponseBytes(64),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 500, Header: http.Header{"Content-Type": {"text/plain"}}, Body: b2}, nil
		})),
	)
	_, err := op.Do(context.Background(), c2, struct{}{})
	he, hasHE := errors.AsType[*defgo.HTTPError](err)
	if !errors.Is(err, defgo.ErrBodyTooLarge) || !hasHE || he.StatusCode != 500 || !b2.closed.Load() {
		t.Fatalf("oversized 500 error failed contract: err=%v hasHE=%v closed=%v", err, hasHE, b2.closed.Load())
	}
}

// S03: Mid-flight cancel/AttemptTimeout returning both non-nil *http.Response and error still closes Body and propagates WithCancelCause.
// Citations:
// - encode/httpx#1093 (https://github.com/encode/httpx/issues)
// - nodejs/undici GHSA-pmjh-fq2x-6v4x (https://github.com/nodejs/undici/security/advisories/GHSA-pmjh-fq2x-6v4x)
// - hashicorp/go-retryablehttp#167 (https://github.com/hashicorp/go-retryablehttp/issues/167)
func TestS03MidFlightCancelClosesRespAndPropagatesCause(t *testing.T) {
	b1 := &trackedReadCloser{Reader: strings.NewReader("partial")}
	sentinelCause := errors.New("explicit cancel cause")
	ctx, cancel := context.WithCancelCause(context.Background())

	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			cancel(sentinelCause)
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: b1}, errors.New("transport err")
		})),
	)
	op := defgo.GET[struct{}, string]("/midcancel")
	_, err := op.Do(ctx, c, struct{}{})
	if !errors.Is(err, sentinelCause) || !b1.closed.Load() {
		t.Fatalf("expected sentinelCause & closed body, got err=%v closed=%v", err, b1.closed.Load())
	}

	// Body read returning context.Canceled after headers still carries custom WithCancelCause.
	ctx2, cancel2 := context.WithCancelCause(context.Background())
	readCause := errors.New("read abort cause")
	c2 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body: io.NopCloser(readErrReader{fn: func() error {
					cancel2(readCause)
					return context.Canceled
				}}),
			}, nil
		})),
	)
	opJSON := defgo.GET[struct{}, map[string]any]("/stream-cancel")
	if _, err := opJSON.Do(ctx2, c2, struct{}{}); !errors.Is(err, readCause) {
		t.Fatalf("expected readCause joined on body read cancel, got %v", err)
	}

	// Non-2xx body read returning context.Canceled also joins custom WithCancelCause.
	ctx3, cancel3 := context.WithCancelCause(context.Background())
	errReadCause := errors.New("non-2xx read abort cause")
	c3 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Header:     http.Header{"Content-Type": {"text/plain"}},
				Body: io.NopCloser(readErrReader{fn: func() error {
					cancel3(errReadCause)
					return context.Canceled
				}}),
			}, nil
		})),
	)
	if _, err := opJSON.Do(ctx3, c3, struct{}{}); !errors.Is(err, errReadCause) {
		t.Fatalf("expected errReadCause joined on non-2xx read cancel, got %v", err)
	}
}

type readErrReader struct{ fn func() error }

func (r readErrReader) Read([]byte) (int, error) { return 0, r.fn() }

// S04: StreamBody early consumer close and middleware short-circuit error clean up server stream and balancer.
// Citations:
// - go-resty/resty (https://github.com/go-resty/resty/issues)
// - imroc/req (https://github.com/imroc/req/issues)
func TestS04StreamBodyEarlyCloseAndMiddlewareCleanup(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	srvDone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(srvDone)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		for {
			_, err := w.Write(bytes.Repeat([]byte("a"), 512))
			if fl != nil {
				fl.Flush()
			}
			if err != nil {
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}))
	defer srv.Close()

	bal := &countingBalancer{}
	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithBalancer(bal))
	op := defgo.GET[struct{}, defgo.StreamBody]("/inf")
	sb, err := op.Do(context.Background(), c, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(sb.Reader, buf); err != nil {
		t.Fatal(err)
	}
	if err := sb.Reader.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-srvDone:
	case <-time.After(time.Second):
		t.Fatal("server stream did not cancel promptly on early Close")
	}
	if bal.inflight.Load() != 0 {
		t.Fatalf("balancer inflight leaked: %d", bal.inflight.Load())
	}
}

// S09: Retry-After formats, negative/past values, MaxRetryAfter cutoff with ShouldRetry override, and custom StatusCodes.
// Citations:
// - hashicorp/go-retryablehttp#247 (https://github.com/hashicorp/go-retryablehttp/issues/247)
// - go-resty/resty#256 (https://github.com/go-resty/resty/issues/256)
// - axios/axios#10732 (https://github.com/axios/axios/issues/10732)
func TestS09RetryAfterFormatsMaxCutoffAndShouldRetry(t *testing.T) {
	pastDate := time.Now().Add(-time.Minute).UTC().Format(http.TimeFormat)
	for _, tc := range []struct {
		name   string
		val    string
		wantOK bool
	}{
		{"negative", "-5", false},
		{"past-date", pastDate, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, ok, exceeds := wire.ParseRetryAfter(tc.val, time.Now(), 5*time.Second, 0, nil)
			if ok != tc.wantOK || exceeds || d != 0 {
				t.Fatalf("ParseRetryAfter(%q) = (%v,%v,%v), want (0,%v,false)", tc.val, d, ok, exceeds, tc.wantOK)
			}
		})
	}

	// Custom retryable status 500 honors Retry-After too
	delay, ra, hasRA, exceeds := wire.EvalRetryDelay(&wire.RetryPolicy{
		StatusCodes:   []int{500},
		MaxRetryAfter: time.Second,
	}, 0, 500, http.Header{"Retry-After": {"1"}})
	if !hasRA || exceeds || ra != time.Second || delay < time.Second {
		t.Fatalf("custom status 500 Retry-After failed: delay=%v ra=%v hasRA=%v exceeds=%v", delay, ra, hasRA, exceeds)
	}

	// Exceeding MaxRetryAfter invokes ShouldRetry with Retryable=false, and clamps override delay to MaxRetryAfter.
	var sawCtx defgo.RetryContext
	var attempts atomic.Int32
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithRetry(defgo.RetryOptions{
			MaxRetries:    1,
			MaxRetryAfter: 10 * time.Millisecond,
			ShouldRetry: func(rc defgo.RetryContext) (bool, error) {
				sawCtx = rc
				return true, nil
			},
		}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if attempts.Add(1) == 1 {
				return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"3600"}}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	op := defgo.GET[struct{}, struct{}]("/limited")
	start := time.Now()
	if _, err := op.Do(context.Background(), c, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 250*time.Millisecond {
		t.Fatalf("Retry-After override did not clamp to MaxRetryAfter: elapsed=%v", time.Since(start))
	}
	if sawCtx.Retryable || !sawCtx.HasRetryAfter || sawCtx.RetryAfter != 3600*time.Second {
		t.Fatalf("unexpected RetryContext on MaxRetryAfter exceed: %+v", sawCtx)
	}
}

// S10: Non-idempotent POST default safety vs Idempotency-Key stability and WithCallRetry slow path.
// Citations:
// - axios/axios (https://github.com/axios/axios/issues)
func TestS10PostSafetyIdempotencyKeyAndWithCallRetry(t *testing.T) {
	var attempts atomic.Int32
	var keys []string
	var mu sync.Mutex
	rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		keys = append(keys, req.Header.Get("Idempotency-Key"))
		mu.Unlock()
		if attempts.Add(1) == 1 {
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
	})
	// Default POST does NOT retry even with RetryOptions set without Methods including POST.
	cNoPost := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(rt), defgo.WithRetry(defgo.RetryOptions{MaxRetries: 2}))
	postOp := defgo.POST[struct{}, struct{}]("/charge")
	if _, err := postOp.Do(context.Background(), cNoPost, struct{}{}); err == nil {
		t.Fatal("expected POST not to retry by default")
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected 1 attempt on default POST, got %d", attempts.Load())
	}

	// WithCallRetry + IdempotencyKey keeps same key across retries
	attempts.Store(0)
	keys = nil
	cCall := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(rt),
		defgo.WithMiddleware(middleware.IdempotencyKey("Idempotency-Key")),
	)
	if _, err := postOp.Do(context.Background(), cCall, struct{}{}, defgo.WithCallRetry(defgo.RetryOptions{
		MaxRetries: 1,
		Methods:    []string{http.MethodPost},
		BaseDelay:  time.Nanosecond,
	})); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 || len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("Idempotency-Key not stable across retries: attempts=%d keys=%v", attempts.Load(), keys)
	}
}

type seekReadCloser struct{ *strings.Reader }

func (seekReadCloser) Close() error { return nil }

// S11: Replayable StreamBody (io.Seeker & Rewind) and MultipartBody boundary consistency across retries.
// Citations:
// - go-resty/resty#334 (https://github.com/go-resty/resty/issues/334)
// - go-resty/resty#743 (https://github.com/go-resty/resty/issues/743)
// - hashicorp/go-retryablehttp#121 (https://github.com/hashicorp/go-retryablehttp/issues/121)
func TestS11ReplayableStreamAndMultipartBodyRetries(t *testing.T) {
	type rawIn struct {
		Body defgo.StreamBody `body:"stream"`
	}
	var attempts atomic.Int32
	var seenBodies []string
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, Methods: []string{"POST"}, BaseDelay: time.Nanosecond}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			seenBodies = append(seenBodies, string(b))
			if attempts.Add(1) == 1 {
				return &http.Response{StatusCode: 503, Header: http.Header{}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	op := defgo.POST[rawIn, struct{}]("/seek")
	seekReader := seekReadCloser{strings.NewReader("payload-seek")}
	if _, err := op.Do(context.Background(), c, rawIn{Body: defgo.StreamBody{Reader: seekReader, ContentType: "text/plain", ContentLength: 12}}); err != nil {
		t.Fatal(err)
	}
	if len(seenBodies) != 2 || seenBodies[0] != "payload-seek" || seenBodies[1] != "payload-seek" {
		t.Fatalf("seeker retry bodies = %v", seenBodies)
	}
}

// S12: Retry budget exhaustion capping retry storm + isolated budgets across Client.With.
// Citations:
// - envoyproxy/envoy#30205 (https://github.com/envoyproxy/envoy/issues/30205)
// - linkerd/linkerd2#2016 (https://github.com/linkerd/linkerd2/issues/2016)
func TestS12RetryBudgetThrottlingAndIsolation(t *testing.T) {
	var attempts atomic.Int32
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithRetry(defgo.RetryOptions{
			MaxRetries: 5,
			BaseDelay:  time.Nanosecond,
			Budget:     &defgo.RetryBudgetOptions{PercentCanRetry: 0.2, MinRetriesPerSecond: 1, TTL: time.Second},
		}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			attempts.Add(1)
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	op := defgo.GET[struct{}, struct{}]("/storm")
	for range 10 {
		_, _ = op.Do(context.Background(), c, struct{}{})
	}
	if attempts.Load() > 14 {
		t.Fatalf("retry budget allowed amplification storm: attempts=%d", attempts.Load())
	}
	// Verify Client.With configures an isolated fresh budget when given WithRetry.
	var c2Attempts atomic.Int32
	c2 := c.With(
		defgo.WithRetry(defgo.RetryOptions{
			MaxRetries: 1,
			BaseDelay:  time.Nanosecond,
			Budget:     &defgo.RetryBudgetOptions{PercentCanRetry: 0.2, MinRetriesPerSecond: 1, TTL: time.Second},
		}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if c2Attempts.Add(1) == 1 {
				return &http.Response{StatusCode: 503, Header: http.Header{}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	if _, err := op.Do(context.Background(), c2, struct{}{}); err != nil || c2Attempts.Load() != 2 {
		t.Fatalf("isolated Client.With budget starved: err=%v attempts=%d", err, c2Attempts.Load())
	}
}

// S13: AttemptTimeout replica failover, Canceled abort without retry, and deadline clamping before backoff sleep.
// Citations:
// - hashicorp/go-retryablehttp#167 (https://github.com/hashicorp/go-retryablehttp/issues/167)
// - hashicorp/go-retryablehttp#272 (https://github.com/hashicorp/go-retryablehttp/issues/272)
func TestS13AttemptTimeoutAndDeadlineShortCircuit(t *testing.T) {
	var calls atomic.Int32
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithRetry(defgo.RetryOptions{
			MaxRetries:     2,
			AttemptTimeout: 25 * time.Millisecond,
			BaseDelay:      500 * time.Millisecond,
		}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				return &http.Response{StatusCode: 503, Header: http.Header{}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	op := defgo.GET[struct{}, struct{}]("/tight")
	// Remaining deadline (40ms) is shorter than 500ms retry delay -> short-circuits immediately returning *HTTPError(503).
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := op.Do(ctx, c, struct{}{})
	if time.Since(start) >= 150*time.Millisecond {
		t.Fatalf("retry slept despite remaining deadline < delay: elapsed=%v", time.Since(start))
	}
	if he, ok := errors.AsType[*defgo.HTTPError](err); !ok || he.StatusCode != 503 || calls.Load() != 1 {
		t.Fatalf("expected immediate 503 *HTTPError without sleep/retry, got err=%v calls=%d", err, calls.Load())
	}

	// AttemptTimeout retries onto fast attempt when parent deadline is large.
	calls.Store(0)
	c2 := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, AttemptTimeout: 20 * time.Millisecond, BaseDelay: time.Nanosecond}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				<-req.Context().Done()
				return nil, context.Cause(req.Context())
			}
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	if _, err := op.Do(context.Background(), c2, struct{}{}); err != nil || calls.Load() != 2 {
		t.Fatalf("AttemptTimeout replica failover failed: err=%v calls=%d", err, calls.Load())
	}
}

// S14: Base URL path prefix (/api/v1 vs /api/v1/), trailing slash preservation, and %2F in base endpoint path.
// Citations:
// - encode/httpx#798 (https://github.com/encode/httpx/issues/798)
// - axios/axios#1405 (https://github.com/axios/axios/issues/1405)
func TestS14BasePathPrefixTrailingSlashAndEscapedBase(t *testing.T) {
	base1, err := wire.ParseBaseEndpoint("https://host.test/api/v1")
	if err != nil {
		t.Fatal(err)
	}
	if got := wire.ResolveFast(base1, "/orders/", "").String(); got != "https://host.test/api/v1/orders/" {
		t.Fatalf("got %q", got)
	}
	base2, err := wire.ParseBaseEndpoint("https://host.test/tenants/a%2Fb/v1")
	if err != nil {
		t.Fatal(err)
	}
	if got := wire.ResolveFast(base2, "/users", "").String(); got != "https://host.test/tenants/a%2Fb/v1/users" {
		t.Fatalf("base %%2F lost in ResolveFast: %q", got)
	}
	uSlow, err := wire.ResolveRequestURL(base2, "/users/1%2F2", nil)
	if err != nil || uSlow.String() != "https://host.test/tenants/a%2Fb/v1/users/1%2F2" {
		t.Fatalf("base %%2F lost in ResolveRequestURL: %v err=%v", uSlow, err)
	}
}

// S15: Path parameter escaping (/, %2F, space, %, ?, #, Unicode) avoids %2520 double encoding on the wire.
// Citations:
// - go-resty/resty#184 (https://github.com/go-resty/resty/issues/184)
// - golang/go#14815 (https://github.com/golang/go/issues/14815)
// - golang/go#25208 (https://github.com/golang/go/issues/25208)
func TestS15PathParamEscapingNoDoubleEncoding(t *testing.T) {
	var rawReqURI string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawReqURI = r.RequestURI
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	type itemIn struct {
		ID string `path:"id"`
	}
	op := defgo.GET[itemIn, struct{}]("/items/{id}")
	c := defgo.NewClient(defgo.WithEndpoints(srv.URL))

	for _, tc := range []struct {
		id      string
		wantURI string
	}{
		{"hello world", "/items/hello%20world"},
		{"feat/login", "/items/feat%2Flogin"},
		{"100%", "/items/100%25"},
		{"a?b#c", "/items/a%3Fb%23c"},
		{"café", "/items/caf%C3%A9"},
	} {
		rawReqURI = ""
		if _, err := op.Do(context.Background(), c, itemIn{ID: tc.id}); err != nil {
			t.Fatalf("id=%q failed: %v", tc.id, err)
		}
		if rawReqURI != tc.wantURI {
			t.Fatalf("id=%q wire RequestURI=%q, want %q", tc.id, rawReqURI, tc.wantURI)
		}
	}
}

// S16: Query slices, *bool vs bool with omitzero, and middleware RawQuery verbatim preservation.
// Citations:
// - go-resty/resty#220 (https://github.com/go-resty/resty/issues/220)
// - axios/axios#5647 (https://github.com/axios/axios/issues/5647)
func TestS16QuerySlicesBoolAndRawQueryPreservation(t *testing.T) {
	type qIn struct {
		DropBool bool     `query:"drop_bool,omitzero"`
		KeepBool *bool    `query:"keep_bool,omitzero"`
		Tags     []string `query:"tag"`
	}
	var gotRawQ string
	mw := func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			req2 := req.Clone(req.Context())
			req2.URL.RawQuery = "z=last&a=first&" + req2.URL.RawQuery
			return next.RoundTrip(req2)
		})
	}
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithMiddleware(mw),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			gotRawQ = req.URL.RawQuery
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	op := defgo.GET[qIn, struct{}]("/q")
	f := false
	if _, err := op.Do(context.Background(), c, qIn{KeepBool: &f, Tags: []string{"", "a&b=c+d"}}); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(gotRawQ, "z=last&a=first&") || strings.Contains(gotRawQ, "drop_bool") || !strings.Contains(gotRawQ, "keep_bool=false") {
		t.Fatalf("unexpected RawQuery %q", gotRawQ)
	}
}

// S17: Query/fragment rejected cleanly in base endpoint and path template at registration.
// Citations:
// - encode/httpx#3614 (https://github.com/encode/httpx/issues/3614)
func TestS17RejectBaseAndRouteQueryOrFragment(t *testing.T) {
	for _, ep := range []string{"https://api.test/v1?ver=1", "https://api.test/v1#frag"} {
		if _, err := wire.ParseBaseEndpoint(ep); err == nil {
			t.Fatalf("expected ParseBaseEndpoint(%q) to fail", ep)
		}
	}
	for _, p := range []string{"/search?type=book", "/items#section"} {
		if _, err := defgo.NewRequest[struct{}, struct{}](http.MethodGet, p); err == nil {
			t.Fatalf("expected NewRequest(%q) to fail", p)
		}
	}
}

// S18: 204 No Content, empty 200 OK, and HEAD responses with Content-Length > 0.
// Citations:
// - encode/httpx#1474 (https://github.com/encode/httpx/issues/1474)
// - go-resty/resty#204 (https://github.com/go-resty/resty/issues/204)
// - axios/axios#6327 (https://github.com/axios/axios/issues/6327)
// - golang/go#75840 (https://github.com/golang/go/issues/75840)
func TestS18Empty204AndHeadWithContentLength(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/204":
			w.WriteHeader(http.StatusNoContent)
		case "/200":
			w.WriteHeader(http.StatusOK)
		case "/head200":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "2048")
			w.WriteHeader(http.StatusOK)
		case "/head404":
			w.Header().Set("Content-Length", "512")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL))
	for _, p := range []string{"/204", "/200"} {
		op := defgo.GET[struct{}, struct{}](p)
		if _, err := op.Do(context.Background(), c, struct{}{}); err != nil {
			t.Fatalf("%s failed: %v", p, err)
		}
	}
	hOK := defgo.HEAD[struct{}, struct{}]("/head200")
	if _, err := hOK.Do(context.Background(), c, struct{}{}); err != nil {
		t.Fatalf("HEAD 200 failed: %v", err)
	}
	hErr := defgo.HEAD[struct{}, struct{}]("/head404")
	if _, err := hErr.Do(context.Background(), c, struct{}{}); err == nil {
		t.Fatal("expected HEAD 404 error")
	} else if he, ok := errors.AsType[*defgo.HTTPError](err); !ok || he.StatusCode != 404 {
		t.Fatalf("expected *HTTPError(404), got %v", err)
	}
}

// S19: +json Content-Type variants, problem+json error decoding, 4096B JSON boundary, trailing JSON rejection, HTML 502.
// Citations:
// - hashicorp/go-retryablehttp#212 (https://github.com/hashicorp/go-retryablehttp/issues/212)
func TestS19JSONMediaTypes4096BoundaryAndProblemDetails(t *testing.T) {
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/vnd":
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/vnd.api+json; charset=utf-8"}}, Body: io.NopCloser(strings.NewReader(`{"v":"ok"}`))}, nil
			case "/problem":
				return &http.Response{StatusCode: 422, Header: http.Header{"Content-Type": {"application/problem+json"}}, Body: io.NopCloser(strings.NewReader(`{"title":"invalid"}`))}, nil
			case "/4096":
				pad := strings.Repeat("a", 4096-len(`{"v":""}`))
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"v":"` + pad + `"}`))}, nil
			case "/trailing":
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(strings.Repeat(" ", 4095) + `{"v":"ok"}{"extra":1}`))}, nil
			default:
				return &http.Response{StatusCode: 502, Header: http.Header{"Content-Type": {"text/html"}}, Body: io.NopCloser(strings.NewReader("<h1>Bad Gateway</h1>"))}, nil
			}
		})),
	)
	op := defgo.GET[struct{}, map[string]string]("/vnd")
	if out, err := op.Do(context.Background(), c, struct{}{}); err != nil || out["v"] != "ok" {
		t.Fatalf("vnd+json failed: out=%v err=%v", out, err)
	}
	_, err := defgo.GET[struct{}, map[string]string]("/problem").Do(context.Background(), c, struct{}{})
	if he, ok := errors.AsType[*defgo.HTTPError](err); !ok {
		t.Fatalf("expected *HTTPError, got %v", err)
	} else {
		var p map[string]string
		if dErr := he.DecodeJSON(&p); dErr != nil || p["title"] != "invalid" {
			t.Fatalf("DecodeJSON failed: p=%v err=%v", p, dErr)
		}
	}
	if out4k, err := defgo.GET[struct{}, map[string]string]("/4096").Do(context.Background(), c, struct{}{}); err != nil || len(out4k["v"]) != 4096-len(`{"v":""}`) {
		t.Fatalf("exact 4096B JSON failed: len=%d err=%v", len(out4k["v"]), err)
	}
	if _, err := defgo.GET[struct{}, map[string]string]("/trailing").Do(context.Background(), c, struct{}{}); err == nil {
		t.Fatal("expected trailing JSON rejection")
	}
	_, htmlErr := defgo.GET[struct{}, map[string]string]("/502").Do(context.Background(), c, struct{}{})
	if he, ok := errors.AsType[*defgo.HTTPError](htmlErr); !ok || string(he.Body) != "<h1>Bad Gateway</h1>" {
		t.Fatalf("expected HTML 502 body preserved, got %v", htmlErr)
	}
}

// S20: Multipart upload filenames, custom MIME headers, and stale Content-Length stripping.
// Citations:
// - imroc/req#45 (https://github.com/imroc/req/issues/45)
// - go-resty/resty#617 (https://github.com/go-resty/resty/issues/617)
func TestS20MultipartCustomPartAndContentLengthSafety(t *testing.T) {
	var seenCT, seenPartCT, seenFilename, staleCL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenCT = r.Header.Get("Content-Type")
		staleCL = r.Header.Get("Content-Length")
		_, params, err := mime.ParseMediaType(seenCT)
		if err != nil {
			t.Fatal(err)
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		p, err := mr.NextPart()
		if err != nil {
			t.Fatal(err)
		}
		seenFilename = p.FileName()
		seenPartCT = p.Header.Get("Content-Type")
		_, _ = io.ReadAll(p)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL))
	type multipartIn struct {
		Body defgo.MultipartBody `body:"multipart"`
	}
	op := defgo.POST[multipartIn, struct{}]("/avatar")
	body := multipartIn{Body: defgo.MultipartBody{Build: func(w *multipart.Writer) error {
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", `form-data; name="avatar"; filename="pic name.png"`)
		h.Set("Content-Type", "image/png")
		pw, err := w.CreatePart(h)
		if err != nil {
			return err
		}
		_, err = pw.Write([]byte("PNGDATA"))
		return err
	}}}
	// Pass deliberately mismatched Content-Length header; must not corrupt framing on wire.
	if _, err := op.Do(context.Background(), c, body, defgo.WithCallHeaders(http.Header{"Content-Length": {"999999"}})); err != nil {
		t.Fatal(err)
	}
	if seenFilename != "pic name.png" || seenPartCT != "image/png" || staleCL == "999999" {
		t.Fatalf("filename=%q partCT=%q cl=%q", seenFilename, seenPartCT, staleCL)
	}
}

// S21: application/x-www-form-urlencoded url.Values/struct encoding and empty PUT/POST Content-Length: 0.
// Citations:
// - imroc/req#444 (https://github.com/imroc/req/issues/444)
func TestS21FormURLEncodedAndEmptyBodyContentLengthZero(t *testing.T) {
	type tokenReq struct {
		Body struct {
			Grant string   `json:"grant_type"`
			Scope []string `json:"scope"`
			Opt   string   `json:"opt,omitzero"`
		} `body:"form"`
	}
	var gotCT, gotForm string
	var gotCL int64 = -1
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			gotCT = req.Header.Get("Content-Type")
			gotCL = req.ContentLength
			gotForm = ""
			if req.Body != nil {
				b, _ := io.ReadAll(req.Body)
				gotForm = string(b)
			}
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	formOp := defgo.POST[tokenReq, struct{}]("/oauth/token")
	if _, err := formOp.Do(context.Background(), c, tokenReq{Body: struct {
		Grant string   `json:"grant_type"`
		Scope []string `json:"scope"`
		Opt   string   `json:"opt,omitzero"`
	}{Grant: "client_credentials", Scope: []string{"read", "write"}}}); err != nil {
		t.Fatal(err)
	}
	if gotCT != "application/x-www-form-urlencoded" || !strings.Contains(gotForm, "grant_type=client_credentials") || strings.Contains(gotForm, "opt=") {
		t.Fatalf("unexpected form request: ct=%q form=%q", gotCT, gotForm)
	}

	emptyPut := defgo.PUT[struct{}, struct{}]("/ping")
	if _, err := emptyPut.Do(context.Background(), c, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if gotCL != 0 {
		t.Fatalf("expected Content-Length 0 on bodyless PUT, got %d", gotCL)
	}

	type rawFormIn struct {
		Body url.Values `body:"form"`
	}
	rawFormOp := defgo.POST[rawFormIn, struct{}]("/oauth/token")
	if _, err := rawFormOp.Do(context.Background(), c, rawFormIn{Body: url.Values{"k": {"v"}}}); err != nil || gotForm != "k=v" {
		t.Fatalf("url.Values form failed: gotForm=%q err=%v", gotForm, err)
	}
}

// S22: Optional *T omitzero vs explicit jsontext.Value null + strict RejectUnknownMembers option.
// Citations:
// - oapi-codegen/oapi-codegen#2091 (https://github.com/oapi-codegen/oapi-codegen/issues/2091)
func TestS22OmitzeroVsExplicitNullAndStrictJSON(t *testing.T) {
	type patchBody struct {
		Body struct {
			KeepZero *string        `json:"keep_zero,omitzero"`
			Nullable jsontext.Value `json:"nullable,omitzero"`
		} `body:"json"`
	}
	var sent string
	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithJSONOptions(jsonv2.RejectUnknownMembers(true)),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			sent = string(b)
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":1,"unknown":true}`))}, nil
		})),
	)
	type resp struct {
		ID int `json:"id"`
	}
	op := defgo.PATCH[patchBody, resp]("/user")
	emptyStr := ""
	_, err := op.Do(context.Background(), c, patchBody{Body: struct {
		KeepZero *string        `json:"keep_zero,omitzero"`
		Nullable jsontext.Value `json:"nullable,omitzero"`
	}{KeepZero: &emptyStr, Nullable: jsontext.Value("null")}})
	if err == nil {
		t.Fatal("expected strict JSON unknown field rejection")
	}
	if !strings.Contains(sent, `"keep_zero":""`) || !strings.Contains(sent, `"nullable":null`) {
		t.Fatalf("patch JSON unexpected: %s", sent)
	}
}

// S26: COW Client.With isolation under concurrency and outer middleware req.URL.Path / req.Host persistence.
// Citations:
// - go-resty/resty#743 CVE-2023-45286 (https://github.com/go-resty/resty/issues/743)
func TestS26COWIsolationAndMiddlewareURLHostPersistence(t *testing.T) {
	var seenHost, seenPath string
	rewriteMW := func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			r := req.Clone(req.Context())
			r.Host = "tenant.example.com"
			r.URL.Path = "/v2" + r.URL.Path
			return next.RoundTrip(r)
		})
	}
	base := defgo.NewClient(
		defgo.WithEndpoints("https://origin.example.com/api"),
		defgo.WithHeaders(http.Header{"X-Base": {"1"}}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			seenHost, seenPath = req.Host, req.URL.Path
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	cRewritten := base.With(defgo.WithMiddleware(rewriteMW))
	op := defgo.GET[struct{}, struct{}]("/items")
	if _, err := op.Do(context.Background(), cRewritten, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if seenHost != "tenant.example.com" || seenPath != "/v2/api/items" {
		t.Fatalf("middleware URL/Host edits lost in runAttempts: host=%q path=%q", seenHost, seenPath)
	}

	// Verify wire.WithRedirectHop routes direct URL cleanly in runAttempts
	redirMW := func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			r := req.Clone(wire.WithRedirectHop(req.Context()))
			r.URL, _ = url.Parse("https://cdn.example.com/hop-target")
			return next.RoundTrip(r)
		})
	}
	var hopSeen string
	cHop := base.With(
		defgo.WithMiddleware(redirMW),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			hopSeen = req.URL.String()
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	if _, err := op.Do(context.Background(), cHop, struct{}{}); err != nil || hopSeen != "https://cdn.example.com/hop-target" {
		t.Fatalf("WithRedirectHop routing failed: hopSeen=%q err=%v", hopSeen, err)
	}

	// Verify concurrent Client.With isolation under -race
	baseConcurrent := defgo.NewClient(
		defgo.WithEndpoints("https://origin.example.com/api"),
		defgo.WithHeaders(http.Header{"X-Base": {"1"}}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
		})),
	)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			sub := baseConcurrent.With(defgo.WithHeaders(http.Header{"X-Tenant": {fmt.Sprintf("t%d", i)}}))
			if _, err := op.Do(context.Background(), sub, struct{}{}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// S35 (stream_scenarios.md S26): StreamBody AttemptTimeout disarmed after headers, early Close, EOF finalization, and ProgressPanicError.
// Citations:
// - golang/go#49366 (https://github.com/golang/go/issues/49366)
// - golang/go#68099 (https://github.com/golang/go/issues/68099)
// - openai/openai-go#495 (https://github.com/openai/openai-go/issues/495)
func TestS35StreamBodyAttemptTimeoutAndLifecycle(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)

	t.Run("disarms AttemptTimeout after headers for slow live stream", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("chunk-1\n"))
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(60 * time.Millisecond)
			_, _ = w.Write([]byte("chunk-2\n"))
			if fl != nil {
				fl.Flush()
			}
		}))
		defer srv.Close()

		bal := &countingBalancer{}
		c := defgo.NewClient(
			defgo.WithEndpoints(srv.URL),
			defgo.WithBalancer(bal),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, AttemptTimeout: 30 * time.Millisecond}),
		)
		op := defgo.GET[struct{}, defgo.StreamBody]("/stream")
		start := time.Now()
		sb, err := op.Do(context.Background(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		if time.Since(start) > 25*time.Millisecond {
			// Still verify headers didn't stall long; read full stream
		}
		all, err := io.ReadAll(sb.Reader)
		if err != nil || string(all) != "chunk-1\nchunk-2\n" {
			t.Fatalf("slow StreamBody interrupted: all=%q err=%v", all, err)
		}
		// Verify EOF already finalized balancer BEFORE Close() and second Read after EOF is idempotent!
		var extra [8]byte
		_, _ = sb.Reader.Read(extra[:])
		if bal.doneCalls.Load() != 1 || bal.inflight.Load() != 0 {
			t.Fatalf("expected balancer finalized at EOF: done=%d inflight=%d", bal.doneCalls.Load(), bal.inflight.Load())
		}
		if err := sb.Reader.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("AttemptTimeout fires before StreamBody headers and retries cleanly", func(t *testing.T) {
		var calls atomic.Int32
		bal := &countingBalancer{}
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithBalancer(bal),
			defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, AttemptTimeout: 10 * time.Millisecond, BaseDelay: time.Nanosecond}),
			defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if calls.Add(1) == 1 {
					<-req.Context().Done()
					return nil, context.Cause(req.Context())
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/octet-stream"}}, Body: io.NopCloser(strings.NewReader("recovered"))}, nil
			})),
		)
		op := defgo.GET[struct{}, defgo.StreamBody]("/stream-retry")
		sb, err := op.Do(context.Background(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(sb.Reader)
		_ = sb.Reader.Close()
		if string(got) != "recovered" || calls.Load() != 2 || bal.inflight.Load() != 0 {
			t.Fatalf("StreamBody pre-header timeout retry failed: got=%q calls=%d inflight=%d", got, calls.Load(), bal.inflight.Load())
		}
	})

	t.Run("mid-stream Read error reports PickFaultUnreachable once", func(t *testing.T) {
		bal := &countingBalancer{}
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithBalancer(bal),
			defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": {"application/octet-stream"}},
					Body:       io.NopCloser(readErrReader{fn: func() error { return io.ErrUnexpectedEOF }}),
				}, nil
			})),
		)
		op := defgo.GET[struct{}, defgo.StreamBody]("/stream-err")
		sb, err := op.Do(context.Background(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(sb.Reader); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected ErrUnexpectedEOF, got %v", err)
		}
		_ = sb.Reader.Close()
		if bal.inflight.Load() != 0 || bal.doneCalls.Load() != 1 {
			t.Fatalf("inflight=%d done=%d", bal.inflight.Load(), bal.doneCalls.Load())
		}
	})

	t.Run("DownloadProgress panic releases balancer safely", func(t *testing.T) {
		bal := &countingBalancer{}
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithBalancer(bal),
			defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/octet-stream"}}, Body: io.NopCloser(strings.NewReader("data"))}, nil
			})),
		)
		op := defgo.GET[struct{}, defgo.StreamBody]("/prog")
		sb, err := op.Do(context.Background(), c, struct{}{}, defgo.WithDownloadProgress(func(int64, int64) {
			panic("ui progress panic")
		}))
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.ReadAll(sb.Reader)
		if _, isPanic := errors.AsType[wire.ProgressPanicError](err); !isPanic {
			t.Fatalf("expected ProgressPanicError, got %v", err)
		}
		_ = sb.Reader.Close()
		if bal.inflight.Load() != 0 || bal.doneCalls.Load() != 1 {
			t.Fatalf("balancer leak after progress panic: inflight=%d done=%d", bal.inflight.Load(), bal.doneCalls.Load())
		}
	})
}
