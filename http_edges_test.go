package defgo

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

type edgeBody struct {
	io.Reader
	closed bool
}

func (b *edgeBody) Close() error { b.closed = true; return nil }

type edgeReader func([]byte) (int, error)

func (r edgeReader) Read(p []byte) (int, error) { return r(p) }

type edgeTimeout struct{}

func (edgeTimeout) Error() string { return "timeout" }

type edgeCancelValidator struct {
	fn func()
}

func (v edgeCancelValidator) Validate() error {
	if v.fn != nil {
		v.fn()
	}
	return nil
}
func (edgeTimeout) Timeout() bool   { return true }
func (edgeTimeout) Temporary() bool { return true }

type edgeWriter func([]byte) (int, error)

func (w edgeWriter) Write(p []byte) (int, error) { return w(p) }

func TestClientOptionAndPickEdges(t *testing.T) {
	c := NewClient(WithTransport(nil), WithMiddleware(nil), WithAttemptMiddleware(nil), WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	if c.Transport() != http.DefaultTransport {
		t.Fatal("nil transport replaced default")
	}
	var dst struct{}
	if err := jsonv2.Unmarshal([]byte(`{"unknown":true}`), &dst, c.jsonOpts); err == nil {
		t.Fatal("JSONOptions lost strictness")
	}
	if u, err := c.resolveEndpointURL("ftp://invalid", "/", nil, false); u != nil || err == nil {
		t.Fatal(u, err)
	}
	for _, callbacks := range []bool{false, true} {
		var events []string
		var reports []balancer.DoneInfo
		cb := NewClient(WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
			p := balancer.PickResult{Endpoint: "ftp://invalid"}
			if callbacks {
				p.Start = func() { events = append(events, "start") }
				p.End = func(d balancer.DoneInfo) { events = append(events, "end"); reports = append(reports, d) }
				p.Done = func(d balancer.DoneInfo) { events = append(events, "done"); reports = append(reports, d) }
			}
			return p, nil
		})))
		p, u, err := cb.pickEndpoint(nil, "GET", "/", 1)
		if p.Endpoint != "" || u != nil || err == nil {
			t.Fatal(p, u, err)
		}
		if callbacks {
			if !slices.Equal(events, []string{"start", "end", "done"}) || len(reports) != 2 {
				t.Fatal(events, reports)
			}
			for _, report := range reports {
				if report.Attempted || report.Err != err {
					t.Fatal(report)
				}
			}
		}
	}
}

func TestDecodeEdgeCases(t *testing.T) {
	c := NewClient()
	var data []byte
	body := &edgeBody{Reader: strings.NewReader("bytes")}
	if err := c.decodeResponse(body, 5, "application/octet-stream", nil, &data); err != nil || string(data) != "bytes" || !body.closed {
		t.Fatal(data, err, body.closed)
	}
	boom := errors.New("broken body")
	body = &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, boom })}
	if err := c.decodeResponse(body, 1, "text/plain", nil, &data); !errors.Is(err, boom) || !body.closed {
		t.Fatal(err, body.closed)
	}
	var empty struct{}
	body = &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, boom })}
	if err := c.decodeResponse(body, 1, "", nil, &empty); !errors.Is(err, boom) || !body.closed {
		t.Fatal(err, body.closed)
	}
	body = &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, nil })}
	if _, err := readResponseBytes(body, 0, 1024, nil); !errors.Is(err, io.ErrNoProgress) || !body.closed {
		t.Fatal(err, body.closed)
	}
	var dst struct {
		Value string `json:"value"`
	}
	body = &edgeBody{Reader: strings.NewReader(`{"value":"ok"}`)}
	if err := c.decodeResponse(body, 100, "application/json", nil, &dst); !errors.Is(err, io.ErrUnexpectedEOF) || !body.closed {
		t.Fatal(err, body.closed)
	}
}

func TestPrepareBodyAndMultipartEdges(t *testing.T) {
	boom := errors.New("multipart builder")
	var cleanup cleanupClosers
	for _, tc := range []struct {
		body  any
		cause error
	}{
		{MultipartBody{}, nil},
		{MultipartBody{Build: func(*multipart.Writer) error { return boom }}, boom},
		{make(chan int), nil},
	} {
		_, err := prepareBody(tc.body, nil, &cleanup)
		if err == nil || (tc.cause != nil && !errors.Is(err, tc.cause)) {
			t.Fatal(err)
		}
	}
	_, err := prepareBody(MultipartBody{Build: func(w *multipart.Writer) error {
		*w = *multipart.NewWriter(edgeWriter(func([]byte) (int, error) { return 0, boom }))
		return nil
	}}, nil, &cleanup)
	if !errors.Is(err, boom) || !strings.Contains(err.Error(), "multipart close failed") {
		t.Fatal(err)
	}
	type multipartIn struct {
		Body MultipartBody `body:"multipart"`
	}
	op := PUT[multipartIn, struct{}]("/")
	calls := 0
	c := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		_ = r.Body.Close()
		if calls == 1 {
			return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	})), WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}))
	if _, err := op.Do(t.Context(), c, multipartIn{Body: MultipartBody{Build: func(w *multipart.Writer) error { return w.WriteField("k", "v") }}}); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
}

func TestLiveServerFallbackTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	defer http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	c := new(Client).With(WithEndpoints(server.URL))
	var meta ResponseMeta
	_, err := GET[struct{}, struct{}]("/", WithMeta(map[string]any{"name": "live"})).Do(t.Context(), c, struct{}{}, WithResponseMeta(&meta))
	if err != nil || meta.Status != 204 {
		t.Fatal(err, meta)
	}
}

func TestTransportFailuresAndZeroInputCallRetry(t *testing.T) {
	boom := errors.New("transport")
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"network", boom},
		{"timeout", edgeTimeout{}},
		{"nil response", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &edgeBody{Reader: strings.NewReader("discard")}
			c := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				if tc.cause == nil {
					return nil, nil
				}
				return &http.Response{Body: body}, tc.cause
			})))
			_, err := GET[struct{}, struct{}]("/").Do(t.Context(), c, struct{}{})
			if err == nil || (tc.cause != nil && (!errors.Is(err, tc.cause) || !body.closed)) {
				t.Fatal(err, body.closed)
			}
		})
	}

	synctest.Test(t, func(t *testing.T) {
		calls := 0
		c := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}, nil
		})))
		budget := &RetryBudgetOptions{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second}
		option := WithCallRetry(RetryOptions{MaxRetries: 5, BaseDelay: time.Nanosecond, Jitter: -1, Budget: budget})
		budget.Disabled = true
		op := GET[struct{}, struct{}]("/")
		for _, want := range []int{2, 3} {
			_, err := op.Do(t.Context(), c, struct{}{}, option)
			if httpErr, ok := errors.AsType[*HTTPError](err); !ok || httpErr.StatusCode != 503 || calls != want {
				t.Fatal(err, calls, want)
			}
		}
		if !c.budget.AllowRetry() {
			t.Fatal("call budget consumed client budget")
		}
	})
}

func TestCancellationBeforeAndDuringAttempt(t *testing.T) {
	for _, where := range []string{"middleware", "builder", "start", "panic start"} {
		t.Run(where, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := NewClient(
				WithEndpoints("http://test"),
				WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
					t.Fatal("unexpected transport")
					return nil, nil
				})),
				WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
					return balancer.PickResult{Endpoint: "http://test", Start: func() {
						if where == "start" {
							cancel()
						}
						if where == "panic start" {
							panic("start")
						}
					}}, nil
				})),
			)
			if where == "middleware" {
				c = c.With(WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
					return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
						cancel()
						return next.RoundTrip(r)
					})
				}))
			}
			op := GET[edgeCancelValidator, struct{}]("/")
			var in edgeCancelValidator
			if where == "builder" {
				in.fn = cancel
			}
			_, err := op.Do(ctx, c, in)
			if err == nil {
				t.Fatal("expected error")
			}
			if where != "panic start" && !errors.Is(err, context.Canceled) {
				t.Fatalf("expected Canceled, got %v", err)
			}
		})
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clockCalls, attempts := 0, 0
	c := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		attempts++
		return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}, nil
	})), WithRetry(RetryOptions{BaseDelay: time.Hour, MaxDelay: time.Hour, Jitter: -1}))
	c.budget = wire.NewRetryBudget(&wire.RetryBudgetConfig{Now: func() time.Duration {
		clockCalls++
		if clockCalls == 2 {
			cancel()
		}
		return 0
	}})
	_, err := GET[struct{}, struct{}]("/").Do(ctx, c, struct{}{})
	if !errors.Is(err, context.Canceled) || attempts != 1 || clockCalls != 2 {
		t.Fatal(err, attempts, clockCalls)
	}
}

func TestStreamThroughMiddleware(t *testing.T) {
	for _, hooked := range []bool{false, true} {
		body := &edgeBody{Reader: strings.NewReader("stream")}
		c := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: body, ContentLength: 6, Header: http.Header{"Content-Type": {"text/plain"}}}, nil
		})))
		if hooked {
			c = c.With(WithMiddleware(func(next http.RoundTripper) http.RoundTripper { return next }))
		}
		var loaded int64
		out, err := GET[struct{}, StreamBody]("/").Do(t.Context(), c, struct{}{}, WithDownloadProgress(func(n, total int64) {
			loaded = n
			if total != 6 {
				t.Errorf("total = %d", total)
			}
		}))
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		_, err = buf.ReadFrom(out.Reader)
		closeErr := out.Reader.Close()
		if err != nil || closeErr != nil || buf.String() != "stream" || loaded != 6 || !body.closed || out.ContentLength != 6 || out.ContentType != "text/plain" {
			t.Fatal(err, closeErr, buf.String(), loaded, body.closed, out)
		}
	}
}

type edgeBrokenText struct{}

func (edgeBrokenText) MarshalText() ([]byte, error) { return nil, errors.New("broken text") }

func TestRemainingHTTPCoverageEdges(t *testing.T) {
	// NewRequest compile failure and compiled Build runtime failure.
	if _, err := NewRequest[struct{}, struct{}](http.MethodGet, "/{id}"); err == nil {
		t.Fatal("expected NewRequest compile failure")
	}
	textOp := GET[struct {
		Q edgeBrokenText `query:"q"`
	}, struct{}]("/")
	if _, err := textOp.Do(t.Context(), NewClient(), struct {
		Q edgeBrokenText `query:"q"`
	}{}); err == nil || !strings.Contains(err.Error(), "broken text") {
		t.Fatalf("expected compiled Build failure, got %v", err)
	}

	checkRetryBody := func(name string, doCall func(*Client) error) {
		t.Run(name, func(t *testing.T) {
			calls := 0
			c := NewClient(
				WithEndpoints("http://test"),
				WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}),
				WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					_, _ = io.ReadAll(r.Body)
					_ = r.Body.Close()
					if calls == 1 {
						return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: 204, Header: make(http.Header), Body: http.NoBody}, nil
				})),
			)
			if err := doCall(c); err != nil || calls != 2 {
				t.Fatalf("body %s failed retry: %v, calls=%d", name, err, calls)
			}
		})
	}
	checkRetryBody("raw-bytes", func(c *Client) error {
		type in struct {
			Body []byte `body:"raw"`
		}
		_, err := PUT[in, struct{}]("/").Do(t.Context(), c, in{[]byte("rawbytes")})
		return err
	})
	checkRetryBody("url-values-form", func(c *Client) error {
		type in struct {
			Body url.Values `body:"form"`
		}
		_, err := PUT[in, struct{}]("/").Do(t.Context(), c, in{url.Values{"k": {"v"}}})
		return err
	})
	checkRetryBody("struct-form", func(c *Client) error {
		type formFields struct {
			K string `form:"k"`
		}
		type in struct {
			Body formFields `body:"form"`
		}
		_, err := PUT[in, struct{}]("/").Do(t.Context(), c, in{formFields{K: "v"}})
		return err
	})
	checkRetryBody("jsontext", func(c *Client) error {
		type in struct {
			Body jsontext.Value `body:"json"`
		}
		_, err := PUT[in, struct{}]("/").Do(t.Context(), c, in{jsontext.Value(`{"a":1}`)})
		return err
	})
	checkRetryBody("json-struct", func(c *Client) error {
		type in struct {
			Body struct{ A int } `body:"json"`
		}
		_, err := PUT[in, struct{}]("/").Do(t.Context(), c, in{struct{ A int }{A: 2}})
		return err
	})
	checkRetryBody("multipart-map", func(c *Client) error {
		type in struct {
			Body map[string]string `body:"multipart"`
		}
		_, err := PUT[in, struct{}]("/").Do(t.Context(), c, in{map[string]string{"k": "v"}})
		return err
	})
	mpBuilds := 0
	cMP := NewClient(
		WithEndpoints("http://test"),
		WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}),
		WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			_ = r.Body.Close()
			return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}, nil
		})),
	)
	type mpBodyIn struct {
		Body MultipartBody `body:"multipart"`
	}
	if _, err := PUT[mpBodyIn, struct{}]("/").Do(t.Context(), cMP, mpBodyIn{Body: MultipartBody{Build: func(w *multipart.Writer) error {
		mpBuilds++
		if mpBuilds == 2 {
			return errors.New("second multipart fail")
		}
		return w.WriteField("a", "b")
	}}}); err == nil || !strings.Contains(err.Error(), "second multipart fail") {
		t.Fatalf("expected second multipart error, got %v", err)
	}

	// ResolveRequestURL error inside logicalRT + nil Header / nil Body from transport + zero Client.Do.
	cSimple := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 204}, nil
	})))
	if _, err := GET[struct{}, struct{}]("/%zz").Do(t.Context(), cSimple, struct{}{}); err == nil {
		t.Fatal("expected invalid escape ResolveRequestURL error")
	}
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cSimple, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), new(Client), struct{}{}); err == nil {
		t.Fatal("expected error from unconfigured zero Client")
	}

	// attemptFinalizer double finalize idempotency.
	af := &attemptFinalizer{}
	af.finalize(200, true, balancer.PickFaultOK, nil)
	af.finalize(200, true, balancer.PickFaultOK, nil)

	// Short-circuit middleware returning resp with Request.URL set and failing read (finalizeAfterRead af == nil).
	boom := errors.New("short read boom")
	cShort := NewClient(WithEndpoints("http://test"), WithMiddleware(func(http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: 500,
				Header:     make(http.Header),
				Body:       io.NopCloser(edgeReader(func([]byte) (int, error) { return 0, boom })),
				Request:    r,
			}, nil
		})
	}))
	var meta ResponseMeta
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cShort, struct{}{}, WithResponseMeta(&meta)); !errors.Is(err, boom) || meta.URL == "" {
		t.Fatalf("err=%v meta=%+v", err, meta)
	}

	// finalizeStreamRead when parentCtx canceled + finalizeAfterRead when parentCtx canceled.
	ctxStream, cancelStream := context.WithCancel(t.Context())
	defer cancelStream()
	cStream := NewClient(WithEndpoints("http://test"), WithRetry(RetryOptions{AttemptTimeout: time.Second}), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     make(http.Header),
			Body:       &closeErrBody{Reader: strings.NewReader("ok"), closeErr: errors.New("close failed")},
		}, nil
	})))
	streamOut, err := GET[struct{}, StreamBody]("/").Do(ctxStream, cStream, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	cancelStream()
	if err := streamOut.Reader.Close(); err == nil {
		t.Fatal("expected closeErr")
	}

	// Non-2xx read error with active attemptFinalizer, middleware error with active attemptFinalizer, and attemptMiddleware header isolation across fast/retry paths.
	cNon2xxAF := NewClient(WithEndpoints("http://test"), WithMaxResponseBytes(4), WithRetry(RetryOptions{AttemptTimeout: time.Second}), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 500, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("toolargebody"))}, nil
	})))
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cNon2xxAF, struct{}{}); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("expected ErrBodyTooLarge, got %v", err)
	}

	cMWRespErrAF := NewClient(
		WithEndpoints("http://test"),
		WithRetry(RetryOptions{AttemptTimeout: time.Second}),
		WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := next.RoundTrip(r)
				if err != nil {
					return nil, err
				}
				return resp, errors.New("mw boom")
			})
		}),
		WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		})),
	)
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cMWRespErrAF, struct{}{}); err == nil {
		t.Fatal("expected middleware error")
	}

	var seenAttemptHeaders []string
	cAttemptHdr := NewClient(
		WithEndpoints("http://test"),
		WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1}),
		WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				seenAttemptHeaders = append(seenAttemptHeaders, r.Header.Get("X-Attempt-Mut"))
				r.Header.Set("X-Attempt-Mut", "mutated")
				return next.RoundTrip(r)
			})
		}),
		WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			if len(seenAttemptHeaders) == 1 {
				return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: 204, Header: make(http.Header), Body: http.NoBody}, nil
		})),
	)
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cAttemptHdr, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(seenAttemptHeaders, []string{"", ""}) || len(cAttemptHdr.headers) != 0 {
		t.Fatalf("attempt header leaked or mutated client headers: seen=%v client=%v", seenAttemptHeaders, cAttemptHdr.headers)
	}
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cAttemptHdr.With(WithRetry(RetryOptions{NoRetries: true})), struct{}{}); err != nil {
		t.Fatal(err)
	}
	if len(cAttemptHdr.headers) != 0 {
		t.Fatalf("doFast mutated client headers: %v", cAttemptHdr.headers)
	}

	ctxRead, cancelRead := context.WithCancel(t.Context())
	defer cancelRead()
	cReadCancel := NewClient(WithEndpoints("http://test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": {"text/plain"}},
			Body: io.NopCloser(edgeReader(func([]byte) (int, error) {
				cancelRead()
				return 0, errors.New("read failed on cancel")
			})),
		}, nil
	})))
	if _, err := GET[struct{}, string]("/").Do(ctxRead, cReadCancel, struct{}{}); err == nil {
		t.Fatal("expected read failure")
	}
}

type closeErrBody struct {
	io.Reader
	closeErr error
}

func (b *closeErrBody) Close() error { return b.closeErr }

type failValIn struct {
	ID      string `path:"id"`
	invalid bool
}

func (f failValIn) Validate() error {
	if f.invalid {
		return errors.New("bad input")
	}
	return nil
}

type failBodyVal struct{ fail bool }

func (f failBodyVal) Validate() error {
	if f.fail {
		return errors.New("bad body")
	}
	return nil
}

type failBodyWrap struct {
	Body failBodyVal `body:"json"`
}

func TestRootFastSlowAndDecodeCoverage(t *testing.T) {
	// Fast path branches: query encoding, build error, validate error, bad static/dynamic URL, body validate error, PrepareBody error.
	cFast := NewClient(WithEndpoints("http://fast.test/v1"), WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		info, ok := CallInfoFromContext(r.Context())
		if !ok || info.Meta["tag"] != "v" || info.CorrelationID == "" {
			t.Errorf("unexpected fast CallInfo: %+v, ok=%v", info, ok)
		}
		if r.URL.Path != "/v1/items/42" || r.URL.RawQuery != "q=abc" {
			t.Errorf("unexpected URL: %s", r.URL)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})))
	type dynQueryIn struct {
		ID string `path:"id"`
		Q  string `query:"q"`
	}
	type jsonOut struct {
		OK bool `json:"ok"`
	}
	res, err := GET[dynQueryIn, jsonOut]("/items/{id}", WithMeta(map[string]any{"tag": "v"})).Do(t.Context(), cFast, dynQueryIn{ID: "42", Q: "abc"})
	if err != nil || !res.OK {
		t.Fatalf("fast dynamic GET = %+v, %v", res, err)
	}
	if res, err := GET[struct {
		Q string `query:"q"`
	}, jsonOut]("/items").Do(t.Context(), NewClient(WithEndpoints("http://fast.test/v1"), WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.RawQuery != "q=hi" {
			t.Errorf("static fast query = %q", r.URL.RawQuery)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	}))), struct {
		Q string `query:"q"`
	}{Q: "hi"}); err != nil || !res.OK {
		t.Fatalf("static fast query GET = %+v, %v", res, err)
	}
	if _, err := GET[struct {
		C string `cookie:"c"`
	}, jsonOut]("/items").Do(t.Context(), cFast, struct {
		C string `cookie:"c"`
	}{C: "bad\x00"}); err == nil {
		t.Fatal("expected build error in doFast")
	}
	if _, err := POST[failBodyWrap, struct{}]("/x").Do(t.Context(), cFast, failBodyWrap{Body: failBodyVal{true}}); err == nil {
		t.Fatal("expected body validation error in doFast")
	}
	if _, err := POST[struct {
		S StreamBody `body:"stream"`
	}, struct{}]("/x").Do(t.Context(), cFast, struct {
		S StreamBody `body:"stream"`
	}{}); err == nil {
		t.Fatal("expected PrepareBody error in doFast")
	}

	// Slow path branches via middleware/retry: build err, ValidateValue(in) err, Expand err, ValidateValue(p.Body) err, ResolveRequestURL err, stream finalizeStreamRead with cancel+closeErr.
	mw := Middleware(func(next http.RoundTripper) http.RoundTripper { return next })
	cSlow := NewClient(WithEndpoints("http://slow.test/v1"), WithMiddleware(mw), WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		info, ok := CallInfoFromContext(r.Context())
		if !ok || info.CorrelationID == "" || (r.URL.Path == "/v1/ok" && info.Meta["k"] != "v") {
			t.Errorf("unexpected slow CallInfo: %+v", info)
		}
		if r.URL.Path == "/v1/stream-cancel" {
			return &http.Response{
				StatusCode: 200,
				Header:     make(http.Header),
				Body:       &closeErrBody{Reader: strings.NewReader("ok"), closeErr: errors.New("close failed")},
			}, nil
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	})))
	if _, err := GET[failValIn, struct{}]("/x/{id}").Do(t.Context(), cSlow, failValIn{ID: "1", invalid: true}); err == nil {
		t.Fatal("expected slow input validation err")
	}
	if _, err := GET[dynQueryIn, struct{}]("/x/{id}").Do(t.Context(), cSlow, dynQueryIn{ID: ".."}); err == nil {
		t.Fatal("expected slow Expand err")
	}
	if _, err := POST[failBodyWrap, struct{}]("/x").Do(t.Context(), cSlow, failBodyWrap{Body: failBodyVal{true}}); err == nil {
		t.Fatal("expected slow body validation err")
	}
	if _, err := GET[struct{}, struct{}]("/%zz").Do(t.Context(), cSlow, struct{}{}); err == nil {
		t.Fatal("expected slow ResolveRequestURL err")
	}
	_, _ = GET[struct{}, struct{}]("/ok", WithMeta(map[string]any{"k": "v"})).Do(t.Context(), cSlow, struct{}{})

	ctxStream, cancelStream := context.WithCancel(t.Context())
	streamOut, err := GET[struct{}, StreamBody]("/stream-cancel").Do(ctxStream, cSlow, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	cancelStream()
	if err := streamOut.Reader.Close(); err == nil {
		t.Fatal("expected stream closeErr")
	}

	// decodeResponse direct with *[]byte, *string, large >4KB JSON streaming handoff, JSON over maxBytes < 4096, and zero-progress JSON reader.
	var rawBytes []byte
	if err := cSlow.decodeResponse(io.NopCloser(strings.NewReader("abc")), 3, "application/octet-stream", nil, &rawBytes); err != nil || string(rawBytes) != "abc" {
		t.Fatalf("decodeResponse []byte = %q, %v", rawBytes, err)
	}
	var rawStr string
	if err := cSlow.decodeResponse(io.NopCloser(strings.NewReader("xyz")), 3, "text/plain", nil, &rawStr); err != nil || rawStr != "xyz" {
		t.Fatalf("decodeResponse string = %q, %v", rawStr, err)
	}
	largeVal := strings.Repeat("a", 5000)
	var largeOut struct {
		Value string `json:"value"`
	}
	largeBody := `{"value":"` + largeVal + `"}`
	if err := cSlow.decodeResponse(io.NopCloser(strings.NewReader(largeBody)), int64(len(largeBody)), "application/json", nil, &largeOut); err != nil || largeOut.Value != largeVal {
		t.Fatalf("decodeResponse >4KB JSON = len(%d), %v", len(largeOut.Value), err)
	}
	cTiny := NewClient(WithEndpoints("http://tiny.test"), WithMaxResponseBytes(4), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"value":"toolong"}`))}, nil
	})))
	if _, err := GET[struct{}, jsonOut]("/").Do(t.Context(), cTiny, struct{}{}); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("expected ErrBodyTooLarge, got %v", err)
	}
	cZero := NewClient(WithEndpoints("http://zero.test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(edgeReader(func([]byte) (int, error) { return 0, nil }))}, nil
	})))
	if _, err := GET[struct{}, jsonOut]("/").Do(t.Context(), cZero, struct{}{}); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("expected ErrNoProgress, got %v", err)
	}

	// callCtx Value delegates non-CallInfo context keys cleanly.
	type otherKey struct{}
	parentWithKey := context.WithValue(t.Context(), otherKey{}, "hello")
	cc := &callCtx{Context: parentWithKey, lci: lazyCallInfo{static: &callStatic{kind: "http"}}}
	fc := &fastCallCtx{Context: parentWithKey, static: &callStatic{kind: "http"}}
	if cc.Value(otherKey{}) != "hello" || fc.Value(otherKey{}) != "hello" {
		t.Fatal("callCtx/fastCallCtx failed to delegate other key")
	}
	cNilNorm := NewClient(WithEndpoints("http://nilnorm.test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200}, nil
	})))
	if b, err := GET[struct{}, []byte]("/").Do(t.Context(), cNilNorm, struct{}{}); err != nil || len(b) != 0 {
		t.Fatalf("nil Header/Body normalizeRoundTrip = %q, %v", b, err)
	}

	if h := buildHeaders(nil, nil, nil, ""); len(h) != 0 {
		t.Fatalf("buildHeaders(nil) = %v", h)
	}
	type fastBoundIn struct {
		ID   string `path:"id"`
		Hdr  string `header:"X-Hdr"`
		Body struct {
			V string `json:"v"`
		} `body:"json"`
	}
	type msgOut struct {
		Value string `json:"value"`
	}
	cFastHdr := NewClient(WithEndpoints("http://fast.test"), WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"value":"ok"}`))}, nil
	})))
	if out, err := POST[fastBoundIn, msgOut]("/u/{id}").Do(t.Context(), cFastHdr, fastBoundIn{ID: "1", Hdr: "h", Body: struct {
		V string `json:"v"`
	}{V: "x"}}); err != nil || out.Value != "ok" {
		t.Fatalf("fastBoundIn = %+v, %v", out, err)
	}
	if _, err := POST[fastBoundIn, msgOut]("/u/{id}").Do(t.Context(), cFastHdr, fastBoundIn{ID: "a/.."}); err == nil {
		t.Fatal("expected doFast ResolveRequestURL error")
	}
	canceledCtx, cancelFn := context.WithCancel(t.Context())
	cancelFn()
	if _, err := GET[struct{}, struct{}]("/").Do(canceledCtx, cFastHdr, struct{}{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled err, got %v", err)
	}
	type mpBodyIn struct {
		B MultipartBody `body:"multipart"`
	}
	if _, err := POST[mpBodyIn, struct{}]("/").Do(t.Context(), cFastHdr, mpBodyIn{}); err == nil {
		t.Fatal("expected doFast PrepareBodyMode error")
	}
	type streamIn struct {
		Body StreamBody `body:"stream"`
	}
	cStreamErr := NewClient(WithEndpoints("http://stream.test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("stream rt err")
	})))
	if _, err := POST[streamIn, struct{}]("/").Do(t.Context(), cStreamErr, streamIn{Body: StreamBody{Reader: io.NopCloser(strings.NewReader("x"))}}); err == nil {
		t.Fatal("expected doStreamFast error")
	}
	cSlow500 := NewClient(WithEndpoints("http://slow500.test"), WithTransport(RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 500, Header: http.Header{}, Body: io.NopCloser(edgeReader(func([]byte) (int, error) { return 0, errors.New("read500") }))}, nil
	})), WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			r.URL.RawQuery = "mw=1"
			return next.RoundTrip(r)
		})
	}))
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cSlow500, struct{}{}); err == nil {
		t.Fatal("expected non-2xx read error in doSlow")
	}
	cFastClientHdr := NewClient(WithEndpoints("http://fast.test"), WithHeaders(http.Header{"X-Client": {"1"}}), WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"value":"ok"}`))}, nil
	})))
	if out, err := POST[fastBoundIn, msgOut]("/u/{id}").Do(t.Context(), cFastClientHdr, fastBoundIn{ID: "a/b", Hdr: "h", Body: struct {
		V string `json:"v"`
	}{V: "x"}}); err != nil || out.Value != "ok" {
		t.Fatalf("fastBoundIn slash + baseHdr = %+v, %v", out, err)
	}
	if err := NewClient().decodeResponse(nil, 0, "", nil, &struct{}{}); err != nil {
		t.Fatalf("decodeResponse nil NoBody empty = %v", err)
	}
}
