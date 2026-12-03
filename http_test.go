package defgo_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
)

type message struct {
	Value string `json:"value"`
}

type validated struct {
	Value string `json:"value"`
}

func (v validated) Validate() error {
	if v.Value == "" {
		return errors.New("value required")
	}
	return nil
}

type trackedBody struct {
	reader io.Reader
	read   int
	closed bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, e := b.reader.Read(p)
	b.read += n
	return n, e
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

func rawResponse(status int, ct, body string) *http.Response {
	return &http.Response{
		StatusCode:    status,
		Header:        http.Header{"Content-Type": {ct}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
	}
}

func stubClient(fn RoundTripperFunc, opts ...ClientOption) *Client {
	return NewClient(append([]ClientOption{WithEndpoints("http://example.test/api"), WithTransport(fn)}, opts...)...)
}

func readTest(r io.Reader) string {
	var b bytes.Buffer
	_, _ = io.Copy(&b, r)
	return b.String()
}

func TestMediaTypeDrainAndHTTPError(t *testing.T) {
	body := &trackedBody{reader: strings.NewReader(strings.Repeat("x", 1<<20))}
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/html"}}, Body: body, ContentLength: 1 << 20}, nil
	})
	op := GET[struct{}, message]("/item", WithMeta(map[string]any{"name": "html"}))
	var meta ResponseMeta
	_, err := op.Do(t.Context(), c, struct{}{}, WithResponseMeta(&meta))
	if !errors.Is(err, ErrInvalidMediaType) {
		t.Fatalf("expected ErrInvalidMediaType, got %v", err)
	}
	if body.read > 4096 || !body.closed || body.read == 0 {
		t.Fatalf("read=%d closed=%v", body.read, body.closed)
	}
	if meta.Status != 200 || meta.URL != "http://example.test/api/item" || meta.CorrelationID == "" || meta.Attempt != 1 {
		t.Fatalf("meta=%+v", meta)
	}

	errBody := &trackedBody{reader: strings.NewReader(`{"value":"denied"}`)}
	cErr := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 502, Header: http.Header{"Content-Type": {"application/json"}}, Body: errBody, ContentLength: 18}, nil
	})
	_, err = op.Do(t.Context(), cErr, struct{}{}, WithResponseMeta(&meta))
	httpErr, ok := errors.AsType[*HTTPError](err)
	if !ok || httpErr.StatusCode != 502 || !errBody.closed || httpErr.CorrelationID == "" || httpErr.Attempt != 1 || httpErr.URL != "http://example.test/api/item" {
		t.Fatalf("httpErr=%+v err=%v", httpErr, err)
	}
}

func TestKeepAliveEmptyResponse(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat("x", 1024))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	c := NewClient(WithEndpoints(server.URL), WithTransport(transport))
	op := GET[struct{}, struct{}]("/")
	for range 3 {
		if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	if connections.Load() != 1 {
		t.Fatalf("connections=%d, want 1 kept alive", connections.Load())
	}
}

func TestDescriptorsAndConstructors(t *testing.T) {
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	metaOpt := WithMeta(map[string]any{"k": "v"})
	for _, op := range []*Request[struct{}, struct{}]{
		GET[struct{}, struct{}]("/", metaOpt, nil),
		HEAD[struct{}, struct{}]("/"),
		POST[struct{}, struct{}]("/"),
		PUT[struct{}, struct{}]("/"),
		PATCH[struct{}, struct{}]("/"),
		DELETE[struct{}, struct{}]("/"),
		Define[struct{}, struct{}]("options", "/"),
	} {
		if _, err := c.Do(t.Context(), op, struct{}{}); err != nil {
			t.Fatal(err)
		}
		if op.Path() != "/" || op.Method() == "" {
			t.Fatal("descriptor identity missing")
		}
		_ = op.Meta()
	}
	if _, err := NewRequest[struct{}, struct{}]("get", "/", WithMeta(nil), WithMeta(map[string]any{"a": 1}), WithMeta(map[string]any{"b": 2})); err != nil {
		t.Fatal(err)
	}
	for _, fn := range []func(){
		func() { _ = GET[struct{}, struct{}]("/../x") },
		func() { _ = Define[struct{}, struct{}]("bad method", "/") },
		func() { _ = GET[int, struct{}]("/") },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			fn()
		}()
	}
	for _, method := range []string{"GET", "HEAD"} {
		if _, err := NewRequest[struct {
			Body string `body:"raw"`
		}, struct{}](method, "/"); err == nil || !strings.Contains(err.Error(), "cannot have a body") {
			t.Fatalf("%s expected body error, got %v", method, err)
		}
	}
}

func TestInvalidRequestInputs(t *testing.T) {
	c := stubClient(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected transport")
		return nil, nil
	})
	good := GET[struct{}, struct{}]("/")
	if _, err := good.Do(nil, c, struct{}{}); err == nil {
		t.Fatal("expected nil context error")
	}
	if _, err := good.Do(t.Context(), nil, struct{}{}); err == nil {
		t.Fatal("expected nil client error")
	}
	var nilOp *Request[struct{}, struct{}]
	if _, err := nilOp.Do(t.Context(), c, struct{}{}); err == nil {
		t.Fatal("expected nil request error")
	}
	if nilOp.Method() != "" || nilOp.Path() != "" || nilOp.Meta() != nil {
		t.Fatal("nil request accessors should return zero values")
	}
	var emptyReq Request[struct{}, struct{}]
	if _, err := emptyReq.Do(t.Context(), c, struct{}{}); err == nil {
		t.Fatal("expected uninitialized request error")
	}
	invalid := POST[validated, struct{}]("/")
	if _, err := invalid.Do(t.Context(), c, validated{}); err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("expected validation failed, got %v", err)
	}
	type validatedBodyIn struct {
		Body validated `body:"json"`
	}
	bodyOp := POST[validatedBodyIn, struct{}]("/")
	if _, err := bodyOp.Do(t.Context(), c, validatedBodyIn{}); err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("expected body validation failed, got %v", err)
	}
	if _, err := good.Do(t.Context(), NewClient(WithEndpoints("bad://endpoint")), struct{}{}); err == nil {
		t.Fatal("expected invalid endpoint error")
	}
	if _, err := good.Do(t.Context(), NewClient(), struct{}{}); err == nil {
		t.Fatal("expected missing endpoint error")
	}
}

func TestBodyFormatsAndStreamingOwnership(t *testing.T) {
	checkBody := func(name, want, ct string, run func(*Client) (string, error)) {
		t.Run(name, func(t *testing.T) {
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				var body string
				if r.Body != nil {
					defer r.Body.Close()
					body = readTest(r.Body)
				}
				if body != want || !strings.HasPrefix(r.Header.Get("Content-Type"), ct) {
					t.Fatalf("body=%q header=%s", body, r.Header)
				}
				return rawResponse(200, "text/plain", "done"), nil
			})
			out, err := run(c)
			if out != "done" || err != nil {
				t.Fatal(out, err)
			}
		})
	}
	checkBody("nil", "", "", func(c *Client) (string, error) {
		return POST[struct{}, string]("/").Do(t.Context(), c, struct{}{})
	})
	checkBody("string", "hi", "text/plain", func(c *Client) (string, error) {
		type in struct {
			Body string `body:"raw"`
		}
		return POST[in, string]("/").Do(t.Context(), c, in{"hi"})
	})
	checkBody("bytes", "bin", "application/octet-stream", func(c *Client) (string, error) {
		type in struct {
			Body []byte `body:"raw"`
		}
		return POST[in, string]("/").Do(t.Context(), c, in{[]byte("bin")})
	})
	checkBody("form", "a=b+c", "application/x-www-form-urlencoded", func(c *Client) (string, error) {
		type in struct {
			Body url.Values `body:"form"`
		}
		return POST[in, string]("/").Do(t.Context(), c, in{url.Values{"a": {"b c"}}})
	})
	checkBody("form-struct", "grant_type=client_credentials", "application/x-www-form-urlencoded", func(c *Client) (string, error) {
		type formBody struct {
			GrantType string `form:"grant_type"`
		}
		type in struct {
			Body formBody `body:"form"`
		}
		return POST[in, string]("/").Do(t.Context(), c, in{formBody{GrantType: "client_credentials"}})
	})
	checkBody("stream", "stream", "custom/type", func(c *Client) (string, error) {
		type in struct {
			Body StreamBody `body:"stream"`
		}
		return POST[in, string]("/").Do(t.Context(), c, in{StreamBody{Reader: io.NopCloser(strings.NewReader("stream")), ContentType: "custom/type", ContentLength: 6}})
	})
	checkBody("json", `{"value":"ok"}`, "application/json", func(c *Client) (string, error) {
		type in struct {
			Body message `body:"json"`
		}
		return POST[in, string]("/").Do(t.Context(), c, in{message{Value: "ok"}})
	})

	var builds int
	type multipartIn struct {
		Body MultipartBody `body:"multipart"`
	}
	multipartOp := POST[multipartIn, []byte]("/")
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if err := r.ParseMultipartForm(1024); err != nil {
			t.Fatal(err)
		}
		if r.FormValue("name") != "value" {
			t.Fatal(r.Form)
		}
		return rawResponse(200, "application/octet-stream", "bytes"), nil
	})
	out, err := multipartOp.Do(t.Context(), c, multipartIn{Body: MultipartBody{Build: func(w *multipart.Writer) error {
		builds++
		return w.WriteField("name", "value")
	}}})
	if err != nil || string(out) != "bytes" || builds != 1 {
		t.Fatal(out, err, builds)
	}

	type uploadFields struct {
		File []byte `json:"file"`
		Note string `json:"note"`
	}
	type uploadIn struct {
		Body uploadFields `body:"multipart"`
	}
	uploadC := stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if err := r.ParseMultipartForm(1024); err != nil {
			t.Fatal(err)
		}
		if r.FormValue("note") != "hello" {
			t.Fatal(r.Form)
		}
		file, _, err := r.FormFile("file")
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if readTest(file) != "raw-file" {
			t.Fatal("unexpected file content")
		}
		return rawResponse(204, "", ""), nil
	})
	if _, err := POST[uploadIn, struct{}]("/").Do(t.Context(), uploadC, uploadIn{uploadFields{File: []byte("raw-file"), Note: "hello"}}); err != nil {
		t.Fatal(err)
	}

	tracked := &trackedBody{reader: strings.NewReader("stream")}
	var rawCtx context.Context
	c = stubClient(func(r *http.Request) (*http.Response, error) {
		rawCtx = r.Context()
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: tracked, ContentLength: 6}, nil
	}, WithRetry(RetryOptions{AttemptTimeout: time.Second}))
	stream, err := GET[struct{}, StreamBody]("/").Do(t.Context(), c, struct{}{})
	if err != nil || tracked.closed || rawCtx.Err() != nil {
		t.Fatal(err, tracked.closed, rawCtx.Err())
	}
	if readTest(stream.Reader) != "stream" {
		t.Fatal("stream data")
	}
	_ = stream.Reader.Close()
	if !tracked.closed || rawCtx.Err() == nil {
		t.Fatal("stream close did not release resources")
	}
}

func TestHTTPErrorDecodeAndStrictJSON(t *testing.T) {
	op := GET[struct{}, message]("/")
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(422, "application/problem+json", `{"value":"invalid"}`), nil
	})
	_, err := op.Do(t.Context(), c, struct{}{})
	wrapped := fmt.Errorf("wrap: %w", err)
	httpErr, ok := errors.AsType[*HTTPError](wrapped)
	if !ok || httpErr.StatusCode != 422 || httpErr.URL == "" {
		t.Fatal(httpErr, ok)
	}
	var decoded message
	if err := httpErr.DecodeJSON(&decoded); err != nil || decoded.Value != "invalid" {
		t.Fatal(decoded, err)
	}

	c = stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":""}`), nil
	})
	if _, err = GET[struct{}, validated]("/").Do(t.Context(), c, struct{}{}); err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatal(err)
	}

	type payload struct {
		Name   *string `json:"name,omitzero"`
		Change *string `json:"change,omitzero"`
		Absent *string `json:"absent,omitzero"`
	}
	c = stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		data := readTest(r.Body)
		if strings.Contains(data, "absent") {
			t.Fatal(data)
		}
		return rawResponse(200, "application/json", data), nil
	}, WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	patchOp := PATCH[payload, payload]("/")
	res, err := c.Do(t.Context(), patchOp, payload{Name: new("name"), Change: new("")})
	if err != nil || *res.Name != "name" || *res.Change != "" || res.Absent != nil {
		t.Fatal(res, err)
	}
	strict := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"unknown":1}`), nil
	}, WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	if _, err = op.Do(t.Context(), strict, struct{}{}); err == nil {
		t.Fatal("expected strict JSON unknown field error")
	}
}

type failingReader struct{ sent bool }

func (r *failingReader) Read(p []byte) (int, error) {
	if r.sent {
		return 0, errors.New("broken socket")
	}
	r.sent = true
	return copy(p, `{"value":`), nil
}
func (*failingReader) Close() error { return nil }

func TestDecodeFailuresAndObservers(t *testing.T) {
	cases := []struct {
		name, body    string
		length, limit int64
		wantLimit     bool
	}{
		{"limit", `{"value":"too long"}`, 0, 4, true},
		{"truncated", `{"value":`, 100, 1024, false},
		{"syntax", `{"value":`, 0, 1024, false},
		{"empty", "", 0, 1024, false},
		{"semantic", `{"value":123}`, 0, 1024, false},
	}
	op := GET[struct{}, message]("/")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := stubClient(func(*http.Request) (*http.Response, error) {
				r := rawResponse(200, "application/json", tc.body)
				r.ContentLength = tc.length
				return r, nil
			}, WithMaxResponseBytes(tc.limit))
			_, err := op.Do(t.Context(), c, struct{}{})
			if err == nil || errors.Is(err, ErrBodyTooLarge) != tc.wantLimit {
				t.Fatalf("wantLimit=%v err=%v", tc.wantLimit, err)
			}
		})
	}

	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: &failingReader{}}, nil
	})
	if _, err := op.Do(t.Context(), c, struct{}{}); err == nil || !strings.Contains(err.Error(), "broken socket") {
		t.Fatal(err)
	}

	c = stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	var loaded int64
	_, err := op.Do(t.Context(), c, struct{}{}, WithDownloadProgress(func(n, total int64) {
		loaded = n
		if total != 14 {
			t.Errorf("total=%d", total)
		}
	}))
	if err != nil || loaded != 14 {
		t.Fatal(loaded, err)
	}
	if _, err = op.Do(t.Context(), c, struct{}{}, WithDownloadProgress(func(int64, int64) { panic("observer") })); err == nil || !strings.Contains(err.Error(), "observer") {
		t.Fatal(err)
	}

	type rawBodyIn struct {
		Body string `body:"raw"`
	}
	upload := POST[rawBodyIn, struct{}]("/")
	c = stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		_, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			return nil, err
		}
		return rawResponse(200, "", ""), nil
	})
	loaded = 0
	_, err = upload.Do(t.Context(), c, rawBodyIn{"payload"}, WithUploadProgress(func(n, total int64) {
		loaded = n
		if total != 7 {
			t.Errorf("total=%d", total)
		}
	}))
	if err != nil || loaded != 7 {
		t.Fatal(loaded, err)
	}
	if _, err = upload.Do(t.Context(), c, rawBodyIn{"payload"}, WithUploadProgress(func(int64, int64) { panic("upload") })); err == nil || !strings.Contains(err.Error(), "upload") {
		t.Fatal(err)
	}
}

func TestMiddlewareLayerOrderingAndShortCircuit(t *testing.T) {
	var order []string
	recordMW := func(name string) Middleware {
		return func(next http.RoundTripper) http.RoundTripper {
			return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				order = append(order, name+" in")
				resp, err := next.RoundTrip(r)
				order = append(order, name+" out")
				return resp, err
			})
		}
	}
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if got := readTest(r.Body); got != "changed" {
			t.Fatal(got)
		}
		order = append(order, "transport")
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	}, WithMiddleware(recordMW("outer")), WithAttemptMiddleware(recordMW("attempt"), func(next http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			r2 := r.Clone(r.Context())
			_ = r.Body.Close()
			r2.Body = io.NopCloser(strings.NewReader("changed"))
			r2.ContentLength = 7
			return next.RoundTrip(r2)
		})
	}))
	type oldBodyIn struct {
		Body string `body:"raw"`
	}
	op := POST[oldBodyIn, message]("/")
	if _, err := op.Do(t.Context(), c, oldBodyIn{"old"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{"outer in", "attempt in", "transport", "attempt out", "outer out"}) {
		t.Fatal(order)
	}

	var picks int
	shortC := NewClient(
		WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
			picks++
			return balancer.PickResult{Endpoint: "http://mock"}, nil
		})),
		WithMiddleware(func(http.RoundTripper) http.RoundTripper {
			return RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				return rawResponse(200, "application/json", `{"value":"mock"}`), nil
			})
		}),
	)
	var meta ResponseMeta
	out, err := op.Do(t.Context(), shortC, oldBodyIn{"old"}, WithResponseMeta(&meta))
	if err != nil || out.Value != "mock" || picks != 0 || meta.Attempt != 1 {
		t.Fatalf("out=%+v meta=%+v err=%v picks=%d", out, meta, err, picks)
	}
}

func TestRetryFailoverBudgetAndRetryAfter(t *testing.T) {
	op := GET[struct{}, message]("/")
	var calls, outerCalls int
	var ids []string
	c := NewClient(
		WithEndpoints("http://one", "http://two"),
		WithRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1}),
		WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				outerCalls++
				return next.RoundTrip(r)
			})
		}),
		WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				info, _ := CallInfoFromContext(r.Context())
				ids = append(ids, info.CorrelationID)
				return next.RoundTrip(r)
			})
		}),
		WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.URL.Host == "one" {
				return rawResponse(503, "application/json", `{"value":"retry"}`), nil
			}
			return rawResponse(200, "application/json", `{"value":"ok"}`), nil
		})),
	)
	var meta ResponseMeta
	out, err := op.Do(t.Context(), c, struct{}{}, WithResponseMeta(&meta))
	if err != nil || out.Value != "ok" || calls != 2 || outerCalls != 1 || meta.Endpoint != "http://two" || ids[0] != ids[1] {
		t.Fatal(out, meta, err, calls, outerCalls, ids)
	}

	for _, value := range []string{"0", "61"} {
		t.Run("RetryAfter"+value, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				c := stubClient(func(*http.Request) (*http.Response, error) {
					calls++
					if calls == 2 {
						return rawResponse(200, "application/json", `{"value":"ok"}`), nil
					}
					r := rawResponse(429, "application/json", `{"value":"busy"}`)
					r.Header.Set("Retry-After", value)
					return r, nil
				}, WithRetry(RetryOptions{
					BaseDelay: time.Nanosecond, Jitter: -1, MaxRetryAfter: time.Minute,
					Budget: &RetryBudgetOptions{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second},
				}))
				_, err := op.Do(t.Context(), c, struct{}{})
				if value == "0" {
					if err != nil || calls != 2 {
						t.Fatal(err, calls)
					}
					_, err = op.Do(t.Context(), c, struct{}{})
					if httpErr, ok := errors.AsType[*HTTPError](err); !ok || httpErr.StatusCode != 429 || calls != 3 {
						t.Fatalf("exhausted budget: err=%v calls=%d, want HTTP 429 after 3 calls", err, calls)
					}
				} else if _, ok := errors.AsType[*HTTPError](err); !ok || calls != 1 {
					t.Fatal(err, calls)
				}
			})
		})
	}
}

func TestAttemptLifecycleAndCancellation(t *testing.T) {
	op := GET[struct{}, struct{}]("/")
	for _, mode := range []string{"attempt", "deadline", "cancel", "observer", "incomplete"} {
		t.Run(mode, func(t *testing.T) {
			var events []string
			var reports []balancer.DoneInfo
			b := balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
				events = append(events, "pick")
				return balancer.PickResult{
					Endpoint: "http://example.test/api",
					Start:    func() { events = append(events, "start") },
					End:      func(d balancer.DoneInfo) { events = append(events, "end"); reports = append(reports, d) },
					Done:     func(balancer.DoneInfo) { events = append(events, "done") },
				}, nil
			})
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "deadline" {
				var stop context.CancelFunc
				parent, stop = context.WithTimeout(t.Context(), 10*time.Millisecond)
				defer stop()
			}
			attempts := 0
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				attempts++
				if mode == "cancel" {
					cancel()
				}
				if mode == "observer" {
					return rawResponse(200, "text/plain", "x"), nil
				}
				if mode == "incomplete" {
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/plain"}}, Body: &failingReader{}}, nil
				}
				<-r.Context().Done()
				return nil, r.Context().Err()
			}, WithBalancer(b), WithRetry(RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, AttemptTimeout: 20 * time.Millisecond, Jitter: -1}))
			var err error
			switch mode {
			case "observer":
				_, err = GET[struct{}, string]("/").Do(parent, c, struct{}{}, WithDownloadProgress(func(int64, int64) { panic("observer") }))
			case "incomplete":
				_, err = GET[struct{}, string]("/").Do(parent, c, struct{}{})
			default:
				_, err = op.Do(parent, c, struct{}{})
			}
			if err == nil || len(events) != 4*attempts {
				t.Fatal(err, events, attempts)
			}
			for i := range attempts {
				if !slices.Equal(events[i*4:i*4+4], []string{"pick", "start", "end", "done"}) {
					t.Fatal(events)
				}
			}
			for _, d := range reports {
				if mode == "attempt" && (!d.Attempted || d.Code != balancer.PickFaultTimeout) {
					t.Fatal(d)
				} else if mode == "incomplete" && d.Code != balancer.PickFaultUnreachable {
					t.Fatal(d)
				} else if (mode == "observer" || mode == "cancel" || mode == "deadline") && d.Attempted {
					t.Fatal(d)
				}
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := op.Do(ctx, NewClient(), struct{}{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestP2COutlierIntegration(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	b := balancer.NewP2C(&balancer.P2COptions{
		PendingOnly: true,
		Outlier:     &balancer.OutlierOptions{ConsecutiveFailures: 1, BaseEjectionTime: time.Hour, JitterRatio: -1},
	})
	var failed atomic.Int64
	var failedEndpoint string
	c := NewClient(
		WithEndpoints("http://bad", "http://good"),
		WithBalancer(b),
		WithRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1}),
		WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if failedEndpoint == "" {
				failedEndpoint = r.URL.Host
			}
			if r.URL.Host == failedEndpoint {
				failed.Add(1)
				return rawResponse(503, "application/json", `{}`), nil
			}
			return rawResponse(200, "application/json", `{"value":"ok"}`), nil
		})),
	)
	op := GET[struct{}, message]("/")
	for range 10 {
		if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if failed.Load() != 1 {
		t.Fatal("outlier failed count", failed.Load())
	}
}

func TestRefreshingBearerIntegration(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	var token atomic.Value
	token.Store("old")
	var refreshes atomic.Int64
	var arrivals atomic.Int64
	ready := make(chan struct{})
	mw := middleware.RefreshingBearer(
		middleware.WithTokenReader(func() string { return token.Load().(string) }),
		middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
			refreshes.Add(1)
			token.Store("new")
			return "new", nil
		}),
	)
	var bodiesMu sync.Mutex
	var bodies []*trackedBody
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		status := 200
		if r.Header.Get("Authorization") == "Bearer old" {
			if arrivals.Add(1) == 32 {
				close(ready)
			}
			<-ready
			status = 401
		}
		body := &trackedBody{reader: strings.NewReader(`{"value":"ok"}`)}
		bodiesMu.Lock()
		bodies = append(bodies, body)
		bodiesMu.Unlock()
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: body}, nil
	}, WithMiddleware(mw))
	op := GET[struct{}, message]("/")
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if refreshes.Load() != 1 || len(bodies) != 64 {
		t.Fatal(refreshes.Load(), len(bodies))
	}
	for _, b := range bodies {
		if !b.closed {
			t.Fatal("unclosed response")
		}
	}
}

func TestAdditionalEdgeCoverage(t *testing.T) {
	// Middleware rejecting result after receiving response still closes StreamBody.
	body := &trackedBody{reader: strings.NewReader("stream")}
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body}, nil
	}, WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(r)
			if err != nil {
				return nil, err
			}
			return resp, errors.New("middleware rejected")
		})
	}))
	out, err := GET[struct{}, StreamBody]("/").Do(t.Context(), c, struct{}{})
	if err == nil || !body.closed || out.Reader != nil {
		t.Fatal(err, body.closed)
	}

	// Middleware returning nil resp and nil error.
	cNil := stubClient(nil, WithMiddleware(func(http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	}))
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cNil, struct{}{}); err == nil {
		t.Fatal("expected nil response error")
	}

	// Non-2xx read error (body too large) triggers finalizeAfterRead.
	bigErr := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(500, "text/plain", "toolargebody"), nil
	}, WithMaxResponseBytes(4))
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), bigErr, struct{}{}); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("expected ErrBodyTooLarge, got %v", err)
	}

	// Middleware replacing Body with nil while leaving GetBody intact.
	cGetBodyOnly := stubClient(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return rawResponse(204, "", ""), nil
	}, WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			r2 := r.Clone(r.Context())
			if r2.Body != nil {
				_ = r2.Body.Close()
			}
			r2.Body = nil
			return next.RoundTrip(r2)
		})
	}))
	if _, err := POST[struct {
		Body string `body:"raw"`
	}, struct{}]("/").Do(t.Context(), cGetBodyOnly, struct {
		Body string `body:"raw"`
	}{"x"}); err != nil {
		t.Fatal(err)
	}

	// Response with nil Header and nil Body handled safely, and empty wire.ExtractClient on nil.
	cNilFields := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 204}, nil
	}, WithMiddleware(func(http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: nil, Body: nil}, nil
		})
	}))
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cNilFields, struct{}{}); err != nil {
		t.Fatal(err)
	}

	// Middleware returning resp with error still finalizes attemptFinalizer safely.
	cRespErr := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "", ""), nil
	}, WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
		return RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(r)
			if err != nil {
				return nil, err
			}
			return resp, errors.New("boom")
		})
	}))
	if _, err := GET[struct{}, struct{}]("/").Do(t.Context(), cRespErr, struct{}{}); err == nil {
		t.Fatal("expected error")
	}

	// Retry sharing client budget via WithCallRetry.
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		cBudget := stubClient(func(*http.Request) (*http.Response, error) {
			calls++
			return rawResponse(503, "", ""), nil
		}, WithRetry(RetryOptions{Budget: &RetryBudgetOptions{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second}}))
		for range 2 {
			_, err := GET[struct{}, struct{}]("/").Do(t.Context(), cBudget, struct{}{}, WithCallRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1}))
			if _, ok := errors.AsType[*HTTPError](err); !ok {
				t.Fatal(err)
			}
		}
		if calls != 3 {
			t.Fatalf("calls=%d, want 3", calls)
		}
	})

	// Auto-compiled struct tag request end-to-end.
	type autoIn struct {
		ID string `path:"id"`
		Q  string `query:"q"`
	}
	cAuto := stubClient(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/api/orders/42" || r.URL.Query().Get("q") != "hi" {
			t.Fatalf("unexpected url: %s", r.URL)
		}
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	res, err := GET[autoIn, message]("/orders/{id}").Do(t.Context(), cAuto, autoIn{ID: "42", Q: "hi"})
	if err != nil || res.Value != "ok" {
		t.Fatal(res, err)
	}
	if _, err := GET[autoIn, message]("/orders/{id}").Do(t.Context(), cAuto, autoIn{}); err == nil {
		t.Fatal("expected missing path parameter error")
	}

	// Output struct pointer Validator + transport call override.
	cVal := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":""}`), nil
	})
	if _, err := GET[struct{}, *validated]("/").Do(t.Context(), cVal, struct{}{}); err == nil {
		t.Fatal("expected pointer output validation failure")
	}
	alt := defgotest.TextResponse(200, "alt")
	gotText, err := GET[struct{}, string]("/").Do(t.Context(), cVal, struct{}{}, WithCallTransport(alt), WithCallHeaders(http.Header{"X": {"1"}}))
	if err != nil || gotText != "alt" {
		t.Fatal(gotText, err)
	}
}

func BenchmarkDirectGET(b *testing.B) {
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	op := GET[struct{}, message]("/")
	for b.Loop() {
		if _, err := op.Do(b.Context(), c, struct{}{}); err != nil {
			b.Fatal(err)
		}
	}
}
