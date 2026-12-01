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
	"time"

	. "github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/internal/testutil"
	"github.com/defjs/defgo/middleware"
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

func (b *trackedBody) Read(p []byte) (int, error) { n, e := b.reader.Read(p); b.read += n; return n, e }
func (b *trackedBody) Close() error               { b.closed = true; return nil }
func rawResponse(status int, ct, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {ct}}, Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body))}
}
func stubClient(fn RoundTripperFunc, opts ...ClientOption) *Client {
	return NewClient(append([]ClientOption{WithEndpoint("http://example.test/api"), WithTransportFunc(fn)}, opts...)...)
}
func requireCode(t *testing.T, err error, want FaultCode) {
	t.Helper()
	if CodeOf(err) != want {
		t.Fatalf("code=%s want=%s err=%v", CodeOf(err), want, err)
	}
}
func readTest(r io.Reader) string { var b bytes.Buffer; _, _ = io.Copy(&b, r); return b.String() }

func TestDirectMediaTypeBoundedDrain(t *testing.T) {
	body := &trackedBody{reader: strings.NewReader(strings.Repeat("x", 1<<20))}
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 502, Header: http.Header{"Content-Type": {"text/html"}}, Body: body, ContentLength: 1 << 20}, nil
	})
	op := GET0[message, message]("html", QuerySpec0[message, message]{Path: "/item"})
	var meta ResponseMeta
	_, got, err := op.DoMeta(t.Context(), c, WithResponseMeta(&meta))
	requireCode(t, err, FaultResMediaTypeInvalid)
	if body.read > 4096 || !body.closed || body.read == 0 {
		t.Fatalf("read=%d closed=%v", body.read, body.closed)
	}
	f, ok := AsFault(err)
	if !ok || f.Status != 502 || meta.Status != 502 || got.URL != "http://example.test/api/item" || f.CorrelationID == "" || f.Attempt != 1 {
		t.Fatalf("meta=%+v fault=%+v", meta, f)
	}
}
func TestNoBodyKeepAlive(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, strings.Repeat("x", 1024)) }))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	c := NewClient(WithEndpoint(server.URL), WithTransport(transport))
	op := GET0[NoBody, NoBody]("drain", QuerySpec0[NoBody, NoBody]{Path: "/"})
	for range 3 {
		if _, err := op.Do(t.Context(), c); err != nil {
			t.Fatal(err)
		}
	}
	if connections.Load() != 1 {
		t.Fatalf("connections=%d", connections.Load())
	}
}
func TestDescriptorsAndClientMethods(t *testing.T) {
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		if r.Method == "HEAD" {
			return rawResponse(200, "", ""), nil
		}
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	op := GET[int, message, message]("get", QuerySpec[int, message, message]{Path: "/:id", Meta: map[string]any{"tag": "get"}, Builder: func(in int) (QueryPlacement, error) {
		return QueryPlacement{Path: map[string]string{"id": fmt.Sprint(in)}, Query: url.Values{"x": {"1"}}}, nil
	}})
	if out, err := op.Do(t.Context(), c, 3); err != nil || out.Value != "ok" {
		t.Fatal(out, err)
	}
	if _, m, e := op.DoMeta(t.Context(), c, 3); e != nil || !strings.HasSuffix(m.URL, "/3?x=1") {
		t.Fatal(m, e)
	}
	if _, e := c.Do(t.Context(), op, 3); e != nil {
		t.Fatal(e)
	}
	if _, _, e := c.DoMeta(t.Context(), op, 3); e != nil {
		t.Fatal(e)
	}
	if op.Name() != "get" || op.Method() != "GET" || op.Path() != "/:id" {
		t.Fatal("descriptor identity")
	}
	m := op.Meta()
	m["tag"] = "bad"
	if op.Meta()["tag"] != "get" {
		t.Fatal("meta aliases")
	}
	q := QuerySpec0[NoBody, NoBody]{Path: "/"}
	b := BodySpec0[NoBody, NoBody]{Path: "/"}
	for _, op := range []*Request0[NoBody, NoBody]{GET0("get0", q), HEAD0("head0", q), POST0("post0", b), PUT0("put0", b), PATCH0("patch0", b), DELETE0("delete0", b)} {
		if _, err := c.Do0(t.Context(), op); err != nil {
			t.Fatal(err)
		}
		if _, meta, err := c.DoMeta0(t.Context(), op); err != nil || meta.Status != 200 {
			t.Fatal(meta, err)
		}
		if op.Name() == "" || op.Path() != "/" || op.Method() == "" {
			t.Fatal("zero descriptor identity")
		}
		_ = op.Meta()
	}
	query := QuerySpec[int, NoBody, NoBody]{Path: "/"}
	body := BodySpec[int, NoBody, NoBody]{Path: "/"}
	for _, op := range []*Request[int, NoBody, NoBody]{HEAD("h", query), POST("p", body), PUT("u", body), PATCH("p", body), DELETE("d", body)} {
		if _, err := op.Do(t.Context(), c, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, method := range []string{"GET", "HEAD"} {
		op := DefineRequest[int, NoBody, NoBody]("bad", method, "/", func(int) (BodyPlacement, error) { return BodyPlacement{Body: NoBody{}}, nil })
		_, e := op.Do(t.Context(), c, 0)
		requireCode(t, e, FaultReqBuildFailed)
	}
}
func TestInvalidRequestInputs(t *testing.T) {
	c := stubClient(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected transport"); return nil, nil })
	good := GET0[NoBody, NoBody]("good", QuerySpec0[NoBody, NoBody]{Path: "/"})
	_, err := good.Do(nil, c)
	requireCode(t, err, FaultReqBuildFailed)
	_, err = good.Do(t.Context(), nil)
	requireCode(t, err, FaultReqBuildFailed)
	var nilOp *Request0[NoBody, NoBody]
	_, err = nilOp.Do(t.Context(), c)
	requireCode(t, err, FaultReqBuildFailed)
	var nilRequest *Request[int, NoBody, NoBody]
	_, err = c.Do(t.Context(), nilRequest, 0)
	requireCode(t, err, FaultReqBuildFailed)
	_, err = GET0[NoBody, NoBody]("bad", QuerySpec0[NoBody, NoBody]{Path: "/../x"}).Do(t.Context(), c)
	requireCode(t, err, FaultReqBuildFailed)
	_, err = GET0[NoBody, NoBody]("bad", QuerySpec0[NoBody, NoBody]{Path: "/:id"}).Do(t.Context(), c)
	requireCode(t, err, FaultReqBuildFailed)
	invalid := GET[validated, NoBody, NoBody]("validate", QuerySpec[validated, NoBody, NoBody]{Path: "/"})
	_, err = invalid.Do(t.Context(), c, validated{})
	requireCode(t, err, FaultReqInputInvalid)
	body := POST0[NoBody, NoBody]("validate", BodySpec0[NoBody, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: validated{}}, nil }})
	_, err = body.Do(t.Context(), c)
	requireCode(t, err, FaultReqInputInvalid)
	_, err = good.Do(t.Context(), NewClient(WithEndpoint("bad://endpoint")))
	requireCode(t, err, FaultReqBuildFailed)
	_, err = good.Do(t.Context(), NewClient())
	requireCode(t, err, FaultNetUnreachable)
}
func TestBodyFormatsAndStreamingOwnership(t *testing.T) {
	cases := []struct {
		name     string
		body     any
		want, ct string
	}{
		{"nil", nil, "", ""}, {"none", NoBody{}, "", ""}, {"text", Text("hi"), "hi", "text/plain"}, {"string", "hi", "hi", "text/plain"},
		{"bytes", Bytes("bin"), "bin", "application/octet-stream"}, {"slice", []byte("bin"), "bin", "application/octet-stream"},
		{"form", url.Values{"a": {"b c"}}, "a=b+c", "application/x-www-form-urlencoded"},
		{"stream", StreamBody{Reader: io.NopCloser(strings.NewReader("stream")), ContentType: "custom/type", ContentLength: 6}, "stream", "custom/type"},
		{"json", message{Value: "ok"}, `{"value":"ok"}`, "application/json"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				var body string
				if r.Body != nil {
					defer r.Body.Close()
					body = readTest(r.Body)
				}
				if body != tc.want || !strings.HasPrefix(r.Header.Get("Content-Type"), tc.ct) {
					t.Fatalf("body=%q header=%s", body, r.Header)
				}
				return rawResponse(200, "text/plain", "done"), nil
			})
			op := POST0[Text, Text]("body", BodySpec0[Text, Text]{Path: "/", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: tc.body}, nil }})
			out, err := op.Do(t.Context(), c)
			if out != "done" || err != nil {
				t.Fatal(out, err)
			}
		})
	}
	var builds int
	multipartOp := POST0[Bytes, NoBody]("multipart", BodySpec0[Bytes, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) {
		return BodyPlacement{Body: MultipartBody{Build: func(w *multipart.Writer) error { builds++; return w.WriteField("name", "value") }}}, nil
	}})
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
	out, err := multipartOp.Do(t.Context(), c)
	if err != nil || string(out) != "bytes" || builds != 1 {
		t.Fatal(out, err, builds)
	}
	tracked := &trackedBody{reader: strings.NewReader("stream")}
	var rawCtx context.Context
	c = stubClient(func(r *http.Request) (*http.Response, error) {
		rawCtx = r.Context()
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: tracked, ContentLength: 6}, nil
	}, WithRetry(RetryOptions{AttemptTimeout: time.Second}))
	stream, err := GET0[StreamBody, NoBody]("stream", QuerySpec0[StreamBody, NoBody]{Path: "/"}).Do(t.Context(), c)
	if err != nil || tracked.closed || rawCtx.Err() != nil {
		t.Fatal(err, tracked.closed, rawCtx.Err())
	}
	if readTest(stream.Reader) != "stream" {
		t.Fatal("stream data")
	}
	stream.Reader.Close()
	if !tracked.closed || rawCtx.Err() == nil {
		t.Fatal("stream close did not release resources")
	}
}
func TestTypedStatusAndValidation(t *testing.T) {
	op := GET0[message, message]("status", QuerySpec0[message, message]{Path: "/"})
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(422, "application/problem+json", `{"value":"invalid"}`), nil
	})
	_, err := op.Do(t.Context(), c)
	wrapped := fmt.Errorf("wrap: %w", err)
	status, ok := op.AsStatusError(wrapped)
	if !ok || status.Data.Value != "invalid" || status.Status != 422 || status.URL == "" {
		t.Fatal(status, ok)
	}
	requireCode(t, wrapped, FaultHTTPStatus)
	f, ok := AsFault(wrapped)
	if !ok || f.Status != 422 {
		t.Fatal(f, ok)
	}
	empty := GET0[NoBody, NoBody]("empty", QuerySpec0[NoBody, NoBody]{Path: "/"})
	_, err = empty.Do(t.Context(), c)
	if _, ok := empty.AsStatusError(err); !ok {
		t.Fatal(err)
	}
	c = stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":""}`), nil
	})
	_, err = GET0[validated, NoBody]("validate", QuerySpec0[validated, NoBody]{Path: "/"}).Do(t.Context(), c)
	requireCode(t, err, FaultResStructMismatch)
}
func TestPatchAndStrictJSON(t *testing.T) {
	type payload struct {
		Name   *string       `json:"name,omitzero"`
		Change Patch[string] `json:"change,omitzero"`
		Absent Patch[string] `json:"absent,omitzero"`
	}
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		data := readTest(r.Body)
		if strings.Contains(data, "absent") {
			t.Fatal(data)
		}
		return rawResponse(200, "application/json", data), nil
	}, WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	op := PATCH[payload, payload, NoBody]("patch", BodySpec[payload, payload, NoBody]{Path: "/", Builder: func(p payload) (BodyPlacement, error) { return BodyPlacement{Body: p}, nil }})
	out, err := c.Do(t.Context(), op, payload{Name: new("name"), Change: PatchNull[string]()})
	if err != nil || *out.Name != "name" || !out.Change.IsNull() || out.Absent.IsSet() {
		t.Fatal(out, err)
	}
	out, err = op.Do(t.Context(), c, payload{Change: PatchValue("new")})
	v, ok := out.Change.Value()
	if err != nil || !ok || v != "new" {
		t.Fatal(out, err)
	}
	strict := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"unknown":1}`), nil
	}, WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	_, err = GET0[message, NoBody]("strict", QuerySpec0[message, NoBody]{Path: "/"}).Do(t.Context(), strict)
	requireCode(t, err, FaultResStructMismatch)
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
		code          FaultCode
	}{
		{"limit", `{"value":"too long"}`, 0, 4, FaultCapBufferExceeded},
		{"truncated", `{"value":`, 100, 1024, FaultNetBodyIncomplete},
		{"syntax", `{"value":`, 0, 1024, FaultResDecodeFailed},
		{"empty", "", 0, 1024, FaultResDecodeFailed},
		{"semantic", `{"value":123}`, 0, 1024, FaultResStructMismatch},
	}
	op := GET0[message, NoBody]("decode", QuerySpec0[message, NoBody]{Path: "/"})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := stubClient(func(*http.Request) (*http.Response, error) {
				r := rawResponse(200, "application/json", tc.body)
				r.ContentLength = tc.length
				return r, nil
			}, WithMaxResponseBytes(tc.limit))
			_, err := op.Do(t.Context(), c)
			requireCode(t, err, tc.code)
		})
	}
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: &failingReader{}}, nil
	})
	_, err := op.Do(t.Context(), c)
	requireCode(t, err, FaultNetBodyIncomplete)
	c = stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	var loaded int64
	_, err = op.Do(t.Context(), c, WithDownloadProgress(func(n, total int64) {
		loaded = n
		if total != 14 {
			t.Errorf("total=%d", total)
		}
	}))
	if err != nil || loaded != 14 {
		t.Fatal(loaded, err)
	}
	_, err = op.Do(t.Context(), c, WithDownloadProgress(func(int64, int64) { panic("observer") }))
	requireCode(t, err, FaultExtObserverFailed)
	upload := POST0[NoBody, NoBody]("upload", BodySpec0[NoBody, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: "payload"}, nil }})
	c = stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		_, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			return nil, err
		}
		return rawResponse(200, "", ""), nil
	})
	loaded = 0
	_, err = upload.Do(t.Context(), c, WithUploadProgress(func(n, total int64) {
		loaded = n
		if total != 7 {
			t.Errorf("total=%d", total)
		}
	}))
	if err != nil || loaded != 7 {
		t.Fatal(loaded, err)
	}
	_, err = upload.Do(t.Context(), c, WithUploadProgress(func(int64, int64) { panic("upload") }))
	requireCode(t, err, FaultExtObserverFailed)
}
func TestInterceptorsAndClones(t *testing.T) {
	req := &HTTPRequest{Headers: http.Header{"X": {"v"}}, Query: url.Values{"q": {"v"}}, RawBody: []byte("raw"), Meta: map[string]any{"m": "v"}}
	clone := req.Clone()
	clone.Headers.Set("X", "z")
	clone.Query.Set("q", "z")
	clone.RawBody[0] = 'z'
	clone.Meta["m"] = "z"
	if req.Headers.Get("X") != "v" || req.Query.Get("q") != "v" || string(req.RawBody) != "raw" || req.Meta["m"] != "v" {
		t.Fatal("clone aliases")
	}
	if (*HTTPRequest)(nil).Clone() != nil || (*SSERequest)(nil).Clone() != nil || (*WSRequest)(nil).Clone() != nil {
		t.Fatal("nil clone")
	}
	s := (&SSERequest{Headers: req.Headers, Query: req.Query, Meta: req.Meta}).Clone()
	s.Headers.Set("X", "s")
	if req.Headers.Get("X") != "v" {
		t.Fatal("SSE clone")
	}
	ws := &WSRequest{Subprotocols: []string{"a"}, Headers: req.Headers, Query: req.Query, Meta: req.Meta}
	wc := ws.Clone()
	wc.Subprotocols[0] = "b"
	if ws.Subprotocols[0] != "a" {
		t.Fatal("WS clone")
	}
	h := http.Header{"X": {"v"}}
	b := []byte("x")
	mr := MakeResponse(201, h, b)
	h.Set("X", "z")
	b[0] = 'z'
	if mr.Headers.Get("X") != "v" || string(mr.Body) != "x" || MakeResponse(200, nil, nil).Headers == nil {
		t.Fatal("mock aliases")
	}
	var order []string
	interceptor := func(name string) HTTPInterceptor {
		return func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
			order = append(order, name+" in")
			resp, err := next(ctx, r)
			order = append(order, name+" out")
			return resp, err
		}
	}
	c := stubClient(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if got := readTest(r.Body); got != `{"value":"changed"}` {
			t.Fatal(got)
		}
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	}, WithInterceptors(interceptor("a"), interceptor("b"), HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
		r = r.Clone()
		r.Body = message{Value: "changed"}
		return next(ctx, r)
	})))
	op := POST0[message, NoBody]("mutate", BodySpec0[message, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: message{Value: "old"}}, nil }})
	if _, err := op.Do(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{"a in", "b in", "b out", "a out"}) {
		t.Fatal(order)
	}
	c = NewClient(WithEndpoint("http://mock"), WithInterceptors(HTTPInterceptor(func(context.Context, *HTTPRequest, HTTPNext) (*HTTPResponse, error) {
		return MakeResponse(200, http.Header{"Content-Type": {"application/json"}}, []byte(`{"value":"mock"}`)), nil
	})))
	if out, err := op.Do(t.Context(), c); err != nil || out.Value != "mock" {
		t.Fatal(out, err)
	}
	for _, item := range []Interceptor{HTTPInterceptor(func(context.Context, *HTTPRequest, HTTPNext) (*HTTPResponse, error) { panic("HTTP") }), OperationInterceptor(func(context.Context, OperationInfo, func(context.Context) error) error { panic("operation") })} {
		_, err := op.Do(t.Context(), stubClient(func(*http.Request) (*http.Response, error) { return nil, nil }, WithInterceptors(item)))
		requireCode(t, err, FaultExtInterceptorFailed)
	}
}

func TestRetryFailoverBudgetAndRetryAfter(t *testing.T) {
	op := GET0[message, message]("retry", QuerySpec0[message, message]{Path: "/"})
	var calls, operations int
	var ids []string
	c := NewClient(WithEndpoints("http://one", "http://two"), WithRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1}), WithInterceptors(OperationInterceptor(func(ctx context.Context, info OperationInfo, next func(context.Context) error) error {
		operations++
		return next(ctx)
	}), HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
		ids = append(ids, r.CorrelationID)
		return next(ctx, r)
	})), WithTransportFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host == "one" {
			return rawResponse(503, "application/json", `{"value":"retry"}`), nil
		}
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	}))
	out, meta, err := op.DoMeta(t.Context(), c)
	if err != nil || out.Value != "ok" || calls != 2 || operations != 1 || meta.Endpoint != "http://two" || ids[0] != ids[1] {
		t.Fatal(out, meta, err, calls, operations, ids)
	}
	for _, value := range []string{"0", "61"} {
		t.Run("RetryAfter"+value, func(t *testing.T) {
			calls := 0
			c := stubClient(func(*http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					r := rawResponse(429, "application/json", `{"value":"busy"}`)
					r.Header.Set("Retry-After", value)
					return r, nil
				}
				return rawResponse(200, "application/json", `{"value":"ok"}`), nil
			}, WithRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1, MaxRetryAfter: time.Minute, Budget: &balancer.RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second, Now: func() time.Duration { return 0 }}}))
			_, err := op.Do(t.Context(), c)
			if value == "0" {
				if err != nil || calls != 2 {
					t.Fatal(err, calls)
				}
				if c.RetryBudget().AllowRetry() {
					t.Fatal("budget not consumed")
				}
			} else {
				requireCode(t, err, FaultHTTPStatus)
				if calls != 1 || !c.RetryBudget().AllowRetry() {
					t.Fatal("excess retry-after consumed budget", calls)
				}
			}
		})
	}
	calls = 0
	c = stubClient(func(*http.Request) (*http.Response, error) {
		calls++
		return rawResponse(503, "application/json", `{}`), nil
	}, WithRetry(RetryOptions{MaxRetries: 10, BaseDelay: time.Nanosecond, Jitter: -1, Budget: &balancer.RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second, Now: func() time.Duration { return 0 }}}))
	_, err = op.Do(t.Context(), c)
	requireCode(t, err, FaultHTTPStatus)
	if calls != 2 {
		t.Fatal("retry cap", calls)
	}
	calls = 0
	_, err = op.Do(t.Context(), c, WithCallRetry(RetryOptions{NoRetries: true}))
	if calls != 1 {
		t.Fatal("call override", calls)
	}
	c = stubClient(func(*http.Request) (*http.Response, error) { return rawResponse(503, "application/json", `{}`), nil }, WithRetry(RetryOptions{ShouldRetry: func(RetryContext) (bool, error) { return false, errors.New("hook") }}))
	_, err = op.Do(t.Context(), c)
	requireCode(t, err, FaultExtHookFailed)
	calls = 0
	stream := PUT0[NoBody, NoBody]("stream", BodySpec0[NoBody, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) {
		return BodyPlacement{Body: StreamBody{Reader: io.NopCloser(strings.NewReader("x")), ContentLength: 1}}, nil
	}})
	c = stubClient(func(r *http.Request) (*http.Response, error) {
		calls++
		r.Body.Close()
		return rawResponse(503, "", ""), nil
	}, WithRetry(RetryOptions{BaseDelay: time.Nanosecond}))
	_, err = stream.Do(t.Context(), c)
	if calls != 1 {
		t.Fatal("stream retried", calls)
	}
}
func TestAttemptLifecycleAndCancellation(t *testing.T) {
	op := GET0[NoBody, NoBody]("timeout", QuerySpec0[NoBody, NoBody]{Path: "/"})
	for _, mode := range []string{"attempt", "cancel", "deadline", "observer", "incomplete"} {
		t.Run(mode, func(t *testing.T) {
			var events []string
			var reports []balancer.DoneInfo
			b := balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
				events = append(events, "pick")
				return balancer.PickResult{Endpoint: "http://example.test/api", Start: func() { events = append(events, "start") }, End: func(d balancer.DoneInfo) { events = append(events, "end"); reports = append(reports, d) }, Done: func(balancer.DoneInfo) { events = append(events, "done") }}, nil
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
			if mode == "observer" {
				_, err = GET0[Text, NoBody]("observer", QuerySpec0[Text, NoBody]{Path: "/"}).Do(parent, c, WithDownloadProgress(func(int64, int64) { panic("observer") }))
			} else if mode == "incomplete" {
				_, err = GET0[Text, NoBody]("incomplete", QuerySpec0[Text, NoBody]{Path: "/"}).Do(parent, c)
			} else {
				_, err = op.Do(parent, c)
			}
			want := FaultNetTimeout
			if mode == "cancel" {
				want = FaultNetAborted
			}
			if mode == "observer" {
				want = FaultExtObserverFailed
			}
			if mode == "incomplete" {
				want = FaultNetBodyIncomplete
			}
			requireCode(t, err, want)
			if len(events) != 4*attempts {
				t.Fatal(events)
			}
			for i := range attempts {
				if !slices.Equal(events[i*4:i*4+4], []string{"pick", "start", "end", "done"}) {
					t.Fatal(events)
				}
			}
			for _, d := range reports {
				if mode == "attempt" {
					if !d.Attempted || d.Code != balancer.PickFaultTimeout {
						t.Fatal(d)
					}
				} else if mode == "incomplete" {
					if d.Code != balancer.PickFaultUnreachable {
						t.Fatal(d)
					}
				} else if d.Attempted {
					t.Fatal(d)
				}
			}
			if mode == "attempt" && attempts != 2 {
				t.Fatal(attempts)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := op.Do(ctx, NewClient())
	requireCode(t, err, FaultNetAborted)
}
func TestP2COutlierIntegration(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	b := balancer.NewP2C(&balancer.P2COptions{PendingOnly: true, Outlier: &balancer.OutlierOptions{ConsecutiveFailures: 1, BaseEjectionTime: time.Hour, JitterRatio: -1}})
	var failed atomic.Int64
	var failedEndpoint string
	c := NewClient(WithEndpoints("http://bad", "http://good"), WithBalancer(b), WithRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1}), WithTransportFunc(func(r *http.Request) (*http.Response, error) {
		if failedEndpoint == "" {
			failedEndpoint = r.URL.Host
		}
		if r.URL.Host == failedEndpoint {
			failed.Add(1)
			return rawResponse(503, "application/json", `{}`), nil
		}
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	}))
	op := GET0[message, message]("p2c", QuerySpec0[message, message]{Path: "/"})
	for range 10 {
		if _, err := op.Do(t.Context(), c); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if _, err := op.Do(t.Context(), c); err != nil {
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
	defer testutil.AssertNoGoroutineLeaks(t)
	var token atomic.Value
	token.Store("old")
	var refreshes atomic.Int64
	var arrivals atomic.Int64
	ready := make(chan struct{})
	interceptor := middleware.RefreshingBearerHTTP(middleware.WithTokenReader(func() string { return token.Load().(string) }), middleware.WithTokenRefresher(func(context.Context, string) (string, error) { refreshes.Add(1); token.Store("new"); return "new", nil }))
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
	}, WithInterceptors(interceptor))
	op := GET0[message, message]("refresh", QuerySpec0[message, message]{Path: "/"})
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if _, err := op.Do(t.Context(), c); err != nil {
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
func TestExtensionHooks(t *testing.T) {
	headers := http.Header{"X": {"base"}}
	members := []balancer.EndpointMember{{URL: "https://one/api", Weight: 3}, {URL: "https://one/api", Weight: 9}, {URL: "https://two/api", Weight: 2}}
	c := NewClient(WithEndpointMembers(members...), WithHeaders(headers), WithRetry(RetryOptions{}), WithMaxDrainBytes(100), WithMaxResponseBytes(200), WithInterceptors(OperationInterceptor(func(ctx context.Context, _ OperationInfo, next func(context.Context) error) error { return next(ctx) }), HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, n HTTPNext) (*HTTPResponse, error) { return n(ctx, r) }), SSEInterceptor(func(ctx context.Context, r *SSERequest, n SSENext) (*SSEOpenInfo, error) { return n(ctx, r) }), WSInterceptor(func(ctx context.Context, r *WSRequest, n WSNext) (*WSConnectionInfo, error) { return n(ctx, r) })))
	members[0].Weight = 99
	headers.Set("X", "bad")
	m := c.Members()
	m[0].Weight = 77
	if len(c.Members()) != 2 || c.Members()[0].Weight != 3 {
		t.Fatal(c.Members())
	}
	h := c.BaseHeaders()
	h.Set("X", "bad")
	if c.BaseHeaders().Get("X") != "base" {
		t.Fatal(h)
	}
	r := c.RetryConfig()
	r.Methods[0] = "BAD"
	r.Budget.Disabled = true
	if c.RetryConfig().Methods[0] != "GET" || c.RetryConfig().Budget.Disabled || r.MaxRetries != 3 {
		t.Fatal(r)
	}
	p, u, err := c.PickEndpoint(nil, "GET", "/", 1)
	if err != nil || p.Endpoint != "https://one/api" {
		t.Fatal(p, u, err)
	}
	u.Host = "bad"
	u, err = c.ResolveEndpointURL(p.Endpoint, "/x", nil, true)
	if err != nil || u.String() != "wss://one/api/x" {
		t.Fatal(u, err)
	}
	u, err = c.ResolveEndpointURL("http://other/base", "/x", nil, false)
	if err != nil || u.String() != "http://other/base/x" {
		t.Fatal(u, err)
	}
	if c.HTTPTransport() == nil || c.RetryBudget() == nil || c.MaxResponseBytes() != 200 || c.MaxDrainBytes() != 100 || len(c.SSEInterceptors()) != 1 || len(c.WSInterceptors()) != 1 || len(c.HTTPInterceptors()) != 1 || len(c.OperationInterceptors()) != 1 {
		t.Fatal("hooks")
	}
	c.HTTPInterceptors()[0] = nil
	if c.HTTPInterceptors()[0] == nil {
		t.Fatal("slice alias")
	}
	if NewClient().RetryConfig() != nil || NewCorrelationID() == NewCorrelationID() {
		t.Fatal("defaults")
	}
}
func BenchmarkDirectGET(b *testing.B) {
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return rawResponse(200, "application/json", `{"value":"ok"}`), nil
	})
	op := GET0[message, NoBody]("benchmark", QuerySpec0[message, NoBody]{Path: "/"})
	for b.Loop() {
		if _, err := op.Do(b.Context(), c); err != nil {
			b.Fatal(err)
		}
	}
}

func TestShortCircuitDoesNotPenalizeBalancer(t *testing.T) {
	var report balancer.DoneInfo
	var events []string
	b := balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
		events = append(events, "pick")
		return balancer.PickResult{Endpoint: "http://example.test", Start: func() { events = append(events, "start") }, End: func(d balancer.DoneInfo) { events = append(events, "end"); report = d }, Done: func(balancer.DoneInfo) { events = append(events, "done") }}, nil
	})
	c := NewClient(WithBalancer(b), WithInterceptors(HTTPInterceptor(func(context.Context, *HTTPRequest, HTTPNext) (*HTTPResponse, error) {
		return MakeResponse(503, nil, nil), nil
	})))
	_, err := GET0[NoBody, NoBody]("mock", QuerySpec0[NoBody, NoBody]{Path: "/"}).Do(t.Context(), c)
	requireCode(t, err, FaultHTTPStatus)
	if report.Attempted || !slices.Equal(events, []string{"pick", "start", "end", "done"}) {
		t.Fatal(report, events)
	}
}
func TestCallRetrySharesClientBudget(t *testing.T) {
	calls := 0
	c := stubClient(func(*http.Request) (*http.Response, error) { calls++; return rawResponse(503, "", ""), nil }, WithRetry(RetryOptions{Budget: &balancer.RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second, Now: func() time.Duration { return 0 }}}))
	op := GET0[NoBody, NoBody]("budget", QuerySpec0[NoBody, NoBody]{Path: "/"})
	for range 2 {
		_, err := op.Do(t.Context(), c, WithCallRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1}))
		requireCode(t, err, FaultHTTPStatus)
	}
	if calls != 3 {
		t.Fatal("call override reset shared budget", calls)
	}
}
func TestStreamClosedWhenOperationRejectsResult(t *testing.T) {
	body := &trackedBody{reader: strings.NewReader("stream")}
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body}, nil
	}, WithInterceptors(OperationInterceptor(func(ctx context.Context, _ OperationInfo, next func(context.Context) error) error {
		if err := next(ctx); err != nil {
			return err
		}
		return errors.New("operation rejected")
	})))
	out, err := GET0[StreamBody, NoBody]("stream", QuerySpec0[StreamBody, NoBody]{Path: "/"}).Do(t.Context(), c)
	requireCode(t, err, FaultExtInterceptorFailed)
	if !body.closed || out.Reader != nil {
		t.Fatal("stream leaked", body.closed)
	}
}
func TestInterceptorRawBodyAndStreamReplayability(t *testing.T) {
	for _, mode := range []string{"raw", "empty", "stream"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			interceptor := HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
				r = r.Clone()
				switch mode {
				case "raw":
					r.RawBody = []byte("override")
				case "empty":
					r.RawBody = []byte{}
				case "stream":
					r.Body = StreamBody{Reader: io.NopCloser(strings.NewReader("stream")), ContentLength: 6}
				}
				return next(ctx, r)
			})
			c := stubClient(func(r *http.Request) (*http.Response, error) {
				calls++
				value := ""
				if r.Body != nil {
					defer r.Body.Close()
					value = readTest(r.Body)
				}
				want := "override"
				if mode == "empty" {
					want = ""
				}
				if mode == "stream" {
					want = "stream"
				}
				if value != want {
					t.Fatal(value)
				}
				return rawResponse(503, "", ""), nil
			}, WithInterceptors(interceptor), WithRetry(RetryOptions{BaseDelay: time.Nanosecond, Jitter: -1, MaxRetries: 1}))
			op := PUT0[NoBody, NoBody]("body", BodySpec0[NoBody, NoBody]{Path: "/", Builder: func() (BodyPlacement, error) { return BodyPlacement{Body: message{Value: "original"}}, nil }})
			_, err := op.Do(t.Context(), c)
			requireCode(t, err, FaultHTTPStatus)
			want := 2
			if mode == "stream" {
				want = 1
			}
			if calls != want {
				t.Fatal(calls, want)
			}
		})
	}
}
func TestEarlyJSONErrorsAreNotIncompleteBodies(t *testing.T) {
	for _, tc := range []struct {
		body string
		code FaultCode
	}{{`{"value":7,"padding":"` + strings.Repeat("x", 64<<10) + `"}`, FaultResStructMismatch}, {`!` + strings.Repeat("x", 64<<10), FaultResDecodeFailed}} {
		c := stubClient(func(*http.Request) (*http.Response, error) { return rawResponse(200, "application/json", tc.body), nil })
		_, err := GET0[message, NoBody]("decode", QuerySpec0[message, NoBody]{Path: "/"}).Do(t.Context(), c)
		requireCode(t, err, tc.code)
	}
}
func TestNoBodyDrainFailure(t *testing.T) {
	body := &failingReader{}
	c := stubClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body}, nil
	})
	_, err := GET0[NoBody, NoBody]("drain", QuerySpec0[NoBody, NoBody]{Path: "/"}).Do(t.Context(), c)
	requireCode(t, err, FaultNetBodyIncomplete)
}

func TestCancellationInOperationInterceptor(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := NewClient(WithInterceptors(OperationInterceptor(func(context.Context, OperationInfo, func(context.Context) error) error { cancel(); return ctx.Err() })))
	_, err := GET0[NoBody, NoBody]("cancel", QuerySpec0[NoBody, NoBody]{Path: "/"}).Do(ctx, c)
	requireCode(t, err, FaultNetAborted)
}

func TestBindersAndCallTransport(t *testing.T) {
	baseTransport := RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return rawResponse(200, "text/plain", "base:"+r.Header.Get("X")), nil
	})
	boundTransport := RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return rawResponse(201, "text/plain", "bound:"+r.Header.Get("X")), nil
	})
	callTransport := RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return rawResponse(202, "text/plain", "call:"+r.Header.Get("X")), nil
	})
	c := NewClient(WithEndpoint("http://example.test"), WithTransport(baseTransport))
	op := GET[int, Text, NoBody]("get", QuerySpec[int, Text, NoBody]{Path: "/"})
	op0 := GET0[Text, NoBody]("get0", QuerySpec0[Text, NoBody]{Path: "/"})
	defaults := []CallOption{WithCallHeaders(http.Header{"X": {"default"}}), WithCallTransport(boundTransport)}
	bound, bound0 := Bind(c, op, defaults...), Bind0(c, op0, defaults...)
	metaBound, metaBound0 := BindMeta(c, op, defaults...), BindMeta0(c, op0, defaults...)
	defaults[0], defaults[1] = WithCallHeaders(http.Header{"X": {"mutated"}}), WithCallTransport(baseTransport)
	for _, call := range []func(...CallOption) (Text, error){
		func(opts ...CallOption) (Text, error) { return bound(t.Context(), 1, opts...) },
		func(opts ...CallOption) (Text, error) { return bound0(t.Context(), opts...) },
	} {
		if out, err := call(WithCallTransport(nil)); err != nil || out != "bound:default" {
			t.Fatal(out, err)
		}
		if out, err := call(WithCallHeaders(http.Header{"X": {"call"}}), WithCallTransport(callTransport)); err != nil || out != "call:call" {
			t.Fatal(out, err)
		}
	}
	for _, call := range []func(...CallOption) (Text, ResponseMeta, error){
		func(opts ...CallOption) (Text, ResponseMeta, error) { return metaBound(t.Context(), 1, opts...) },
		func(opts ...CallOption) (Text, ResponseMeta, error) { return metaBound0(t.Context(), opts...) },
	} {
		if out, meta, err := call(); err != nil || out != "bound:default" || meta.Status != 201 {
			t.Fatal(out, meta, err)
		}
		if out, meta, err := call(WithCallHeaders(http.Header{"X": {"call"}}), WithCallTransport(callTransport)); err != nil || out != "call:call" || meta.Status != 202 {
			t.Fatal(out, meta, err)
		}
	}
	if out, err := op0.Do(t.Context(), c, WithCallTransport(nil)); err != nil || out != "base:" {
		t.Fatal(out, err)
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if out, err := bound0(t.Context(), WithCallHeaders(http.Header{"X": {"parallel"}})); err != nil || out != "bound:parallel" {
				t.Error(out, err)
			}
		})
	}
	wg.Wait()
}
