package sse_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/internal/testutil"
	"github.com/defjs/defgo/sse"
)

type chunks struct {
	parts []string
	tail  error
}

func (c *chunks) Read(p []byte) (int, error) {
	for len(c.parts) > 0 {
		if c.parts[0] == "" {
			c.parts = c.parts[1:]
			continue
		}
		n := copy(p, c.parts[0])
		c.parts[0] = c.parts[0][n:]
		return n, nil
	}
	if c.tail != nil {
		return 0, c.tail
	}
	return 0, io.EOF
}

type trackedBody struct {
	reader io.Reader
	closed atomic.Int32
	read   atomic.Int64
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read.Add(int64(n))
	return n, err
}
func (b *trackedBody) Close() error { b.closed.Add(1); return nil }
func body(s string) *trackedBody    { return &trackedBody{reader: strings.NewReader(s)} }
func response(status int, media string, b io.ReadCloser) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {media}}, Body: b}
}
func client(rt defgo.RoundTripperFunc, opts ...defgo.ClientOption) *defgo.Client {
	return defgo.NewClient(append([]defgo.ClientOption{defgo.WithEndpoint("https://example.test/api"), defgo.WithTransport(rt)}, opts...)...)
}
func mux() *sse.EventMux[string] {
	return sse.NewEventMux[string]().OnText("", func(s string) string { return s })
}
func op() *sse.EventStreamOp0[string, apiError] {
	return sse.GET0("events", sse.QuerySpec0[string, apiError]{Path: "/events", Events: mux()})
}
func requireCode(t *testing.T, err error, code defgo.FaultCode) {
	t.Helper()
	if defgo.CodeOf(err) != code {
		t.Fatalf("error = %v, want %s", err, code)
	}
}
func collect(t *testing.T, stream *sse.Stream[string]) []string {
	t.Helper()
	var events []string
	for event, err := range stream.Events() {
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	return events
}

func TestReaderWHATWG(t *testing.T) {
	tests := []struct {
		name, input string
		events      []sse.RawEvent
		id          string
	}{
		{"LF", "data: one\ndata: two\n\n", []sse.RawEvent{{Event: "message", Data: "one\ntwo"}}, ""},
		{"CR", "data: one\rdata: two\r\r", []sse.RawEvent{{Event: "message", Data: "one\ntwo"}}, ""},
		{"CRLF", "data: one\r\ndata: two\r\n\r\n", []sse.RawEvent{{Event: "message", Data: "one\ntwo"}}, ""},
		{"BOM", "\xef\xbb\xbfdata: first\n\n\xef\xbb\xbfdata: ignored\n\ndata: last\n\n", []sse.RawEvent{{Event: "message", Data: "first"}, {Event: "message", Data: "last"}}, ""},
		{"empty data", "data:\n\ndata\n\n", []sse.RawEvent{{Event: "message"}, {Event: "message"}}, ""},
		{"fields", ": comment\nevent: custom\nid: abc\ndata:  two spaces\nunknown: x\n\ndata: next\n\n", []sse.RawEvent{{ID: "abc", Event: "custom", Data: " two spaces"}, {ID: "abc", Event: "message", Data: "next"}}, "abc"},
		{"ID NUL clear", "id: good\n\nid: bad\x00id\ndata: a\n\nid:\ndata: b\n\n", []sse.RawEvent{{ID: "good", Event: "message", Data: "a"}, {Event: "message", Data: "b"}}, ""},
		{"ID only", "id: committed\n\nid: pending\n", nil, "committed"},
		{"discard trailing", "id: pending\ndata: lost\n", nil, ""},
		{"discard no newline", "data: lost", nil, ""},
		{"reset event without data", "event: custom\n\ndata: x\n\n", []sse.RawEvent{{Event: "message", Data: "x"}}, ""},
		{"retry", "retry: 123\n\ndata: a\n\nretry: +1\nretry: １\nretry: 1x\nretry:\ndata: b\n\nretry: 0\ndata: c\n\n", []sse.RawEvent{{Event: "message", Data: "a", Retry: 123 * time.Millisecond, HasRetry: true}, {Event: "message", Data: "b", Retry: 123 * time.Millisecond, HasRetry: true}, {Event: "message", Data: "c", HasRetry: true}}, ""},
		{"retry overflow", "retry: 999999999999999999999999999999999999\ndata: x\n\n", []sse.RawEvent{{Event: "message", Data: "x", Retry: time.Duration(math.MaxInt64/int64(time.Millisecond)) * time.Millisecond, HasRetry: true}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Every split exercises CRLF and BOM boundaries, including a whole byte-at-a-time stream.
			for split := 0; split <= len(tt.input); split++ {
				r := sse.NewReader(&chunks{parts: []string{tt.input[:split], tt.input[split:]}}, 0)
				var got []sse.RawEvent
				for {
					event, err := r.Next()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, event)
				}
				if !reflect.DeepEqual(got, tt.events) || r.LastEventID() != tt.id {
					t.Fatalf("split %d: got %#v id %q; want %#v id %q", split, got, r.LastEventID(), tt.events, tt.id)
				}
			}
			var parts []string
			for i := range len(tt.input) {
				parts = append(parts, tt.input[i:i+1])
			}
			r := sse.NewReader(&chunks{parts: parts}, -1)
			for _, want := range tt.events {
				got, err := r.Next()
				if err != nil || got != want {
					t.Fatalf("byte chunks: %#v %v", got, err)
				}
			}
			if _, err := r.Next(); !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
		})
	}
}
func TestReaderLimitsAndErrors(t *testing.T) {
	for _, input := range []string{strings.Repeat("x", 10000), "data: 12345\ndata: 12345\ndata: x\n\n"} {
		r := sse.NewReader(strings.NewReader(input), 11)
		_, err := r.Next()
		requireCode(t, err, defgo.FaultCapBufferExceeded)
		_, err = r.Next()
		requireCode(t, err, defgo.FaultCapBufferExceeded)
	}
	r := sse.NewReader(strings.NewReader("data: 12345\n\n"), 11)
	got, err := r.Next()
	if err != nil || got.Data != "12345" {
		t.Fatalf("%+v %v", got, err)
	}
	sentinel := errors.New("read failure")
	r = sse.NewReader(&chunks{parts: []string{"data: complete\n\ndata: partial"}, tail: sentinel}, 0)
	if _, err = r.Next(); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Next(); err != sentinel {
		t.Fatal(err)
	}
	if sse.DefaultMaxBufferSize != 64*1024 {
		t.Fatal("wrong default")
	}
}

type payload struct {
	Text string `json:"text"`
}

func (p *payload) Validate() error {
	if p.Text == "invalid" {
		return errors.New("invalid text")
	}
	return nil
}

type apiError struct {
	Message string `json:"message"`
}

func (p *apiError) Validate() error {
	if p.Message == "invalid" {
		return errors.New("invalid error")
	}
	return nil
}

func TestPOSTJSONAndMux(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/api/chat/a%2Fb" && r.URL.EscapedPath() != "/api/chat/a%2Fb" {
			t.Errorf("request %s %s", r.Method, r.URL)
		}
		if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "text/event-stream" || r.Header.Get("X-Source") != "open" {
			t.Errorf("headers %v", r.Header)
		}
		var in payload
		if err := jsonv2.UnmarshalRead(r.Body, &in); err != nil || in.Text != "prompt" {
			t.Errorf("body %+v %v", in, err)
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		fmt.Fprint(w, "event: delta\ndata: {\"text\":\"hello\"}\n\nevent: done\ndata: [DONE]\n\nevent: usage\ndata: 7\n\n")
	}))
	defer server.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	events := sse.NewEventMux[string]().OnJSON[payload]("delta", func(p payload) string { return p.Text }).OnText("done", func(s string) string { return s }).OnDefault(func(r sse.RawEvent) (string, error) { return r.Event + ":" + r.Data, nil })
	operation := sse.POST("chat", sse.BodySpec[payload, string, apiError]{Path: "/chat/:id", Meta: map[string]any{"tag": "chat"}, Events: events, Builder: func(in payload) (defgo.BodyPlacement, error) {
		return defgo.BodyPlacement{Path: map[string]string{"id": "a/b"}, Body: in, Headers: http.Header{"X-Source": {"placement"}}}, nil
	}})
	c := defgo.NewClient(defgo.WithEndpoint(server.URL+"/api"), defgo.WithTransport(transport), defgo.WithHeaders(http.Header{"X-Source": {"base"}}))
	var meta defgo.ResponseMeta
	stream, err := operation.Open(t.Context(), c, payload{Text: "prompt"}, sse.WithHeaders(http.Header{"X-Source": {"open"}}), sse.WithResponseMeta(&meta))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(meta, stream.Meta()) {
		t.Fatalf("response meta %+v, stream meta %+v", meta, stream.Meta())
	}
	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"hello", "[DONE]", "usage:7"}) {
		t.Fatal(got)
	}
	if meta.Status != 200 || meta.Attempt != 1 || meta.CorrelationID == "" {
		t.Fatalf("meta %+v", meta)
	}
	if operation.Name() != "chat" || operation.Method() != "POST" || operation.Path() != "/chat/:id" {
		t.Fatal("descriptors")
	}
	operation.Meta()["tag"] = "mutated"
	if operation.Meta()["tag"] != "chat" {
		t.Fatal("mutable meta")
	}
}

func TestInvalidEventsContinue(t *testing.T) {
	events := sse.NewEventMux[string]().OnJSON[payload]("", func(p payload) string { return p.Text })
	b := body("event: unknown\ndata: 1\n\ndata: broken\n\ndata: {\"text\":\"invalid\"}\n\nid: valid\ndata: {\"text\":\"ok\"}\n\n")
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	var invalid []sse.InvalidEvent
	stream, err := sse.GET0("typed", sse.QuerySpec0[string, apiError]{Events: events}).Open(t.Context(), c, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { invalid = append(invalid, e) }))
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"ok"}) {
		t.Fatal(got)
	}
	if len(invalid) != 3 || invalid[0].Reason != "unhandled-event" || invalid[1].Reason != "decode-failed" || invalid[2].Reason != "validation-failed" || invalid[1].Cause == nil || stream.LastEventID() != "valid" {
		t.Fatalf("invalid %+v", invalid)
	}
}

func TestResponseErrors(t *testing.T) {
	tests := []struct {
		name, media, data string
		status            int
		code              defgo.FaultCode
		limit             int64
	}{
		{"HTML", "text/html", strings.Repeat("x", 100), 200, defgo.FaultResMediaTypeInvalid, 0},
		{"bad MIME", "text/event-stream; broken", strings.Repeat("x", 100), 200, defgo.FaultResMediaTypeInvalid, 0},
		{"status", "application/problem+json", `{"message":"no"}`, 400, defgo.FaultHTTPStatus, 0},
		{"bad JSON", "application/json", `{`, 400, defgo.FaultResDecodeFailed, 0},
		{"wrong type", "application/json", `{"message":5}`, 400, defgo.FaultResStructMismatch, 0},
		{"validation", "application/json", `{"message":"invalid"}`, 400, defgo.FaultResStructMismatch, 0},
		{"error MIME", "text/html", strings.Repeat("x", 100), 400, defgo.FaultResMediaTypeInvalid, 0},
		{"error limit", "application/json", `{"message":"too large"}`, 400, defgo.FaultCapBufferExceeded, 8},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := body(tt.data)
			c := client(func(*http.Request) (*http.Response, error) { return response(tt.status, tt.media, b), nil }, defgo.WithMaxDrainBytes(7), defgo.WithMaxResponseBytes(tt.limit))
			operation := op()
			var meta defgo.ResponseMeta
			stream, err := operation.Open(t.Context(), c, sse.WithResponseMeta(&meta))
			if stream != nil {
				t.Fatal("stream on error")
			}
			requireCode(t, err, tt.code)
			if b.closed.Load() != 1 {
				t.Fatalf("closed %d", b.closed.Load())
			}
			if tt.code == defgo.FaultResMediaTypeInvalid && b.read.Load() > 7 {
				t.Fatalf("unbounded drain %d", b.read.Load())
			}
			if meta.Status != tt.status || meta.Attempt != 1 || meta.CorrelationID == "" || meta.Headers.Get("Content-Type") != tt.media {
				t.Fatal(meta)
			}
			if tt.code == defgo.FaultHTTPStatus {
				f, ok := operation.AsStatusError(err)
				if !ok || f.Data.Message != "no" {
					t.Fatalf("%+v", f)
				}
			}
		})
	}
}

func TestEarlyBreakAndSingleConsumer(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	b := body("data: one\n\ndata: two\n\n")
	var reqCtx context.Context
	c := client(func(r *http.Request) (*http.Response, error) {
		reqCtx = r.Context()
		return response(200, "text/event-stream", b), nil
	})
	stream, err := sse.Open0(t.Context(), c, op(), sse.WithResponseMeta(nil))
	if err != nil {
		t.Fatal(err)
	}
	for event, err := range stream.Events() {
		if err != nil || event != "one" {
			t.Fatalf("%q %v", event, err)
		}
		break
	}
	if b.closed.Load() != 1 || reqCtx.Err() == nil {
		t.Fatal("early break did not close and cancel")
	}
	stream.Close()
	if b.closed.Load() != 1 {
		t.Fatal("Close not idempotent")
	}
	for _, err := range stream.Events() {
		requireCode(t, err, defgo.FaultReqBuildFailed)
	}
}

func TestReconnectP2COutlierAndInterceptors(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	const bad = "https://bad.test"
	const healthy = "https://healthy.test"
	b := balancer.NewP2C(&balancer.P2COptions{PendingOnly: true, Outlier: &balancer.OutlierOptions{ConsecutiveFailures: 1, BaseEjectionTime: time.Hour}})
	// Keep the healthy endpoint pending so the first P2C pick deterministically chooses bad.
	held, err := b.Pick(balancer.PickInfo{Members: []balancer.EndpointMember{{URL: healthy, Weight: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Done(balancer.DoneInfo{})
	dropped := &trackedBody{reader: &chunks{parts: []string{"id: 41\nretry: 5\ndata: first\n\nid: 42\n\n"}, tail: io.ErrUnexpectedEOF}}
	good := body("id: 43\ndata: second\n\n")
	var calls, tokens, operations int
	var ended, done []balancer.DoneInfo
	wrapper := balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
		pick, err := b.Pick(info)
		if err != nil {
			return pick, err
		}
		end, finish := pick.End, pick.Done
		pick.End = func(d balancer.DoneInfo) { ended = append(ended, d); end(d) }
		pick.Done = func(d balancer.DoneInfo) { done = append(done, d); finish(d) }
		return pick, nil
	})
	var droppedAt time.Time
	c := defgo.NewClient(defgo.WithEndpoints(bad, healthy), defgo.WithBalancer(wrapper), defgo.WithTransportFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Header.Get("Authorization") != fmt.Sprintf("Bearer tok-%d", calls) {
			t.Fatalf("token %s", r.Header.Get("Authorization"))
		}
		if calls == 1 {
			if r.URL.Host != "bad.test" || r.Header.Get("Last-Event-ID") != "seed" {
				t.Fatal(r.URL, r.Header)
			}
			droppedAt = time.Now()
			return response(200, "text/event-stream", dropped), nil
		}
		if r.URL.Host != "healthy.test" || r.Header.Get("Last-Event-ID") != "42" {
			t.Fatal(r.URL, r.Header)
		}
		if time.Since(droppedAt) < 5*time.Millisecond {
			t.Fatal("retry delay ignored")
		}
		return response(200, "text/event-stream", good), nil
	}), defgo.WithInterceptors(defgo.SSEInterceptor(func(ctx context.Context, r *defgo.SSERequest, next defgo.SSENext) (*defgo.SSEOpenInfo, error) {
		tokens++
		r.Headers.Set("Authorization", fmt.Sprintf("Bearer tok-%d", tokens))
		return next(ctx, r)
	}), defgo.OperationInterceptor(func(ctx context.Context, info defgo.OperationInfo, next func(context.Context) error) error {
		operations++
		if info.Kind != defgo.OperationSSE || info.Name != "events" {
			t.Fatal(info)
		}
		return next(ctx)
	})))
	stream, err := op().Open(t.Context(), c, sse.WithLastEventID("seed"), sse.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}))
	if err != nil {
		t.Fatal(err)
	}
	if len(ended) != 1 || len(done) != 0 {
		t.Fatal("pick lifecycle at open", ended, done)
	}
	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"first", "second"}) {
		t.Fatal(got)
	}
	if calls != 2 || tokens != 2 || operations != 1 || dropped.closed.Load() != 1 || good.closed.Load() != 1 {
		t.Fatalf("calls=%d tokens=%d operations=%d close=%d/%d", calls, tokens, operations, dropped.closed.Load(), good.closed.Load())
	}
	if len(ended) != 2 || len(done) != 2 || done[0].Code != balancer.PickFaultUnreachable || done[1].Code != balancer.PickFaultOK {
		t.Fatalf("end=%+v done=%+v", ended, done)
	}
	if stream.LastEventID() != "43" || stream.Meta().Endpoint != healthy || stream.Meta().Attempt != 2 {
		t.Fatal(stream.Meta(), stream.LastEventID())
	}
	m := stream.Meta()
	m.Headers.Set("Content-Type", "bad")
	if stream.Meta().Headers.Get("Content-Type") != "text/event-stream" {
		t.Fatal("mutable metadata")
	}
}

func TestHandshakeRetryAndBudget(t *testing.T) {
	for _, tt := range []struct {
		name       string
		retryAfter string
		budget     bool
		wantCalls  int
		wantErr    bool
	}{
		{"503 retry", "0", false, 2, false},
		{"Retry-After cap", "120", false, 1, true},
		{"budget cap", "0", true, 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			policy := defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1, MaxRetryAfter: time.Second}
			if tt.budget {
				policy.Budget = &balancer.RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Nanosecond}
			}
			c := client(func(*http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					r := response(503, "application/json", body(`{"message":"busy"}`))
					r.Header.Set("Retry-After", tt.retryAfter)
					return r, nil
				}
				return response(200, "text/event-stream", body("data: ok\n\n")), nil
			}, defgo.WithRetry(policy))
			stream, err := op().Open(t.Context(), c)
			if tt.wantErr {
				requireCode(t, err, defgo.FaultHTTPStatus)
			} else {
				if err != nil {
					t.Fatal(err)
				}
				collect(t, stream)
			}
			if calls != tt.wantCalls {
				t.Fatalf("calls %d", calls)
			}
		})
	}
}
func TestBodyForms(t *testing.T) {
	for _, tt := range []struct {
		name              string
		value             any
		contentType, wire string
	}{
		{"nil", nil, "", ""}, {"NoBody", defgo.NoBody{}, "", ""},
		{"Text", defgo.Text("text"), "text/plain; charset=utf-8", "text"},
		{"string", "text", "text/plain; charset=utf-8", "text"},
		{"Bytes", defgo.Bytes("raw"), "application/octet-stream", "raw"},
		{"bytes", []byte("raw"), "application/octet-stream", "raw"},
		{"form", url.Values{"key": {"hello world"}}, "application/x-www-form-urlencoded", "key=hello+world"},
		{"stream", defgo.StreamBody{Reader: body("live"), ContentType: "custom/type", ContentLength: 4}, "custom/type", "live"},
		{"multipart", defgo.MultipartBody{Build: func(w *multipart.Writer) error { return w.WriteField("prompt", "hello") }}, "multipart/form-data", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := client(func(r *http.Request) (*http.Response, error) {
				var buf bytes.Buffer
				if r.Body != nil {
					if _, err := io.Copy(&buf, r.Body); err != nil {
						t.Fatal(err)
					}
					r.Body.Close()
				}
				if tt.name == "multipart" {
					if !strings.Contains(buf.String(), "hello") || !strings.HasPrefix(r.Header.Get("Content-Type"), tt.contentType) {
						t.Fatal(buf.String(), r.Header)
					}
				} else if buf.String() != tt.wire || r.Header.Get("Content-Type") != tt.contentType {
					t.Fatal(buf.String(), r.Header)
				}
				return response(200, "text/event-stream", body("data: ok\n\n")), nil
			})
			operation := sse.POST0("body", sse.BodySpec0[string, apiError]{Events: mux(), Builder: func() (defgo.BodyPlacement, error) { return defgo.BodyPlacement{Body: tt.value}, nil }})
			stream, err := operation.Open(t.Context(), c)
			if err != nil {
				t.Fatal(err)
			}
			collect(t, stream)
			if operation.Method() != "POST" {
				t.Fatal(operation.Method())
			}
		})
	}
}

func TestValidationAndNilArguments(t *testing.T) {
	c := client(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected transport"); return nil, nil })
	var nilOp *sse.EventStreamOp[payload, string, apiError]
	var nilOp0 *sse.EventStreamOp0[string, apiError]
	_, err := nilOp.Open(t.Context(), c, payload{})
	requireCode(t, err, defgo.FaultReqBuildFailed)
	_, err = nilOp0.Open(t.Context(), c)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	_, err = op().Open(nil, c)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	_, err = op().Open(t.Context(), nil)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	for _, tt := range []struct {
		name string
		spec sse.Spec[payload, string, apiError]
		in   payload
		code defgo.FaultCode
	}{
		{"nil mux", sse.Spec[payload, string, apiError]{Method: "GET"}, payload{}, defgo.FaultReqBuildFailed},
		{"compile", sse.Spec[payload, string, apiError]{Method: "GET", Path: "../escape", Events: mux()}, payload{}, defgo.FaultReqBuildFailed},
		{"path", sse.Spec[payload, string, apiError]{Method: "GET", Path: "/:missing", Events: mux()}, payload{}, defgo.FaultReqBuildFailed},
		{"input validator", sse.Spec[payload, string, apiError]{Method: "GET", Events: mux()}, payload{Text: "invalid"}, defgo.FaultReqInputInvalid},
		{"builder", sse.Spec[payload, string, apiError]{Method: "POST", Events: mux(), Builder: func(payload) (defgo.BodyPlacement, error) { return defgo.BodyPlacement{}, errors.New("builder") }}, payload{}, defgo.FaultReqBuildFailed},
		{"GET body", sse.Spec[payload, string, apiError]{Method: "GET", Events: mux(), Builder: func(payload) (defgo.BodyPlacement, error) { return defgo.BodyPlacement{Body: "forbidden"}, nil }}, payload{}, defgo.FaultReqBuildFailed},
		{"HEAD body", sse.Spec[payload, string, apiError]{Method: "HEAD", Events: mux(), Builder: func(payload) (defgo.BodyPlacement, error) { return defgo.BodyPlacement{Body: "forbidden"}, nil }}, payload{}, defgo.FaultReqBuildFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			operation := sse.DefineEventStream(tt.name, tt.spec)
			_, err := sse.Open(t.Context(), c, operation, tt.in)
			requireCode(t, err, tt.code)
		})
	}
	for _, v := range []any{make(chan int), defgo.StreamBody{}, defgo.MultipartBody{}, defgo.MultipartBody{Build: func(*multipart.Writer) error { return errors.New("bad multipart") }}} {
		operation := sse.POST0("bad body", sse.BodySpec0[string, apiError]{Events: mux(), Builder: func() (defgo.BodyPlacement, error) { return defgo.BodyPlacement{Body: v}, nil }})
		_, err := operation.Open(t.Context(), c)
		requireCode(t, err, defgo.FaultReqBuildFailed)
	}
}

type blockingBody struct {
	done    chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (b *blockingBody) Read([]byte) (int, error) {
	close(b.entered)
	<-b.done
	return 0, io.ErrClosedPipe
}
func (b *blockingBody) Close() error { b.once.Do(func() { close(b.done) }); return nil }
func TestCancellationAndConcurrentClose(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := op().Open(ctx, client(func(*http.Request) (*http.Response, error) { t.Fatal("transport on canceled ctx"); return nil, nil }))
	requireCode(t, err, defgo.FaultNetAborted)
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	b := &blockingBody{done: make(chan struct{}), entered: make(chan struct{})}
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	stream, err := op().Open(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		for _, err := range stream.Events() {
			result <- err
		}
	})
	<-b.entered
	for range 4 {
		wg.Go(func() {
			for range 100 {
				stream.Meta()
				stream.LastEventID()
			}
		})
	}
	cancel()
	select {
	case err := <-result:
		requireCode(t, err, defgo.FaultNetAborted)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt read")
	}
	for range 4 {
		wg.Go(func() { stream.Close() })
	}
	wg.Wait()
}

func TestNoReconnectOnEOFBufferOrNonReplayable(t *testing.T) {
	for _, tt := range []struct {
		name       string
		input      io.Reader
		max        int
		streamBody bool
		code       defgo.FaultCode
	}{
		{"clean EOF", strings.NewReader("data: end\n\n"), 0, false, ""},
		{"buffer", strings.NewReader(strings.Repeat("x", 100)), 8, false, defgo.FaultCapBufferExceeded},
		{"nonreplayable", &chunks{tail: io.ErrUnexpectedEOF}, 0, true, defgo.FaultNetBodyIncomplete},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			c := client(func(*http.Request) (*http.Response, error) {
				calls++
				return response(200, "text/event-stream", io.NopCloser(tt.input)), nil
			})
			operation := sse.DefineEventStream0("stream", sse.Spec0[string, apiError]{Method: "POST", Events: mux(), Builder: func() (defgo.BodyPlacement, error) {
				if tt.streamBody {
					return defgo.BodyPlacement{Body: defgo.StreamBody{Reader: body("input")}}, nil
				}
				return defgo.BodyPlacement{}, nil
			}})
			stream, err := operation.Open(t.Context(), c, sse.WithMaxBufferSize(tt.max), sse.WithRetry(defgo.RetryOptions{MaxRetries: 2, Methods: []string{"POST"}, BaseDelay: time.Nanosecond}))
			if err != nil {
				t.Fatal(err)
			}
			var got error
			for _, err := range stream.Events() {
				if err != nil {
					got = err
				}
			}
			if defgo.CodeOf(got) != tt.code || calls != 1 {
				t.Fatalf("error %v calls %d", got, calls)
			}
		})
	}
}

type prefixThenBlock struct {
	prefix *strings.Reader
	blockingBody
}

func (b *prefixThenBlock) Read(p []byte) (int, error) {
	n, err := b.prefix.Read(p)
	if err == io.EOF {
		return b.blockingBody.Read(p)
	}
	return n, err
}
func TestIDOnlyFrameVisibleWhileWaiting(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	b := &prefixThenBlock{prefix: strings.NewReader("id: visible\n\n"), blockingBody: blockingBody{done: make(chan struct{}), entered: make(chan struct{})}}
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	stream, err := op().Open(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range stream.Events() {
		}
	})
	<-b.entered
	if stream.LastEventID() != "visible" {
		t.Errorf("ID = %q", stream.LastEventID())
	}
	stream.Close()
	wg.Wait()
}

func TestReconnectResetsAndExhaustsConsecutiveRetries(t *testing.T) {
	for _, tt := range []struct {
		name          string
		failHandshake bool
		want          int
	}{{"resets", false, 4}, {"exhausts", true, 2}} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			c := client(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls > 1 && tt.failHandshake {
					return nil, errors.New("unreachable")
				}
				if calls == 4 {
					return response(200, "text/event-stream", body("data: last\n\n")), nil
				}
				if calls > 1 && r.Header.Get("Last-Event-ID") != fmt.Sprint(calls-1) {
					t.Fatal(r.Header)
				}
				return response(200, "text/event-stream", &trackedBody{reader: &chunks{parts: []string{fmt.Sprintf("id: %d\ndata: %d\n\n", calls, calls)}, tail: io.ErrUnexpectedEOF}}), nil
			})
			stream, err := op().Open(t.Context(), c, sse.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}))
			if err != nil {
				t.Fatal(err)
			}
			var final error
			var got []string
			for v, err := range stream.Events() {
				if err != nil {
					final = err
				} else {
					got = append(got, v)
				}
			}
			if calls != tt.want {
				t.Fatalf("calls %d, events %v", calls, got)
			}
			if tt.failHandshake {
				requireCode(t, final, defgo.FaultNetUnreachable)
			} else if final != nil || len(got) != 4 {
				t.Fatal(got, final)
			}
		})
	}
}

func TestHandshakeTimeoutAndCancellation(t *testing.T) {
	defer testutil.AssertNoGoroutineLeaks(t)
	c := client(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })
	_, err := op().Open(t.Context(), c, sse.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: time.Millisecond}))
	requireCode(t, err, defgo.FaultNetTimeout)
	ctx, cancel := context.WithCancel(t.Context())
	c = client(func(r *http.Request) (*http.Response, error) { cancel(); return nil, r.Context().Err() })
	_, err = op().Open(ctx, c)
	requireCode(t, err, defgo.FaultNetAborted)
	c = client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("data: survives\n\n")), nil
	})
	stream, err := op().Open(t.Context(), c, sse.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: 10 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"survives"}) {
		t.Fatal(got)
	}
}

func TestRetryHooksAndCancellationDuringBackoff(t *testing.T) {
	for _, kind := range []string{"false", "error", "panic", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			c := client(func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("network") })
			policy := defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Hour, ShouldRetry: func(rc defgo.RetryContext) (bool, error) {
				if rc.Kind != defgo.OperationSSE || !rc.Retryable || rc.Attempt != 1 {
					t.Fatal(rc)
				}
				switch kind {
				case "false":
					return false, nil
				case "error":
					return false, errors.New("hook")
				case "panic":
					panic("hook")
				default:
					cancel()
					return true, nil
				}
			}}
			_, err := op().Open(ctx, c, sse.WithRetry(policy))
			want := defgo.FaultExtHookFailed
			if kind == "false" {
				want = defgo.FaultNetUnreachable
			}
			if kind == "canceled" {
				want = defgo.FaultNetAborted
			}
			requireCode(t, err, want)
			if calls != 1 {
				t.Fatal(calls)
			}
		})
	}
}

func TestInterceptorsAndCleanup(t *testing.T) {
	for _, kind := range []string{"error", "panic", "nil response", "operation error", "operation panic", "no continuation"} {
		t.Run(kind, func(t *testing.T) {
			b := body("data: ok\n\n")
			calls := 0
			var interceptors []defgo.Interceptor
			if strings.HasPrefix(kind, "operation") || kind == "no continuation" {
				interceptors = append(interceptors, defgo.OperationInterceptor(func(ctx context.Context, _ defgo.OperationInfo, next func(context.Context) error) error {
					if kind == "no continuation" {
						return nil
					}
					if err := next(ctx); err != nil {
						return err
					}
					if kind == "operation panic" {
						panic("operation")
					}
					return errors.New("operation")
				}))
			} else {
				interceptors = append(interceptors, defgo.SSEInterceptor(func(ctx context.Context, req *defgo.SSERequest, next defgo.SSENext) (*defgo.SSEOpenInfo, error) {
					result, err := next(ctx, req)
					if err != nil {
						return nil, err
					}
					switch kind {
					case "error":
						return result, errors.New("interceptor")
					case "panic":
						panic("interceptor")
					default:
						return nil, nil
					}
				}))
			}
			c := client(func(*http.Request) (*http.Response, error) {
				calls++
				return response(200, "text/event-stream", b), nil
			}, defgo.WithInterceptors(interceptors...))
			stream, err := op().Open(t.Context(), c)
			want := defgo.FaultExtInterceptorFailed
			if kind == "no continuation" {
				want = defgo.FaultReqBuildFailed
			}
			requireCode(t, err, want)
			if stream != nil {
				t.Fatal("stream on error")
			}
			if calls > 0 && b.closed.Load() != 1 {
				t.Fatalf("closed %d", b.closed.Load())
			}
		})
	}
}

func TestQueryPlacementAndJSONOptions(t *testing.T) {
	operation := sse.GET("query", sse.QuerySpec[string, string, apiError]{Path: "/events/:id", Meta: map[string]any{"source": "test"}, Events: sse.NewEventMux[string]().OnJSON[payload]("", func(p payload) string { return p.Text }), Builder: func(in string) (defgo.QueryPlacement, error) {
		return defgo.QueryPlacement{Path: map[string]string{"id": in}, Query: url.Values{"q": {"hello world"}}, Headers: http.Header{"X-Query": {"yes"}}}, nil
	}})
	c := client(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/api/events/abc" || r.URL.Query().Get("q") != "hello world" || r.Header.Get("X-Query") != "yes" || r.Body != nil {
			t.Fatal(r)
		}
		return response(200, "text/event-stream", body("data: {\"text\":\"skip\",\"extra\":1}\n\ndata: {\"text\":\"ok\"}\n\n")), nil
	}, defgo.WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	invalid := 0
	stream, err := operation.Open(t.Context(), c, "abc", sse.WithOnInvalidEvent(func(e sse.InvalidEvent) {
		invalid++
		if e.Reason != "decode-failed" {
			t.Fatal(e)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"ok"}) || invalid != 1 {
		t.Fatal(got, invalid)
	}
}

func TestErrorNoBodyAndText(t *testing.T) {
	for _, kind := range []string{"NoBody", "text", "bytes", "truncated", "read error"} {
		t.Run(kind, func(t *testing.T) {
			b := body("denied")
			c := client(func(*http.Request) (*http.Response, error) {
				r := response(400, "text/plain", b)
				if kind == "truncated" {
					r.ContentLength = 100
				}
				if kind == "read error" {
					r.Body = &trackedBody{reader: &chunks{tail: io.ErrUnexpectedEOF}}
				}
				return r, nil
			}, defgo.WithMaxDrainBytes(2))
			switch kind {
			case "NoBody":
				operation := sse.GET0("empty", sse.QuerySpec0[string, defgo.NoBody]{Events: mux()})
				_, err := operation.Open(t.Context(), c)
				requireCode(t, err, defgo.FaultHTTPStatus)
				if b.closed.Load() != 1 || b.read.Load() != 2 {
					t.Fatal(b.closed.Load(), b.read.Load())
				}
			case "bytes":
				operation := sse.GET0("bytes", sse.QuerySpec0[string, defgo.Bytes]{Events: mux()})
				_, err := operation.Open(t.Context(), c)
				f, ok := operation.AsStatusError(err)
				if !ok || string(f.Data) != "denied" {
					t.Fatal(err)
				}
			default:
				operation := sse.GET0("text", sse.QuerySpec0[string, string]{Events: mux()})
				_, err := operation.Open(t.Context(), c)
				if kind != "text" {
					requireCode(t, err, defgo.FaultNetBodyIncomplete)
				} else {
					f, ok := operation.AsStatusError(err)
					if !ok || f.Data != "denied" {
						t.Fatal(err)
					}
				}
			}
		})
	}
}

func TestTransportPrecedence(t *testing.T) {
	transport := func(name string) defgo.RoundTripperFunc {
		return func(*http.Request) (*http.Response, error) {
			return response(200, "text/event-stream", body("data: "+name+"\n\n")), nil
		}
	}
	parent := client(transport("http"), defgo.WithAdapter[http.RoundTripper](transport("other package")))
	child := parent.With(sse.WithClientTransport(transport("client")))
	for _, tc := range []struct {
		name   string
		client *defgo.Client
		opts   []sse.OpenOption
		want   string
	}{
		{"http fallback", parent, nil, "http"},
		{"client override", child, nil, "client"},
		{"call override", child, []sse.OpenOption{sse.WithTransport(transport("call"))}, "call"},
		{"parent isolated", parent, nil, "http"},
		{"nil client option", child.With(sse.WithClientTransport(nil)), nil, "client"},
		{"nil call option", child, []sse.OpenOption{sse.WithTransport(transport("call")), sse.WithTransport(nil)}, "call"},
		{"nil options fallback", parent.With(sse.WithClientTransport(nil)), []sse.OpenOption{sse.WithTransport(nil)}, "http"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := op().Open(t.Context(), tc.client, tc.opts...)
			if err != nil {
				t.Fatal(err)
			}
			if got := collect(t, stream); !reflect.DeepEqual(got, []string{tc.want}) {
				t.Fatal(got)
			}
		})
	}
}

func TestTransportRetainedAcrossReconnect(t *testing.T) {
	for _, callOverride := range []bool{false, true} {
		t.Run(fmt.Sprint(callOverride), func(t *testing.T) {
			var calls int
			rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return response(200, "text/event-stream", &trackedBody{reader: &chunks{parts: []string{"id: saved\ndata: first\n\n"}, tail: io.ErrUnexpectedEOF}}), nil
				}
				if r.Header.Get("Last-Event-ID") != "saved" {
					t.Error(r.Header)
				}
				return response(200, "text/event-stream", body("data: second\n\n")), nil
			})
			wrong := defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				t.Error("wrong transport")
				return nil, errors.New("wrong transport")
			})
			c := client(wrong, sse.WithClientTransport(rt))
			opts := []sse.OpenOption{sse.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Nanosecond, Jitter: -1})}
			if callOverride {
				c = c.With(sse.WithClientTransport(wrong))
				opts = append(opts, sse.WithTransport(rt))
			}
			stream, err := op().Open(t.Context(), c, opts...)
			if err != nil {
				t.Fatal(err)
			}
			if got := collect(t, stream); !reflect.DeepEqual(got, []string{"first", "second"}) || calls != 2 {
				t.Fatal(got, calls)
			}
		})
	}
}

func TestBindOptionsAndFaults(t *testing.T) {
	c := client(func(r *http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("data: "+r.Header.Get("X-Choice")+":"+r.Header.Get("Last-Event-ID")+":"+r.URL.Query().Get("input")+"\n\n")), nil
	})
	operation := sse.GET("input", sse.QuerySpec[string, string, apiError]{Path: "/events", Events: mux(), Builder: func(in string) (defgo.QueryPlacement, error) {
		return defgo.QueryPlacement{Query: url.Values{"input": {in}}}, nil
	}})
	defaults := []sse.OpenOption{sse.WithHeaders(http.Header{"X-Choice": {"default"}}), sse.WithLastEventID("default")}
	bound, bound0 := sse.Bind(c, operation, defaults...), sse.Bind0(c, op(), defaults...)
	defaults[0], defaults[1] = sse.WithHeaders(http.Header{"X-Choice": {"mutated"}}), sse.WithLastEventID("mutated")
	for _, override := range []bool{false, true, false} {
		var opts []sse.OpenOption
		want := "default:default:"
		if override {
			opts = []sse.OpenOption{sse.WithHeaders(http.Header{"X-Choice": {"call"}}), sse.WithLastEventID("call")}
			want = "call:call:"
		}
		stream, err := bound(t.Context(), "input", opts...)
		if err != nil {
			t.Fatal(err)
		}
		if got := collect(t, stream); !reflect.DeepEqual(got, []string{want + "input"}) {
			t.Fatal(got)
		}
		stream, err = bound0(t.Context(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		if got := collect(t, stream); !reflect.DeepEqual(got, []string{want}) {
			t.Fatal(got)
		}
	}
	for _, pair := range []struct {
		client *defgo.Client
		op     *sse.EventStreamOp[string, string, apiError]
		op0    *sse.EventStreamOp0[string, apiError]
	}{
		{nil, operation, op()}, {c, nil, nil}, {nil, nil, nil},
	} {
		stream, err := sse.Bind(pair.client, pair.op)(t.Context(), "")
		requireCode(t, err, defgo.FaultReqBuildFailed)
		if stream != nil {
			t.Fatal("stream on failure")
		}
		stream, err = sse.Bind0(pair.client, pair.op0)(t.Context())
		requireCode(t, err, defgo.FaultReqBuildFailed)
		if stream != nil {
			t.Fatal("stream on failure")
		}
	}
}
