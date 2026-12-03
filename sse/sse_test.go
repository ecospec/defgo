package sse_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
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

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/sse"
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

func body(s string) *trackedBody { return &trackedBody{reader: strings.NewReader(s)} }

func response(status int, media string, b io.ReadCloser) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {media}}, Body: b}
}

func client(rt defgo.RoundTripperFunc, opts ...defgo.ClientOption) *defgo.Client {
	return defgo.NewClient(append([]defgo.ClientOption{defgo.WithEndpoints("https://example.test/api"), defgo.WithTransport(rt)}, opts...)...)
}

func mux() *sse.EventMux[string] {
	return sse.NewEventMux[string]().OnText("", func(s string) string { return s })
}

func op() *sse.EventStreamOp[struct{}, string] {
	return sse.GET[struct{}, string]("/events", sse.WithMeta(map[string]any{"name": "events"}), sse.WithEvents(mux()))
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

func TestPOSTJSONAndMux(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || (r.URL.Path != "/api/chat/a%2Fb" && r.URL.EscapedPath() != "/api/chat/a%2Fb") {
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
	events := sse.NewEventMux[string]().
		OnJSON("delta", func(p payload) string { return p.Text }).
		OnText("done", func(s string) string { return s }).
		OnDefault(func(r sse.RawEvent) (string, error) { return r.Event + ":" + r.Data, nil })
	type chatIn struct {
		ID     string  `path:"id"`
		Source string  `header:"X-Source"`
		Body   payload `body:"json"`
	}
	operation := sse.POST[chatIn, string]("/chat/{id}",
		sse.WithMeta(map[string]any{"name": "chat"}),
		sse.WithMeta(map[string]any{"tag": "chat"}),
		sse.WithEvents(events),
	)
	c := defgo.NewClient(defgo.WithEndpoints(server.URL+"/api"), defgo.WithTransport(transport), defgo.WithHeaders(http.Header{"X-Source": {"base"}}))
	var meta defgo.ResponseMeta
	stream, err := operation.Open(t.Context(), c, chatIn{ID: "a/b", Source: "placement", Body: payload{Text: "prompt"}}, sse.WithHeaders(http.Header{"X-Source": {"open"}}), sse.WithResponseMeta(&meta))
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
	if operation.Meta()["name"] != "chat" || operation.Method() != "POST" || operation.Path() != "/chat/{id}" {
		t.Fatal("descriptors")
	}
	operation.Meta()["tag"] = "mutated"
	if operation.Meta()["tag"] != "chat" {
		t.Fatal("mutable meta")
	}
}

func TestInvalidEventsContinue(t *testing.T) {
	events := sse.NewEventMux[string]().OnJSON("", func(p payload) string { return p.Text })
	b := body("event: unknown\ndata: 1\n\ndata: broken\n\ndata: {\"text\":\"invalid\"}\n\nid: valid\ndata: {\"text\":\"ok\"}\n\n")
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	var invalid []sse.InvalidEvent
	stream, err := sse.GET[struct{}, string]("/", sse.WithMeta(map[string]any{"name": "typed"}), sse.WithEvents(events)).
		Open(t.Context(), c, struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { invalid = append(invalid, e) }))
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
		limit             int64
		wantMedia, wantSz bool
	}{
		{"HTML", "text/html", strings.Repeat("x", 100), 200, 0, true, false},
		{"bad MIME", "text/event-stream; broken", strings.Repeat("x", 100), 200, 0, true, false},
		{"status", "application/problem+json", `{"message":"no"}`, 400, 0, false, false},
		{"error limit", "application/json", `{"message":"too large"}`, 400, 8, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := body(tt.data)
			c := client(func(*http.Request) (*http.Response, error) { return response(tt.status, tt.media, b), nil }, defgo.WithMaxDrainBytes(7), defgo.WithMaxResponseBytes(tt.limit))
			var meta defgo.ResponseMeta
			stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithResponseMeta(&meta))
			if stream != nil {
				t.Fatal("stream on error")
			}
			if b.closed.Load() != 1 {
				t.Fatalf("closed %d", b.closed.Load())
			}
			if tt.wantMedia {
				if !errors.Is(err, defgo.ErrInvalidMediaType) || b.read.Load() > 7 {
					t.Fatalf("err=%v read=%d", err, b.read.Load())
				}
			} else if tt.wantSz {
				if !errors.Is(err, defgo.ErrBodyTooLarge) {
					t.Fatalf("expected ErrBodyTooLarge, got %v", err)
				}
			} else {
				httpErr, ok := errors.AsType[*defgo.HTTPError](err)
				if !ok || httpErr.StatusCode != 400 {
					t.Fatalf("err=%v", err)
				}
				var ae apiError
				if err := httpErr.DecodeJSON(&ae); err != nil || ae.Message != "no" {
					t.Fatal(ae, err)
				}
			}
			if meta.Status != tt.status || meta.Attempt != 1 || meta.CorrelationID == "" || meta.Headers.Get("Content-Type") != tt.media {
				t.Fatal(meta)
			}
		})
	}
}

func TestEarlyBreakAndSingleConsumer(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	b := body("data: one\n\ndata: two\n\n")
	var reqCtx context.Context
	c := client(func(r *http.Request) (*http.Response, error) {
		reqCtx = r.Context()
		return response(200, "text/event-stream", b), nil
	})
	stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithResponseMeta(nil))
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
		if err == nil || !strings.Contains(err.Error(), "already has a consumer") {
			t.Fatal(err)
		}
	}
}

func TestReconnectP2COutlierAndMiddleware(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	const bad = "https://bad.test"
	const healthy = "https://healthy.test"
	b := balancer.NewP2C(&balancer.P2COptions{PendingOnly: true, Outlier: &balancer.OutlierOptions{ConsecutiveFailures: 1, BaseEjectionTime: time.Hour}})
	held, err := b.Pick(balancer.PickInfo{Members: []balancer.EndpointMember{{URL: healthy, Weight: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Done(balancer.DoneInfo{})
	dropped := &trackedBody{reader: &chunks{parts: []string{"id: 41\nretry: 5\ndata: first\n\nid: 42\n\n"}, tail: io.ErrUnexpectedEOF}}
	good := body("id: 43\ndata: second\n\n")
	var calls, tokens, outerCalls int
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
	c := defgo.NewClient(
		defgo.WithEndpoints(bad, healthy),
		defgo.WithBalancer(wrapper),
		defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				outerCalls++
				info, ok := defgo.CallInfoFromContext(r.Context())
				if !ok || info.Kind != "sse" || info.Meta["name"] != "events" {
					t.Errorf("CallInfo=%+v ok=%v", info, ok)
				}
				return next.RoundTrip(r)
			})
		}),
		defgo.WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				tokens++
				r2 := r.Clone(r.Context())
				r2.Header.Set("Authorization", fmt.Sprintf("Bearer tok-%d", tokens))
				return next.RoundTrip(r2)
			})
		}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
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
		})),
	)
	stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithLastEventID("seed"), sse.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}))
	if err != nil {
		t.Fatal(err)
	}
	if len(ended) != 1 || len(done) != 0 {
		t.Fatal("pick lifecycle at open", ended, done)
	}
	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"first", "second"}) {
		t.Fatal(got)
	}
	if calls != 2 || tokens != 2 || outerCalls != 1 || dropped.closed.Load() != 1 || good.closed.Load() != 1 {
		t.Fatalf("calls=%d tokens=%d outer=%d close=%d/%d", calls, tokens, outerCalls, dropped.closed.Load(), good.closed.Load())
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
				policy.Budget = &defgo.RetryBudgetOptions{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Nanosecond}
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
			stream, err := op().Open(t.Context(), c, struct{}{})
			if tt.wantErr {
				if httpErr, ok := errors.AsType[*defgo.HTTPError](err); !ok || httpErr.StatusCode != 503 {
					t.Fatal(err)
				}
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

func checkBodyForm[In any](t *testing.T, name, contentType, wire string, isMultipart bool, in In) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		c := client(func(r *http.Request) (*http.Response, error) {
			var buf bytes.Buffer
			if r.Body != nil {
				if _, err := io.Copy(&buf, r.Body); err != nil {
					t.Fatal(err)
				}
				_ = r.Body.Close()
			}
			if isMultipart {
				if !strings.Contains(buf.String(), "hello") || !strings.HasPrefix(r.Header.Get("Content-Type"), contentType) {
					t.Fatal(buf.String(), r.Header)
				}
			} else if buf.String() != wire || r.Header.Get("Content-Type") != contentType {
				t.Fatal(buf.String(), r.Header)
			}
			return response(200, "text/event-stream", body("data: ok\n\n")), nil
		})
		operation := sse.POST[In, string]("/", sse.WithMeta(map[string]any{"name": "body"}), sse.WithEvents(mux()))
		stream, err := operation.Open(t.Context(), c, in)
		if err != nil {
			t.Fatal(err)
		}
		collect(t, stream)
		if operation.Method() != "POST" {
			t.Fatal(operation.Method())
		}
	})
}

func TestBodyFormsAndConstructors(t *testing.T) {
	checkBodyForm(t, "nil", "", "", false, struct{}{})
	checkBodyForm(t, "string", "text/plain; charset=utf-8", "text", false, struct {
		Body string `body:"raw"`
	}{Body: "text"})
	checkBodyForm(t, "bytes", "application/octet-stream", "raw", false, struct {
		Body []byte `body:"raw"`
	}{Body: []byte("raw")})
	checkBodyForm(t, "form", "application/x-www-form-urlencoded", "key=hello+world", false, struct {
		Body url.Values `body:"form"`
	}{Body: url.Values{"key": {"hello world"}}})
	checkBodyForm(t, "stream", "custom/type", "live", false, struct {
		Body defgo.StreamBody `body:"stream"`
	}{Body: defgo.StreamBody{Reader: body("live"), ContentType: "custom/type", ContentLength: 4}})
	checkBodyForm(t, "multipart", "multipart/form-data", "", true, struct {
		Body defgo.MultipartBody `body:"multipart"`
	}{Body: defgo.MultipartBody{Build: func(w *multipart.Writer) error { return w.WriteField("prompt", "hello") }}})
	type mpFields struct {
		Prompt string `form:"prompt"`
	}
	checkBodyForm(t, "multipart-struct", "multipart/form-data", "", true, struct {
		Body mpFields `body:"multipart"`
	}{Body: mpFields{Prompt: "hello"}})
}

func TestValidationAndNilArguments(t *testing.T) {
	c := client(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected transport")
		return nil, nil
	})
	var nilOp *sse.EventStreamOp[payload, string]
	if nilOp.Method() != "" || nilOp.Path() != "" || nilOp.Meta() != nil {
		t.Fatal("nil op should return zero accessors")
	}
	if _, err := nilOp.Open(t.Context(), c, payload{}); err == nil {
		t.Fatal("expected nil op error")
	}
	if _, err := op().Open(nil, c, struct{}{}); err == nil {
		t.Fatal("expected nil context error")
	}
	if _, err := op().Open(t.Context(), nil, struct{}{}); err == nil {
		t.Fatal("expected nil client error")
	}
	if _, err := op().Open(t.Context(), &defgo.Client{}, struct{}{}); err == nil {
		t.Fatal("expected zero client endpoint error")
	}

	// Constructor error checks.
	if _, err := sse.New[struct{}, string]("bad method", "/"); err == nil {
		t.Fatal("expected invalid HTTP method error")
	}
	if _, err := sse.New[struct{}, string]("GET", "../escape"); err == nil {
		t.Fatal("expected invalid path error")
	}
	if _, err := sse.New[struct{}, string]("GET", "/", sse.WithEvents(sse.NewEventMux[int]())); err == nil {
		t.Fatal("expected mismatched WithEvents type error")
	}
	if _, err := sse.New[int, string]("GET", "/"); err == nil {
		t.Fatal("expected compile failure for non-struct input")
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if _, err := sse.New[struct {
			Body string `body:"raw"`
		}, string](method, "/"); err == nil {
			t.Fatalf("expected %s body rejection error", method)
		}
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Define did not panic")
			}
		}()
		_ = sse.Define[struct{}, string]("GET", "../escape")
	}()

	noMuxOp := sse.GET[struct{}, string]("/")
	if _, err := noMuxOp.Open(t.Context(), c, struct{}{}); err == nil {
		t.Fatal("expected nil event mux error")
	}
	type pathIn struct {
		ID string `path:"id"`
	}
	missingPathOp := sse.GET[pathIn, string]("/{id}", sse.WithEvents(mux()))
	if _, err := missingPathOp.Open(t.Context(), c, pathIn{ID: ".."}); err == nil {
		t.Fatal("expected invalid path parameter error")
	}
	if _, err := sse.POST[*payload, string]("/", sse.WithEvents(mux())).Open(t.Context(), c, &payload{Text: "invalid"}); err == nil {
		t.Fatal("expected validator failure")
	}
	type reqPathIn struct {
		ID *string `path:"id"`
	}
	if _, err := sse.POST[reqPathIn, string]("/{id}", sse.WithEvents(mux())).Open(t.Context(), c, reqPathIn{}); err == nil {
		t.Fatal("expected build failure")
	}
	type anyJSONIn struct {
		Body any `body:"json"`
	}
	type streamIn struct {
		Body defgo.StreamBody `body:"stream"`
	}
	type multipartIn struct {
		Body defgo.MultipartBody `body:"multipart"`
	}
	for _, err := range []error{
		func() error {
			_, err := sse.POST[anyJSONIn, string]("/", sse.WithEvents(mux())).Open(t.Context(), c, anyJSONIn{Body: make(chan int)})
			return err
		}(),
		func() error {
			_, err := sse.POST[streamIn, string]("/", sse.WithEvents(mux())).Open(t.Context(), c, streamIn{})
			return err
		}(),
		func() error {
			_, err := sse.POST[multipartIn, string]("/", sse.WithEvents(mux())).Open(t.Context(), c, multipartIn{})
			return err
		}(),
		func() error {
			_, err := sse.POST[multipartIn, string]("/", sse.WithEvents(mux())).Open(t.Context(), c, multipartIn{Body: defgo.MultipartBody{Build: func(*multipart.Writer) error { return errors.New("bad multipart") }}})
			return err
		}(),
	} {
		if err == nil {
			t.Fatal("expected prepareBody failure")
		}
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
	defer defgotest.AssertNoGoroutineLeaks(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := op().Open(ctx, client(func(*http.Request) (*http.Response, error) { t.Fatal("transport on canceled ctx"); return nil, nil }), struct{}{})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	b := &blockingBody{done: make(chan struct{}), entered: make(chan struct{})}
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	stream, err := op().Open(ctx, c, struct{}{})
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
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt read")
	}
	for range 4 {
		wg.Go(func() { _ = stream.Close() })
	}
	wg.Wait()
}

func TestNoReconnectOnEOFBufferOrNonReplayable(t *testing.T) {
	for _, tt := range []struct {
		name       string
		input      io.Reader
		max        int
		streamBody bool
		wantErr    bool
		wantLimit  bool
	}{
		{"clean EOF", strings.NewReader("data: end\n\n"), 0, false, false, false},
		{"buffer", strings.NewReader(strings.Repeat("x", 100)), 8, false, true, true},
		{"nonreplayable", &chunks{tail: io.ErrUnexpectedEOF}, 0, true, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			c := client(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Body != nil {
					_, _ = io.Copy(io.Discard, r.Body)
					_ = r.Body.Close()
				}
				return response(200, "text/event-stream", io.NopCloser(tt.input)), nil
			})
			type streamOptIn struct {
				Body *defgo.StreamBody `body:"stream,omitzero"`
			}
			operation := sse.Define[streamOptIn, string](http.MethodPost, "/", sse.WithMeta(map[string]any{"name": "stream"}), sse.WithBufferSize(tt.max), sse.WithEvents(mux()))
			var in streamOptIn
			if tt.streamBody {
				in.Body = &defgo.StreamBody{Reader: body("input")}
			}
			stream, err := operation.Open(t.Context(), c, in, sse.WithMaxBufferSize(tt.max), sse.WithRetry(defgo.RetryOptions{MaxRetries: 2, Methods: []string{"POST"}, BaseDelay: time.Nanosecond}))
			if err != nil {
				t.Fatal(err)
			}
			var got error
			for _, err := range stream.Events() {
				if err != nil {
					got = err
				}
			}
			if (got != nil) != tt.wantErr || errors.Is(got, defgo.ErrBodyTooLarge) != tt.wantLimit || calls != 1 {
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
	defer defgotest.AssertNoGoroutineLeaks(t)
	b := &prefixThenBlock{prefix: strings.NewReader("id: visible\n\n"), blockingBody: blockingBody{done: make(chan struct{}), entered: make(chan struct{})}}
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	stream, err := op().Open(t.Context(), c, struct{}{})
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
	_ = stream.Close()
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
			stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}))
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
				if final == nil {
					t.Fatal("expected error")
				}
			} else if final != nil || len(got) != 4 {
				t.Fatal(got, final)
			}
		})
	}
}

func TestHandshakeTimeoutAndCancellation(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	c := client(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })
	if _, err := op().Open(t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: time.Millisecond})); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	c = client(func(r *http.Request) (*http.Response, error) { cancel(); return nil, r.Context().Err() })
	if _, err := op().Open(ctx, c, struct{}{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	c = client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("data: survives\n\n")), nil
	})
	stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: 10 * time.Millisecond}))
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
				if rc.Kind != "sse" || !rc.Retryable || rc.Attempt != 1 {
					t.Fatal(rc)
				}
				switch kind {
				case "false":
					return false, nil
				case "error":
					return false, errors.New("hook")
				case "panic":
					panic("hook boom")
				default:
					cancel()
					return true, nil
				}
			}}
			_, err := op().Open(ctx, c, struct{}{}, sse.WithRetry(policy))
			if err == nil || calls != 1 {
				t.Fatal(err, calls)
			}
			if kind == "panic" && !strings.Contains(err.Error(), "panic") {
				t.Fatal(err)
			}
			if kind == "canceled" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}

	// Overriding an existing EventMux handler replaces fast-path handler cleanly.
	m := sse.NewEventMux[string]().
		OnText("msg", func(s string) string { return "old:" + s }).
		OnText("msg", func(s string) string { return "new:" + s })
	s, err := sse.GET[struct{}, string]("/", sse.WithEvents(m)).Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("event: msg\ndata: hi\n\n")), nil
	}), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, s); !reflect.DeepEqual(got, []string{"new:hi"}) {
		t.Fatal(got)
	}
}

func TestQueryPlacementAndJSONOptions(t *testing.T) {
	type queryIn struct {
		ID string `path:"id"`
		Q  string `query:"q"`
		H  string `header:"X-Query"`
	}
	operation := sse.GET[queryIn, string]("/events/{id}",
		sse.WithMeta(map[string]any{"name": "query", "source": "test"}),
		sse.WithEvents(sse.NewEventMux[string]().OnJSON("", func(p payload) string { return p.Text })),
	)
	c := client(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/api/events/abc" || r.URL.Query().Get("q") != "hello world" || r.Header.Get("X-Query") != "yes" || r.Body != nil {
			t.Fatal(r)
		}
		return response(200, "text/event-stream", body("data: {\"text\":\"skip\",\"extra\":1}\n\ndata: {\"text\":\"ok\"}\n\n")), nil
	}, defgo.WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	invalid := 0
	stream, err := operation.Open(t.Context(), c, queryIn{ID: "abc", Q: "hello world", H: "yes"}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) {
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

func TestMuxFastPoolOverrideAndConcurrentStreams(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	// Non-fast OnJSON handler (second registered) + overriding fast OnJSON with OnText and back to a different Payload type.
	type altPayload struct {
		Count int `json:"count"`
	}
	m1 := sse.NewEventMux[string]().
		OnText("txt", func(s string) string { return "t:" + s }).
		OnJSON("json", func(p payload) string { return "j:" + p.Text })
	s1, err := sse.GET[struct{}, string]("/", sse.WithEvents(m1)).Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("event: txt\ndata: hi\n\nevent: json\ndata: {\"text\":\"yo\"}\n\n")), nil
	}), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, s1); !reflect.DeepEqual(got, []string{"t:hi", "j:yo"}) {
		t.Fatal(got)
	}

	mOver := sse.NewEventMux[string]().
		OnJSON("ev", func(p payload) string { return p.Text }).
		OnText("ev", func(s string) string { return "text:" + s })
	sOver, err := sse.GET[struct{}, string]("/", sse.WithEvents(mOver)).Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("event: ev\ndata: ok\n\n")), nil
	}), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, sOver); !reflect.DeepEqual(got, []string{"text:ok"}) {
		t.Fatal(got)
	}

	m2 := sse.NewEventMux[string]().
		OnJSON("ev", func(p payload) string { return p.Text }).
		OnText("ev", func(s string) string { return "text:" + s }).
		OnJSON("ev", func(a altPayload) string { return fmt.Sprintf("alt:%d", a.Count) })
	c2 := client(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-One") != "1" || r.Header.Get("X-Two") != "2" {
			t.Errorf("headers=%v", r.Header)
		}
		return response(200, "text/event-stream", body("event: ev\ndata: {\"count\":1}\n\nevent: ev\ndata: {\"count\":2}\n\n")), nil
	})
	op2 := sse.GET[struct{}, string]("/", sse.WithEvents(m2))
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			st, err := op2.Open(t.Context(), c2, struct{}{},
				sse.WithHeaders(http.Header{"X-One": {"1"}}),
				sse.WithHeaders(http.Header{"X-Two": {"2"}}),
			)
			if err != nil {
				t.Error(err)
				return
			}
			if got := collect(t, st); !reflect.DeepEqual(got, []string{"alt:1", "alt:2"}) {
				t.Errorf("got=%v", got)
			}
		})
	}
	wg.Wait()
}
