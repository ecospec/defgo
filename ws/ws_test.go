package ws

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

// Register before resources so their cleanup runs before this assertion.
func assertNoGoroutineLeaks(t *testing.T) {
	t.Helper()
	stacks := func() map[string]string {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		result := map[string]string{}
		for block := range strings.SplitSeq(string(buf[:n]), "\n\n") {
			fields := strings.Fields(block)
			if len(fields) > 1 {
				result[fields[1]] = block
			}
		}
		return result
	}
	before := stacks()
	t.Cleanup(func() {
		deadline := time.Now().Add(3 * time.Second)
		for {
			extra := stacks()
			for id := range before {
				delete(extra, id)
			}
			if len(extra) == 0 {
				return
			}
			if time.Now().After(deadline) {
				for _, stack := range extra {
					t.Errorf("leaked goroutine:\n%s", stack)
				}
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for test event")
		var zero T
		return zero
	}
}

func fastRetry() defgo.RetryOptions {
	return defgo.RetryOptions{MaxRetries: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, Jitter: -1}
}

type wireMessage struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

type roomInput struct {
	Room   string `path:"room"`
	Query  string `query:"q,omitzero"`
	Header string `header:"X-Tag,omitzero"`
	Local  string `defgo:"-"`
}

func (r roomInput) Validate() error {
	if r.Room == "" {
		return errors.New("room is required")
	}
	return nil
}

type invalidInput struct{}

func (invalidInput) Validate() error { return errors.New("invalid") }

type panicValidator struct{}

func (panicValidator) Validate() error { panic("validator") }

type panicText struct{}

func (panicText) MarshalText() ([]byte, error) { panic("text marshal") }

type readEvent struct {
	typ  MessageType
	data []byte
	err  error
}

type fakeConn struct {
	reads     chan readEvent
	writes    chan frame
	closed    chan struct{}
	once      sync.Once
	closeCode atomic.Int64
	write     func(context.Context, MessageType, []byte) error
}

func newFake() *fakeConn {
	return &fakeConn{reads: make(chan readEvent, 32), writes: make(chan frame, 32), closed: make(chan struct{})}
}

func (f *fakeConn) Read(ctx context.Context) (MessageType, []byte, error) {
	select {
	case e := <-f.reads:
		return e.typ, e.data, e.err
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-f.closed:
		return 0, nil, io.EOF
	}
}

func (f *fakeConn) Write(ctx context.Context, typ MessageType, data []byte) error {
	if f.write != nil {
		return f.write(ctx, typ, data)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.closed:
		return io.EOF
	case f.writes <- frame{typ, slices.Clone(data)}:
		return nil
	}
}

func (f *fakeConn) Close(code int, _ string) error {
	f.closeCode.Store(int64(code))
	return f.CloseNow()
}

func (f *fakeConn) CloseNow() error     { f.once.Do(func() { close(f.closed) }); return nil }
func (f *fakeConn) message(text string) { f.reads <- readEvent{typ: MessageText, data: []byte(text)} }
func (f *fakeConn) fail(err error)      { f.reads <- readEvent{err: err} }

func fakeDialer(f *fakeConn) Dialer {
	return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		return DialResponse{Conn: f, Status: 101, Headers: http.Header{"X-Test": {"yes"}}}, nil
	})
}

func fakeSession[In, Out any](t *testing.T, f *fakeConn, opts ...ConnectOption) *Session[In, Out] {
	t.Helper()
	op := Define[struct{}, In, Out]("/socket", WithMeta(map[string]any{"name": "fake"}))
	s, err := op.Connect(testContext(t), defgo.NewClient(defgo.WithEndpoints("http://example.test/api")), struct{}{}, append([]ConnectOption{WithDialer(fakeDialer(f))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestRealTypedRoundTrip(t *testing.T) {
	assertNoGoroutineLeaks(t)
	requests := make(chan *http.Request, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Clone(r.Context())
		w.Header().Set("X-Upgrade", "accepted")
		conn, err := acceptTestSocket(t, w, r, "chat")
		if err != nil {
			return
		}
		defer conn.CloseNow()
		typ, data, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var msg wireMessage
		if err = jsonv2.Unmarshal(data, &msg); err != nil {
			t.Error(err)
			return
		}
		msg.Text += "!"
		data, err = jsonv2.Marshal(msg)
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Write(r.Context(), typ, data)
		_ = conn.Close(StatusNormalClosure, "")
	}))
	t.Cleanup(server.Close)
	client := defgo.NewClient(
		defgo.WithEndpoints(server.URL+"/api"),
		defgo.WithHeaders(http.Header{"X-Base": {"base"}}),
		defgo.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: time.Second}),
	)
	op := Define[roomInput, wireMessage, wireMessage]("/rooms/{room}",
		WithMeta(map[string]any{"name": "room", "scope": "room"}),
		WithDefaultSubprotocols("chat"),
	)
	if op.Path() != "/rooms/{room}" || op.Meta()["name"] != "room" || op.Meta()["scope"] != "room" {
		t.Fatal("bad accessors")
	}
	meta := op.Meta()
	meta["scope"] = "changed"
	if op.Meta()["scope"] != "room" {
		t.Fatal("metadata not cloned")
	}
	s, err := op.Connect(testContext(t), client, roomInput{Room: "main", Query: "a b", Header: "tagged", Local: "ignored"}, WithHeaders(http.Header{"X-Call": {"call"}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	req := await(t, requests)
	if req.URL.Path != "/api/rooms/main" || req.URL.Query().Get("q") != "a b" || req.Header.Get("X-Base") != "base" || req.Header.Get("X-Tag") != "tagged" || req.Header.Get("X-Call") != "call" {
		t.Fatalf("bad request: %+v", req)
	}
	info := s.Info()
	if !strings.HasPrefix(info.URL, "ws://") || info.Endpoint != server.URL+"/api" || info.Attempt != 1 || info.Subprotocol != "chat" || info.CorrelationID == "" || info.Headers.Get("X-Upgrade") != "accepted" {
		t.Fatalf("bad info %+v", info)
	}
	info.Headers.Set("X-Upgrade", "mutated")
	if s.Info().Headers.Get("X-Upgrade") != "accepted" {
		t.Fatal("Info headers alias")
	}
	if err = s.Send(testContext(t), wireMessage{Type: "chat", Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	count := 0
	for msg, err := range s.Messages() {
		if err != nil {
			t.Fatal(err)
		}
		if msg.Text != "hello!" {
			t.Fatal(msg)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("count=%d", count)
	}

	opStructTag := Define[roomInput, wireMessage, wireMessage]("/rooms/{room}", WithMeta(map[string]any{"name": "tagged"}), WithMeta(map[string]any{"zero": true}))
	if opStructTag.Path() != "/rooms/{room}" || opStructTag.Meta()["name"] != "tagged" || opStructTag.Meta()["zero"] != true {
		t.Fatal("tagged accessors")
	}
	s0, err := opStructTag.Connect(testContext(t), client, roomInput{Room: "auto"}, WithSubprotocols("chat"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s0.Close() })
	req0 := await(t, requests)
	if req0.URL.Path != "/api/rooms/auto" || req0.URL.RawQuery != "" || req0.Header.Get("X-Tag") != "" {
		t.Fatalf("unexpected auto path %s query=%q header=%q", req0.URL.Path, req0.URL.RawQuery, req0.Header.Get("X-Tag"))
	}
	if err = s0.Send(testContext(t), wireMessage{Type: "chat", Text: "zero"}); err != nil {
		t.Fatal(err)
	}
	for msg, err := range s0.Messages() {
		if err != nil || msg.Text != "zero!" {
			t.Fatalf("%+v %v", msg, err)
		}
	}
}

func TestMiddlewaresReconnectAndContext(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b := newFake(), newFake()
	var calls atomic.Int64
	type contextKey struct{}
	type attemptRecord struct {
		info    defgo.CallInfo
		url     string
		headers http.Header
	}
	seen := make(chan attemptRecord, 2)
	var operations atomic.Int64
	opMW := func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			operations.Add(1)
			info, ok := defgo.CallInfoFromContext(r.Context())
			if !ok || info.Kind != "ws" || info.Meta["name"] != "auth" || info.Method != "GET" || info.Path != "/socket" {
				t.Errorf("bad CallInfo %+v ok=%v", info, ok)
			}
			r2 := r.Clone(context.WithValue(r.Context(), contextKey{}, "span"))
			r2.Header.Set("X-Outer", "outer")
			return next.RoundTrip(r2)
		})
	}
	dialerMW := func(next Dialer) Dialer {
		return DialerFunc(func(ctx context.Context, u string, opts DialOptions) (DialResponse, error) {
			info, ok := defgo.CallInfoFromContext(ctx)
			if !ok || info.Kind != "ws" || info.Meta["name"] != "auth" {
				t.Errorf("missing attempt CallInfo: %+v ok=%v", info, ok)
			}
			if info.Attempt == 1 && ctx.Value(contextKey{}) != "span" {
				t.Error("operation context lost on initial connect")
			}
			h := opts.Headers.Clone()
			h.Set("Authorization", fmt.Sprintf("Bearer tok-%d", info.Attempt))
			opts.Headers = h
			seen <- attemptRecord{info: info, url: u, headers: h.Clone()}
			return next.Dial(ctx, u, opts)
		})
	}
	client := defgo.NewClient(defgo.WithEndpoints("http://one.test/base", "http://two.test/base"), defgo.WithMiddleware(opMW))
	dial := DialerFunc(func(_ context.Context, u string, o DialOptions) (DialResponse, error) {
		n := calls.Add(1)
		if o.Headers.Get("Authorization") != fmt.Sprintf("Bearer tok-%d", n) || o.Headers.Get("X-Outer") != "outer" {
			t.Errorf("bad headers: %+v", o.Headers)
		}
		if !strings.HasPrefix(u, "ws://") || !strings.Contains(u, "/base/socket") {
			t.Error(u)
		}
		if n == 1 {
			return DialResponse{Conn: a}, nil
		}
		return DialResponse{Conn: b}, nil
	})
	event := make(chan ReconnectInfo, 1)
	s, err := Define[struct{}, string, string]("/socket", WithMeta(map[string]any{"name": "auth"})).
		Connect(testContext(t), client, struct{}{}, WithDialer(dial), WithDialerMiddleware(dialerMW), WithRetry(fastRetry()), WithOnReconnect(func(i ReconnectInfo) { event <- i }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	r1 := await(t, seen)
	a.fail(CloseError{Code: StatusServiceRestart})
	await(t, event)
	r2 := await(t, seen)
	if r1.info.Endpoint != "http://one.test/base" || r2.info.Endpoint != "http://two.test/base" || r1.info.Path != "/socket" || r1.info.Attempt != 1 || r2.info.Attempt != 2 || r1.info.CorrelationID == "" || r1.info.CorrelationID != r2.info.CorrelationID || operations.Load() != 1 {
		t.Fatalf("attempts %+v %+v", r1, r2)
	}
}

func TestDialerMiddlewareFailures(t *testing.T) {
	tests := []struct {
		name string
		mw   DialerMiddleware
	}{
		{"panic", func(Dialer) Dialer {
			return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) { panic("boom") })
		}},
		{"error", func(Dialer) Dialer {
			return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				return DialResponse{}, errors.New("boom")
			})
		}},
		{"nil conn", func(Dialer) Dialer {
			return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				return DialResponse{Status: 101}, nil
			})
		}},
		{"typed nil conn", func(Dialer) Dialer {
			return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				return DialResponse{Conn: (*fakeConn)(nil), Status: 101}, nil
			})
		}},
		{"http err status without HTTPError", func(Dialer) Dialer {
			return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				return DialResponse{Status: 403, Headers: http.Header{"X-Why": {"no"}}}, errors.New("rejected")
			})
		}},
		{"bare HTTPError missing Method and URL", func(Dialer) Dialer {
			return DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				return DialResponse{Status: 403}, &defgo.HTTPError{StatusCode: 403}
			})
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			client := defgo.NewClient(defgo.WithEndpoints("http://example.test/base"))
			_, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "guard"})).Connect(testContext(t), client, struct{}{}, WithDialer(DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				t.Error("inner dialer executed")
				return DialResponse{}, io.EOF
			})), WithDialerMiddleware(test.mw))
			if err == nil {
				t.Fatal("expected error")
			}
			if strings.Contains(test.name, "HTTPError") {
				httpErr, ok := errors.AsType[*defgo.HTTPError](err)
				if !ok || httpErr.StatusCode != 403 || httpErr.Method != "GET" || httpErr.URL == "" {
					t.Fatalf("expected enriched HTTPError, got %+v err=%v", httpErr, err)
				}
			}
		})
	}
}

func TestRealHTTPUpgradeRetry(t *testing.T) {
	for _, status := range []int{429, 503, 401, 500} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Retry-After", "0")
					w.Header().Set("X-Reject", "yes")
					http.Error(w, "busy", status)
					return
				}
				conn, err := acceptTestSocket(t, w, r, "")
				if err != nil {
					return
				}
				defer conn.CloseNow()
				_, _, _ = conn.Read(r.Context())
			}))
			t.Cleanup(server.Close)
			policy := fastRetry()
			seen := make(chan defgo.RetryContext, 1)
			policy.ShouldRetry = func(rc defgo.RetryContext) (bool, error) { seen <- rc; return rc.Retryable, nil }
			s, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "retry"})).Connect(testContext(t), defgo.NewClient(defgo.WithEndpoints(server.URL)), struct{}{}, WithRetry(policy))
			rc := await(t, seen)
			if rc.Status != status || rc.Headers.Get("X-Reject") != "yes" || rc.Endpoint != server.URL || rc.Kind != "ws" || rc.Attempt != 1 {
				t.Fatalf("bad retry context %+v", rc)
			}
			if status == 429 || status == 503 {
				if err != nil {
					t.Fatal(err)
				}
				s.Close()
				if !rc.HasRetryAfter || s.Info().Attempt != 2 || calls.Load() != 2 {
					t.Fatalf("retry failed %+v", rc)
				}
			} else {
				httpErr, ok := errors.AsType[*defgo.HTTPError](err)
				if !ok || httpErr.StatusCode != status || calls.Load() != 1 {
					t.Fatalf("err=%v calls=%d", err, calls.Load())
				}
			}
		})
	}
}

func TestRealTLSAndReadLimit(t *testing.T) {
	assertNoGoroutineLeaks(t)
	payload := strings.Repeat("x", 64<<10)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := acceptTestSocket(t, w, r, "")
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_ = conn.Write(r.Context(), MessageText, []byte(payload))
		_ = conn.Close(StatusNormalClosure, "")
	}))
	t.Cleanup(server.Close)
	c := defgo.NewClient(defgo.WithEndpoints(server.URL), defgo.WithTransport(server.Client().Transport))
	s, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "tls"})).Connect(testContext(t), c, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if !strings.HasPrefix(s.Info().URL, "wss://") {
		t.Fatal(s.Info())
	}
	for msg, err := range s.Messages() {
		if err != nil || msg != payload {
			t.Fatalf("large frame length %d: %v", len(msg), err)
		}
	}
}

func TestAttemptMiddlewareAppliesToDefaultDialer(t *testing.T) {
	assertNoGoroutineLeaks(t)
	gotHeader := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader <- r.Header.Get("X-Attempt-MW")
		conn, err := acceptTestSocket(t, w, r, "")
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_ = conn.Close(StatusNormalClosure, "")
	}))
	t.Cleanup(server.Close)
	c := defgo.NewClient(
		defgo.WithEndpoints(server.URL),
		defgo.WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				info, ok := defgo.CallInfoFromContext(r.Context())
				if !ok || info.Kind != "ws" {
					t.Errorf("missing ws CallInfo in AttemptMiddleware: %+v", info)
				}
				r2 := r.Clone(r.Context())
				r2.Header.Set("X-Attempt-MW", "applied")
				return next.RoundTrip(r2)
			})
		}),
	)
	s, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "mw"})).Connect(testContext(t), c, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if h := await(t, gotHeader); h != "applied" {
		t.Fatalf("X-Attempt-MW=%q", h)
	}
}

func TestConnectAndNewValidation(t *testing.T) {
	assertNoGoroutineLeaks(t)
	c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"))
	ctx := testContext(t)

	if _, err := New[struct{}, string, string]("../escape"); err == nil {
		t.Fatal("expected invalid path error")
	}
	if _, err := New[struct{}, string, string]("/", WithDefaultSubprotocols("bad proto")); err == nil {
		t.Fatal("expected bad default subprotocol error")
	}
	if _, err := New[struct {
		Body string `body:"raw"`
	}, string, string]("/"); err == nil || !strings.Contains(err.Error(), "cannot have a body") {
		t.Fatalf("expected body rejection error, got %v", err)
	}
	if _, err := New[int, string, string]("/"); err == nil {
		t.Fatal("expected struct input error")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Define did not panic")
			}
		}()
		_ = Define[struct{}, string, string]("../panic")
	}()

	op := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "valid"}), WithMeta(nil))
	options := []ConnectOption{
		WithDialer(nil),
		WithDialer(DialerFunc(nil)),
		WithDialerMiddleware(nil),
		WithSubprotocols(""),
		WithSubprotocols("a", "a"),
		WithSubprotocols("a b"),
		WithSubprotocols("a\x7f"),
		WithSubprotocols("a\n"),
		WithMaxIncomingQueueSize(-1),
		WithMaxOutgoingQueueSize(-1),
		WithHeartbeat(HeartbeatConfig[string, string]{}),
		WithHeartbeat(HeartbeatConfig[int, string]{Message: func() string { return "ping" }, IsAck: func(int) bool { return true }}),
		WithHeartbeat(HeartbeatConfig[string, string]{Interval: -1, Message: func() string { return "ping" }, IsAck: func(string) bool { return true }}),
	}
	for _, opt := range options[:2] {
		if _, err := op.Connect(ctx, c, struct{}{}, opt); err == nil {
			t.Fatal("expected nil dialer error")
		}
	}
	for _, opt := range options[3:] {
		if _, err := op.Connect(ctx, c, struct{}{}, opt); err == nil {
			t.Fatal("expected Connect option validation error")
		}
	}
	if _, err := op.Connect(nil, c, struct{}{}); err == nil {
		t.Fatal("expected nil ctx error")
	}
	if _, err := op.Connect(ctx, nil, struct{}{}); err == nil {
		t.Fatal("expected nil client error")
	}
	var nilGeneric *WebSocketOp[int, string, string]
	if _, err := nilGeneric.Connect(ctx, c, 1); err == nil {
		t.Fatal("expected nil op error")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := op.Connect(canceled, c, struct{}{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := Define[invalidInput, string, string]("/").Connect(ctx, c, invalidInput{}); err == nil {
		t.Fatal("expected invalidInput validation error")
	}
	if _, err := Define[panicValidator, string, string]("/").Connect(ctx, c, panicValidator{}); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("expected panicValidator error, got %v", err)
	}
	type badPathIn struct {
		ID string `path:"id"`
	}
	if _, err := Define[badPathIn, string, string]("/{id}").Connect(ctx, c, badPathIn{ID: ".."}); err == nil {
		t.Fatal("expected Connect path expand error")
	}
	type panicIn struct {
		Q panicText `query:"q"`
	}
	if _, err := Define[panicIn, string, string]("/").Connect(ctx, c, panicIn{}); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("expected Connect panic error, got %v", err)
	}
	type missingPath struct {
		ID *string `path:"id"`
	}
	if _, err := Define[missingPath, string, string]("/{id}").Connect(ctx, c, missingPath{}); err == nil {
		t.Fatal("expected compiled Build error")
	}
}

func TestPhysicalConnectionAccounting(t *testing.T) {
	for _, code := range []StatusCode{1000, 1001, 1006, 1012, 1013} {
		t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			a, b := newFake(), newFake()
			var mu sync.Mutex
			var events []string
			var outcomes []balancer.DoneInfo
			record := func(event string) { mu.Lock(); events = append(events, event); mu.Unlock() }
			var picks atomic.Int64
			picker := balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
				n := picks.Add(1)
				record(fmt.Sprintf("pick-%d", n))
				return balancer.PickResult{Endpoint: info.Members[0].URL, Start: func() { record(fmt.Sprintf("start-%d", n)) }, End: func(d balancer.DoneInfo) {
					if !d.Attempted || d.Code != "" {
						t.Errorf("bad handshake %+v", d)
					}
					record(fmt.Sprintf("end-%d", n))
				}, Done: func(d balancer.DoneInfo) {
					mu.Lock()
					events = append(events, fmt.Sprintf("done-%d", n))
					outcomes = append(outcomes, d)
					mu.Unlock()
				}}, nil
			})
			var calls atomic.Int64
			d := DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				if calls.Add(1) == 1 {
					return DialResponse{Conn: a, Status: 101}, nil
				}
				return DialResponse{Conn: b, Status: 101}, nil
			})
			reconnected := make(chan ReconnectInfo, 1)
			c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"), defgo.WithBalancer(picker))
			s, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "account"})).Connect(testContext(t), c, struct{}{}, WithDialer(d), WithRetry(fastRetry()), WithOnReconnect(func(i ReconnectInfo) { reconnected <- i }))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			mu.Lock()
			if !slices.Equal(events, []string{"pick-1", "start-1", "end-1"}) {
				t.Error(events)
			}
			mu.Unlock()
			a.fail(CloseError{Code: code})
			if code == 1000 {
				await(t, s.done)
			} else {
				await(t, reconnected)
			}
			s.Close()
			mu.Lock()
			defer mu.Unlock()
			want := []string{"pick-1", "start-1", "end-1", "done-1"}
			if code != 1000 {
				want = append(want, "pick-2", "start-2", "end-2", "done-2")
			}
			if !slices.Equal(events, want) {
				t.Fatal(events)
			}
			expected := balancer.PickFaultUnreachable
			if code == 1000 {
				expected = balancer.PickFaultOK
			}
			if code == 1012 || code == 1013 {
				expected = balancer.PickFaultUnavailable
			}
			if outcomes[0].Code != expected {
				t.Fatalf("outcome %+v", outcomes[0])
			}
			if len(outcomes) == 2 && outcomes[1].Code != balancer.PickFaultOK {
				t.Fatalf("cancel outcome %+v", outcomes[1])
			}
		})
	}
}

func TestAttemptTimeoutAndInitialRetry(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	var calls atomic.Int64
	var dialContexts []context.Context
	policy := fastRetry()
	policy.AttemptTimeout = 10 * time.Millisecond
	d := DialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
		dialContexts = append(dialContexts, ctx)
		if calls.Add(1) == 1 {
			<-ctx.Done()
			return DialResponse{}, ctx.Err()
		}
		return DialResponse{Conn: f}, nil
	})
	s := fakeSession[string, string](t, f, WithDialer(d), WithRetry(policy))
	if s.Info().Attempt != 2 || len(dialContexts) != 2 {
		t.Fatal(s.Info())
	}
	for _, ctx := range dialContexts {
		if ctx.Err() == nil {
			t.Fatal("handshake context not canceled")
		}
	}
	if s.ctx.Err() != nil {
		t.Fatal("handshake cancellation killed session")
	}
	if err := s.Send(testContext(t), "still connected"); err != nil {
		t.Fatal(err)
	}
	await(t, f.writes)
}

func TestRetryHooksCapAndBudget(t *testing.T) {
	for _, mode := range []string{"no-retries", "retry-after-cap", "budget-exhausted", "hook-error", "hook-panic", "observer-panic"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			a, b := newFake(), newFake()
			var calls atomic.Int64
			policy := fastRetry()
			switch mode {
			case "no-retries":
				policy.NoRetries = true
			case "retry-after-cap":
				policy.MaxRetryAfter = time.Millisecond
			case "budget-exhausted":
				policy.Budget = &defgo.RetryBudgetOptions{MinRetriesPerSecond: 1, PercentCanRetry: -1, TTL: 100 * time.Millisecond}
			case "hook-error":
				policy.ShouldRetry = func(defgo.RetryContext) (bool, error) { return false, errors.New("hook err") }
			case "hook-panic":
				policy.ShouldRetry = func(defgo.RetryContext) (bool, error) { panic("hook") }
			}
			d := DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				n := calls.Add(1)
				if mode == "retry-after-cap" {
					return DialResponse{Status: 503, Headers: http.Header{"Retry-After": {"100"}}}, io.EOF
				}
				if n == 1 {
					return DialResponse{Conn: a}, nil
				}
				return DialResponse{Conn: b}, nil
			})
			c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"), defgo.WithRetry(policy))
			op := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "hooks"}))
			s, err := op.Connect(testContext(t), c, struct{}{}, WithDialer(d), WithRetry(policy), WithOnReconnect(func(ReconnectInfo) {
				if mode == "observer-panic" {
					panic("observer")
				}
			}))
			if mode == "retry-after-cap" {
				if _, ok := errors.AsType[*defgo.HTTPError](err); !ok || calls.Load() != 1 {
					t.Fatalf("err=%v calls=%d", err, calls.Load())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			a.fail(io.EOF)
			await(t, s.done)
			for _, err := range s.Messages() {
				if err == nil {
					t.Fatal("expected error")
				}
				if mode == "hook-error" && (errors.Unwrap(err) == nil || !strings.Contains(err.Error(), "retry hook failed")) {
					t.Fatalf("expected wrapped terminalError, got %v", err)
				}
			}
		})
	}
}

func TestOuterMiddlewareVetoClosesConnection(t *testing.T) {
	for _, mode := range []string{"error", "skip", "canceled-after", "resp-with-body-error"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()
			mw := func(next http.RoundTripper) http.RoundTripper {
				return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					if mode == "skip" {
						return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
					}
					resp, err := next.RoundTrip(r)
					if err != nil {
						return resp, err
					}
					switch mode {
					case "canceled-after":
						cancel()
						return resp, nil
					case "resp-with-body-error":
						return &http.Response{StatusCode: 500, Body: io.NopCloser(strings.NewReader("err"))}, errors.New("veto")
					default:
						return nil, errors.New("veto")
					}
				})
			}
			c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"), defgo.WithMiddleware(mw))
			_, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "veto"})).Connect(ctx, c, struct{}{}, WithDialer(fakeDialer(f)))
			if err == nil {
				t.Fatal("expected error")
			}
			if mode != "skip" {
				await(t, f.closed)
			}
		})
	}
}

func TestHandshakeFailureReleasesPick(t *testing.T) {
	assertNoGoroutineLeaks(t)
	var events []string
	var outcome balancer.DoneInfo
	picker := balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
		return balancer.PickResult{Endpoint: info.Members[0].URL, Start: func() { events = append(events, "start") }, End: func(d balancer.DoneInfo) { events = append(events, "end"); outcome = d }, Done: func(d balancer.DoneInfo) {
			events = append(events, "done")
			if d != outcome {
				t.Error("End/Done disagree")
			}
		}}, nil
	})
	c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"), defgo.WithBalancer(picker))
	policy := fastRetry()
	policy.NoRetries = true
	_, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "failure"})).Connect(testContext(t), c, struct{}{}, WithRetry(policy), WithDialer(DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		return DialResponse{Status: 503, Headers: http.Header{"Retry-After": {"0"}}}, io.EOF
	})))
	if httpErr, ok := errors.AsType[*defgo.HTTPError](err); !ok || httpErr.StatusCode != 503 {
		t.Fatalf("expected 503 HTTPError, got %v", err)
	}
	if !slices.Equal(events, []string{"start", "end", "done"}) || !outcome.Attempted || outcome.Code != balancer.PickFaultUnavailable || outcome.Status != 503 {
		t.Fatalf("%v %+v", events, outcome)
	}
}

func TestDialerMiddlewareOrderAndFailureClosesSocket(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	var order []string
	mw1 := func(next Dialer) Dialer {
		return DialerFunc(func(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
			order = append(order, "mw1")
			return next.Dial(ctx, u, o)
		})
	}
	mw2 := func(next Dialer) Dialer {
		return DialerFunc(func(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
			order = append(order, "mw2")
			resp, err := next.Dial(ctx, u, o)
			if err != nil {
				return DialResponse{}, err
			}
			return resp, errors.New("reject after dial")
		})
	}
	c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"))
	_, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "afterdial"})).Connect(testContext(t), c, struct{}{}, WithDialer(fakeDialer(f)), WithDialerMiddleware(mw1, mw2))
	if err == nil || !slices.Equal(order, []string{"mw1", "mw2"}) {
		t.Fatalf("err=%v order=%v", err, order)
	}
	await(t, f.closed)
}

func TestInvalidOperationContinuations(t *testing.T) {
	for _, twice := range []bool{false, true} {
		t.Run(strconv.FormatBool(twice), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			var calls int
			c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"), defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
				return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					if !twice {
						return next.RoundTrip(nil)
					}
					if _, err := next.RoundTrip(r); err != nil {
						return nil, err
					}
					return next.RoundTrip(r)
				})
			}))
			s, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "continuation"})).Connect(t.Context(), c, struct{}{}, WithDialer(DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				calls++
				return DialResponse{Conn: f}, nil
			})))
			if err == nil || s != nil {
				t.Fatalf("s=%v err=%v", s, err)
			}
			want := 0
			if twice {
				want = 1
				await(t, f.closed)
			}
			if calls != want {
				t.Fatalf("dial calls = %d, want %d", calls, want)
			}
		})
	}
}

func TestPickCodeAndEdgeCases(t *testing.T) {
	if got := pickCode(&net.DNSError{Err: "timeout", IsTimeout: true}, nil, 0); got != balancer.PickFaultTimeout {
		t.Fatalf("got %q", got)
	}
	if got := pickCode(&defgo.HTTPError{StatusCode: 502}, nil, 502); got != balancer.PickFaultHTTP {
		t.Fatalf("got %q", got)
	}
	if got := pickCode(&defgo.HTTPError{StatusCode: 400}, nil, 400); got != balancer.PickFaultOK {
		t.Fatalf("got %q", got)
	}
	if got := pickCode(terminalError{cause: io.EOF}, nil, 0); got != balancer.PickFaultOK {
		t.Fatalf("got %q", got)
	}
	// ResolveEndpointURL error via bare non-matching or ws:// -> ResolveWSURL rejects ftp? Wait ResolveWSURL accepts http/https/ws/wss.
	// Parent cancellation before attempt & pick failure:
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := Session[string, string]{ctx: ctx}
	if p, err := s.attempt(t.Context()); !errors.Is(err, context.Canceled) || p != nil || s.totalAttempt != 0 {
		t.Fatalf("p=%v err=%v", p, err)
	}
	pCtxCanceled := Session[string, string]{ctx: t.Context()}
	if p, err := pCtxCanceled.attempt(ctx); !errors.Is(err, context.Canceled) || p != nil {
		t.Fatalf("p=%v err=%v", p, err)
	}
	cause := errors.New("picker failed")
	c := defgo.NewClient(defgo.WithEndpoints("http://fake.test"), defgo.WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
		return balancer.PickResult{}, cause
	})))
	s.ctx, s.cr = t.Context(), wire.ExtractClient(c)
	if p, err := s.attempt(t.Context()); !errors.Is(err, cause) || p != nil || s.totalAttempt != 1 {
		t.Fatalf("p=%v err=%v", p, err)
	}
	// ResolveEndpointURL error in attempt via invalid relPath, and parentCtx canceled during dial.
	cBadResolve := defgo.NewClient(defgo.WithEndpoints("http://fake.test"))
	sBadPath := Session[string, string]{ctx: t.Context(), cr: wire.ExtractClient(cBadResolve), relPath: "../escape"}
	if p, err := sBadPath.attempt(t.Context()); err == nil || p != nil {
		t.Fatalf("expected ResolveEndpointURL error, got p=%v err=%v", p, err)
	}
	parentCtx, cancelParent := context.WithCancel(t.Context())
	sParentCancel := Session[string, string]{
		ctx:     t.Context(),
		cr:      wire.ExtractClient(cBadResolve),
		headers: make(http.Header),
		options: connectOptions{dialer: DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
			cancelParent()
			return DialResponse{Conn: newFake()}, nil
		})},
	}
	if p, err := sParentCancel.attempt(parentCtx); !errors.Is(err, context.Canceled) || p != nil {
		t.Fatalf("expected parentCtx cancellation, got p=%v err=%v", p, err)
	}
	// LogicalBaseURL fallback when client has no valid endpoints.
	if _, err := Define[struct{}, string, string]("/").Connect(t.Context(), &defgo.Client{}, struct{}{}); err == nil {
		t.Fatal("expected empty client pick error")
	}
	// parentCtx canceled before retry and during backoff:
	sRetry := Session[string, string]{ctx: t.Context(), policy: wire.ExtractClient(defgo.NewClient(defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Hour, MaxDelay: time.Hour}))).Retry}
	if err := sRetry.retry(ctx, io.EOF, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// HTTPError with delay == 0 & non-retryable terminalError in retry:
	if err := sRetry.retry(t.Context(), terminalError{cause: io.EOF}, 0); err == nil {
		t.Fatal("expected terminalError")
	}
	// Reconnect HTTP error via Retry-After = 0 covers Delay=0 & retry after 503.
	attempt := 0
	sRA := Session[string, string]{
		ctx:     t.Context(),
		policy:  wire.ExtractClient(defgo.NewClient(defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}))).Retry,
		headers: make(http.Header),
	}
	_ = sRA.retry(t.Context(), &defgo.HTTPError{StatusCode: 503, Header: http.Header{"Retry-After": {"0"}}}, 0)
	_ = attempt
}

func TestRetryCanceledDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		pCtx, pCancel := context.WithCancel(t.Context())
		defer pCancel()
		policy := wire.ExtractClient(defgo.NewClient(defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Hour, MaxDelay: time.Hour}))).Retry
		s := Session[string, string]{ctx: ctx, policy: policy}
		result := make(chan error, 1)
		go func() { result <- s.retry(pCtx, io.EOF, 0) }()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("retry returned before cancellation: %v", err)
		default:
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}

		// Also verify parentCtx canceling during backoff.
		ctx2 := t.Context()
		pCtx2, pCancel2 := context.WithCancel(t.Context())
		s2 := Session[string, string]{ctx: ctx2, policy: policy}
		result2 := make(chan error, 1)
		go func() { result2 <- s2.retry(pCtx2, io.EOF, 0) }()
		synctest.Wait()
		pCancel2()
		if err := <-result2; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
