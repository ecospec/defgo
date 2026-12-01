package ws

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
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
func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal("condition never became true")
		}
		time.Sleep(time.Millisecond)
	}
}
func requireCode(t *testing.T, err error, code defgo.FaultCode) {
	t.Helper()
	if got := defgo.CodeOf(err); got != code {
		t.Fatalf("code=%q, want %q; error=%v", got, code, err)
	}
}
func fastRetry() defgo.RetryOptions {
	return defgo.RetryOptions{MaxRetries: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, Jitter: -1}
}

type wireMessage struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}
type roomInput struct{ Room string }

func (r roomInput) Validate() error {
	if r.Room == "" {
		return errors.New("room is required")
	}
	return nil
}

type checkedMessage struct {
	Value int `json:"value"`
}

func (m *checkedMessage) Validate() error {
	if m.Value < 0 {
		return errors.New("negative value")
	}
	return nil
}

type invalidInput struct{}

func (invalidInput) Validate() error { return errors.New("invalid") }

type panicMarshal struct{}

func (panicMarshal) MarshalJSON() ([]byte, error) { panic("marshal panic") }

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
func fakeDialer(f *fakeConn) WSDialer {
	return WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		return DialResponse{Conn: f, Status: 101, Headers: http.Header{"X-Test": {"yes"}}}, nil
	})
}
func fakeSession[In, Out any](t *testing.T, f *fakeConn, opts ...ConnectOption) *Session[In, Out] {
	t.Helper()
	op := DefineWebSocket0[In, Out]("fake", Spec0[In, Out]{Path: "/socket"})
	s, err := op.Connect(testContext(t), defgo.NewClient(defgo.WithEndpoint("http://example.test/api")), append([]ConnectOption{WithDialer(fakeDialer(f))}, opts...)...)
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
	client := defgo.NewClient(defgo.WithEndpoint(server.URL+"/api"), defgo.WithHeaders(http.Header{"X-Base": {"base"}}), defgo.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: time.Second}))
	op := DefineWebSocket[roomInput, wireMessage, wireMessage]("room", Spec[roomInput, wireMessage, wireMessage]{Path: "/rooms/:room", Meta: map[string]any{"scope": "room"}, Subprotocols: []string{"chat"}, Builder: func(in roomInput) (defgo.WSPlacement, error) {
		return defgo.WSPlacement{Path: map[string]string{"room": in.Room}, Query: url.Values{"q": {"a b"}}, Headers: http.Header{"X-Builder": {"builder"}}}, nil
	}})
	if op.Name() != "room" || op.Path() != "/rooms/:room" || op.Meta()["scope"] != "room" {
		t.Fatal("bad accessors")
	}
	meta := op.Meta()
	meta["scope"] = "changed"
	if op.Meta()["scope"] != "room" {
		t.Fatal("metadata not cloned")
	}
	s, err := op.Connect(testContext(t), client, roomInput{"main"}, WithHeaders(http.Header{"X-Call": {"call"}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	req := await(t, requests)
	if req.URL.Path != "/api/rooms/main" || req.URL.Query().Get("q") != "a b" || req.Header.Get("X-Base") != "base" || req.Header.Get("X-Builder") != "builder" || req.Header.Get("X-Call") != "call" {
		t.Fatalf("bad request: %+v", req)
	}
	info := s.Info()
	if !strings.HasPrefix(info.URL, "ws://") || info.Endpoint != server.URL+"/api" || info.Attempt != 1 || info.Subprotocol != "chat" || info.CorrelationID == "" || info.Conn == nil || info.Headers.Get("X-Upgrade") != "accepted" {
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
	op0 := DefineWebSocket0[wireMessage, wireMessage]("zero", Spec0[wireMessage, wireMessage]{Path: "/zero", Meta: map[string]any{"zero": true}})
	if op0.Name() != "zero" || op0.Path() != "/zero" || op0.Meta()["zero"] != true {
		t.Fatal("zero accessors")
	}
	s0, err := op0.Connect(testContext(t), client, WithSubprotocols("chat"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s0.Close() })
	if err = s0.Send(testContext(t), wireMessage{Type: "chat", Text: "zero"}); err != nil {
		t.Fatal(err)
	}
	for msg, err := range s0.Messages() {
		if err != nil || msg.Text != "zero!" {
			t.Fatalf("%+v %v", msg, err)
		}
	}
}
func heartbeat() HeartbeatConfig[wireMessage, wireMessage] {
	return HeartbeatConfig[wireMessage, wireMessage]{Interval: 5 * time.Millisecond, Timeout: 100 * time.Millisecond, Message: func() wireMessage { return wireMessage{Type: "ping"} }, IsAck: func(m wireMessage) bool { return m.Type == "pong" }}
}
func heartbeatServer(t *testing.T, blackhole bool) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := acceptTestSocket(t, w, r, "")
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, _, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if blackhole {
				continue
			}
			if err = conn.Write(r.Context(), MessageText, []byte(`{"type":"pong"}`)); err != nil {
				return
			}
			if err = conn.Write(r.Context(), MessageText, []byte(`{"type":"chat","text":"hi"}`)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	return server
}
func TestRealHeartbeatACKs(t *testing.T) {
	assertNoGoroutineLeaks(t)
	server := heartbeatServer(t, false)
	op := DefineWebSocket0[wireMessage, wireMessage]("heartbeat", Spec0[wireMessage, wireMessage]{Heartbeat: new(heartbeat())})
	s, err := op.Connect(testContext(t), defgo.NewClient(defgo.WithEndpoint(server.URL)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	n := 0
	for msg, err := range s.Messages() {
		if err != nil {
			t.Fatal(err)
		}
		if msg.Type != "chat" || msg.Text != "hi" {
			t.Fatalf("ACK escaped: %+v", msg)
		}
		n++
		if n == 30 {
			break
		}
	}
	if s.Info().Attempt != 1 {
		t.Fatal("heartbeat unexpectedly reconnected")
	}
}
func TestRealHeartbeatFailover(t *testing.T) {
	for _, mode := range []string{"pick-first", "p2c"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			bad, good := heartbeatServer(t, true), heartbeatServer(t, false)
			var picker balancer.Balancer = balancer.NewPickFirst(nil)
			if mode == "p2c" {
				picker = balancer.NewP2C(&balancer.P2COptions{Outlier: &balancer.OutlierOptions{ConsecutiveFailures: 1, BaseEjectionTime: time.Second}})
			}
			// Seed the first physical pick deterministically while retaining P2C/Outlier callbacks.
			var picks atomic.Int64
			wrapped := balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
				if picks.Add(1) == 1 && mode == "p2c" {
					info.Members = info.Members[:1]
				}
				return picker.Pick(info)
			})
			client := defgo.NewClient(defgo.WithEndpoints(bad.URL, good.URL), defgo.WithBalancer(wrapped), defgo.WithRetry(fastRetry()))
			events := make(chan ReconnectInfo, 1)
			hb := heartbeat()
			hb.Timeout = 20 * time.Millisecond
			op := DefineWebSocket0[wireMessage, wireMessage]("failover", Spec0[wireMessage, wireMessage]{Heartbeat: &hb, OnReconnect: func(info ReconnectInfo) { events <- info }})
			s, err := op.Connect(testContext(t), client)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			event := await(t, events)
			requireCode(t, event.Err, defgo.FaultNetUnreachable)
			if event.Endpoint != good.URL || event.Attempt != 2 || !strings.Contains(event.Err.Error(), "heartbeat timeout") {
				t.Fatalf("bad reconnect %+v", event)
			}
			if info := s.Info(); info.Endpoint != good.URL || info.Attempt != 2 || info.CorrelationID != event.CorrelationID {
				t.Fatalf("bad info %+v", info)
			}
			for msg, err := range s.Messages() {
				if err != nil || msg.Text != "hi" {
					t.Fatalf("%+v %v", msg, err)
				}
				break
			}
		})
	}
}

func TestOutgoingQueueFIFO(t *testing.T) {
	assertNoGoroutineLeaks(t)
	first, second := newFake(), newFake()
	dialStarted, releaseDial := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	dial := WSDialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
		if calls.Add(1) == 1 {
			return DialResponse{Conn: first, Status: 101}, nil
		}
		close(dialStarted)
		select {
		case <-releaseDial:
			return DialResponse{Conn: second, Status: 101}, nil
		case <-ctx.Done():
			return DialResponse{}, ctx.Err()
		}
	})
	reconnected := make(chan ReconnectInfo, 1)
	s := fakeSession[string, string](t, first, WithDialer(dial), WithRetry(fastRetry()), WithMaxOutgoingQueueSize(2), WithOnReconnect(func(i ReconnectInfo) { reconnected <- i }))
	first.fail(io.EOF)
	await(t, dialStarted)
	if err := s.Send(testContext(t), "one"); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(testContext(t), "two"); err != nil {
		t.Fatal(err)
	}
	requireCode(t, s.Send(testContext(t), "overflow"), defgo.FaultCapBufferExceeded)
	close(releaseDial)
	await(t, reconnected)
	if err := s.Send(testContext(t), "three"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"one", "two", "three"} {
		if got := await(t, second.writes); string(got.data) != want {
			t.Fatalf("got %s want %s", got.data, want)
		}
	}
}
func TestNoOutgoingBufferAndFlushConcurrency(t *testing.T) {
	for _, limit := range []int{0, 3} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			a, b := newFake(), newFake()
			dialing, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int64
			firstWrite, finishWrite := make(chan struct{}), make(chan struct{})
			var writing atomic.Int64
			b.write = func(ctx context.Context, typ MessageType, data []byte) error {
				if writing.Add(1) == 1 {
					close(firstWrite)
					select {
					case <-finishWrite:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				b.writes <- frame{typ, slices.Clone(data)}
				return nil
			}
			d := WSDialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
				if calls.Add(1) == 1 {
					return DialResponse{Conn: a}, nil
				}
				close(dialing)
				select {
				case <-release:
					return DialResponse{Conn: b}, nil
				case <-ctx.Done():
					return DialResponse{}, ctx.Err()
				}
			})
			s := fakeSession[string, string](t, a, WithDialer(d), WithRetry(fastRetry()), WithMaxOutgoingQueueSize(limit))
			a.fail(io.EOF)
			await(t, dialing)
			err := s.Send(testContext(t), "a")
			if limit == 0 {
				requireCode(t, err, defgo.FaultCapBufferExceeded)
				close(release)
				s.Close()
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			close(release)
			await(t, firstWrite)
			// A send during a blocked flush must buffer without waiting on network I/O.
			sent := make(chan error, 1)
			go func() { sent <- s.Send(testContext(t), "b") }()
			if err = await(t, sent); err != nil {
				t.Fatal(err)
			}
			close(finishWrite)
			for _, want := range []string{"a", "b"} {
				if got := await(t, b.writes); string(got.data) != want {
					t.Fatal(string(got.data))
				}
			}
		})
	}
}
func TestIncomingQueueOverflow(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	var dials atomic.Int64
	s := fakeSession[string, string](t, f, WithMaxIncomingQueueSize(2), WithRetry(fastRetry()), WithDialer(WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		dials.Add(1)
		return DialResponse{Conn: f}, nil
	})))
	for _, msg := range []string{"one", "two", "three"} {
		f.message(msg)
	}
	await(t, s.done)
	if len(s.incoming) != 2 {
		t.Fatalf("queue size %d", len(s.incoming))
	}
	var msgs []string
	var terminal error
	for msg, err := range s.Messages() {
		if err != nil {
			terminal = err
		} else {
			msgs = append(msgs, msg)
		}
	}
	if !slices.Equal(msgs, []string{"one", "two"}) {
		t.Fatal(msgs)
	}
	requireCode(t, terminal, defgo.FaultCapBufferExceeded)
	if !errors.Is(terminal, defgo.ErrBufferExceeded) || dials.Load() != 1 {
		t.Fatalf("overflow retried: %d %v", dials.Load(), terminal)
	}
}

func TestInterceptorsReconnectAndContext(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b := newFake(), newFake()
	var calls atomic.Int64
	type contextKey struct{}
	seen := make(chan *defgo.WSRequest, 2)
	var operations atomic.Int64
	operation := defgo.OperationInterceptor(func(ctx context.Context, info defgo.OperationInfo, next func(context.Context) error) error {
		operations.Add(1)
		if info.Kind != defgo.OperationWS || info.Name != "auth" || info.Method != "GET" || info.Path != "/socket" {
			t.Errorf("bad operation %+v", info)
		}
		return next(context.WithValue(ctx, contextKey{}, "span"))
	})
	interceptor := defgo.WSInterceptor(func(ctx context.Context, r *defgo.WSRequest, next defgo.WSNext) (*defgo.WSConnectionInfo, error) {
		if ctx.Value(contextKey{}) != "span" {
			t.Error("operation context lost")
		}
		r.Headers.Set("Authorization", fmt.Sprintf("Bearer tok-%d", r.Attempt))
		seen <- r.Clone()
		return next(ctx, r)
	})
	client := defgo.NewClient(defgo.WithEndpoints("http://one.test/base", "http://two.test/base"), defgo.WithInterceptors(operation, interceptor))
	dial := WSDialerFunc(func(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
		n := calls.Add(1)
		if o.Headers.Get("Authorization") != fmt.Sprintf("Bearer tok-%d", n) {
			t.Error("stale authorization")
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
	s, err := DefineWebSocket0[string, string]("auth", Spec0[string, string]{Path: "/socket"}).Connect(testContext(t), client, WithDialer(dial), WithRetry(fastRetry()), WithOnReconnect(func(i ReconnectInfo) { event <- i }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	r1 := await(t, seen)
	a.fail(CloseError{Code: StatusServiceRestart})
	await(t, event)
	r2 := await(t, seen)
	if r1.BaseEndpoint != "http://one.test/base" || r2.BaseEndpoint != "http://two.test/base" || r1.Path != "/socket" || r1.Attempt != 1 || r2.Attempt != 2 || r1.CorrelationID == "" || r1.CorrelationID != r2.CorrelationID || operations.Load() != 1 {
		t.Fatalf("requests %+v %+v", r1, r2)
	}
}
func TestURLContainmentAndInterceptorFailures(t *testing.T) {
	tests := []struct {
		name        string
		interceptor defgo.WSInterceptor
		code        defgo.FaultCode
	}{
		{"traversal", func(ctx context.Context, r *defgo.WSRequest, n defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			r.Path = "../escape"
			return n(ctx, r)
		}, defgo.FaultReqBuildFailed},
		{"encoded traversal", func(ctx context.Context, r *defgo.WSRequest, n defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			r.Path = "%2e%2e/escape"
			return n(ctx, r)
		}, defgo.FaultReqBuildFailed},
		{"userinfo", func(ctx context.Context, r *defgo.WSRequest, n defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			r.BaseEndpoint = "http://user:pass@example.test"
			return n(ctx, r)
		}, defgo.FaultReqBuildFailed},
		{"absolute", func(ctx context.Context, r *defgo.WSRequest, n defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			r.Path = "https://evil.test"
			return n(ctx, r)
		}, defgo.FaultReqBuildFailed},
		{"panic", func(context.Context, *defgo.WSRequest, defgo.WSNext) (*defgo.WSConnectionInfo, error) { panic("boom") }, defgo.FaultExtInterceptorFailed},
		{"error", func(context.Context, *defgo.WSRequest, defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			return nil, errors.New("boom")
		}, defgo.FaultExtInterceptorFailed},
		{"nil response", func(context.Context, *defgo.WSRequest, defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			return nil, nil
		}, defgo.FaultExtInterceptorFailed},
		{"nil conn", func(context.Context, *defgo.WSRequest, defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			return &defgo.WSConnectionInfo{}, nil
		}, defgo.FaultExtInterceptorFailed},
		{"typed nil conn", func(context.Context, *defgo.WSRequest, defgo.WSNext) (*defgo.WSConnectionInfo, error) {
			return &defgo.WSConnectionInfo{Conn: (*fakeConn)(nil)}, nil
		}, defgo.FaultExtInterceptorFailed},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			client := defgo.NewClient(defgo.WithEndpoint("http://example.test/base"), defgo.WithInterceptors(test.interceptor))
			_, err := DefineWebSocket0[string, string]("guard", Spec0[string, string]{}).Connect(testContext(t), client, WithDialer(WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				t.Error("unsafe dial executed")
				return DialResponse{}, io.EOF
			})))
			requireCode(t, err, test.code)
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
			s, err := DefineWebSocket0[string, string]("retry", Spec0[string, string]{}).Connect(testContext(t), defgo.NewClient(defgo.WithEndpoint(server.URL)), WithRetry(policy))
			rc := await(t, seen)
			if rc.Status != status || rc.Headers.Get("X-Reject") != "yes" || rc.Endpoint != server.URL || rc.Kind != defgo.OperationWS || rc.Attempt != 1 {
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
				requireCode(t, err, defgo.FaultHTTPStatus)
				if calls.Load() != 1 {
					t.Fatal("nonretryable upgraded again")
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
	c := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(server.Client().Transport))
	s, err := DefineWebSocket0[string, string]("tls", Spec0[string, string]{}).Connect(testContext(t), c)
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

func TestIterationAndCancellation(t *testing.T) {
	for _, mode := range []string{"break", "pull-stop", "cancel", "deadline", "close", "clean-drain", "error-drain", "second-consumer"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()
			if mode == "deadline" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 30*time.Millisecond)
				defer stop()
			}
			s, err := DefineWebSocket0[string, string]("iterate", Spec0[string, string]{}).Connect(ctx, defgo.NewClient(defgo.WithEndpoint("http://fake.test")), WithDialer(fakeDialer(f)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			f.message("one")
			f.message("two")
			eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return len(s.incoming) == 2 })
			switch mode {
			case "break":
				for _, err := range s.Messages() {
					if err != nil {
						t.Fatal(err)
					}
					break
				}
			case "pull-stop":
				next, stop := iter.Pull2(s.Messages())
				if msg, err, ok := next(); !ok || err != nil || msg != "one" {
					t.Fatalf("%s %v %v", msg, err, ok)
				}
				stop()
			case "cancel":
				cancel()
				for msg, err := range s.Messages() {
					if msg != "" {
						t.Fatal("cancellation did not discard buffer")
					}
					requireCode(t, err, defgo.FaultNetAborted)
				}
			case "deadline":
				<-ctx.Done()
				for _, err := range s.Messages() {
					requireCode(t, err, defgo.FaultNetTimeout)
				}
			case "close":
				s.Close()
				for range s.Messages() {
					t.Fatal("Close did not discard buffer")
				}
			case "clean-drain", "error-drain":
				if mode == "clean-drain" {
					f.fail(CloseError{Code: 1000})
				} else {
					f.fail(io.EOF)
				}
				await(t, s.done)
				var got []string
				var terminal error
				for msg, err := range s.Messages() {
					if err != nil {
						terminal = err
					} else {
						got = append(got, msg)
					}
				}
				if !slices.Equal(got, []string{"one", "two"}) {
					t.Fatal(got)
				}
				if mode == "error-drain" {
					requireCode(t, terminal, defgo.FaultNetUnreachable)
				} else if terminal != nil {
					t.Fatal(terminal)
				}
			case "second-consumer":
				next, stop := iter.Pull2(s.Messages())
				next()
				for _, err := range s.Messages() {
					requireCode(t, err, defgo.FaultReqBuildFailed)
				}
				stop()
			}
			select {
			case <-s.done:
			default:
				t.Fatal("iteration returned before session goroutines exited")
			}
			if mode == "break" || mode == "pull-stop" || mode == "close" {
				if f.closeCode.Load() != 1000 {
					t.Fatal("no clean Close call")
				}
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestDecodeAndValidation(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	s := fakeSession[checkedMessage, any](t, f)
	requireCode(t, s.Send(testContext(t), invalidInput{}), defgo.FaultReqInputInvalid)
	requireCode(t, s.Send(testContext(t), make(chan int)), defgo.FaultReqBuildFailed)
	requireCode(t, s.Send(testContext(t), panicMarshal{}), defgo.FaultReqBuildFailed)
	canceled, cancel := context.WithCancel(testContext(t))
	cancel()
	requireCode(t, s.Send(canceled, "message"), defgo.FaultNetAborted)
	requireCode(t, s.Send(nil, "message"), defgo.FaultReqBuildFailed)
	for _, text := range []string{`{"value":`, `{"value":"no"}`, `{"value":-1}`, `{"value":2}`} {
		f.message(text)
	}
	f.fail(CloseError{Code: 1000})
	codes := []defgo.FaultCode{defgo.FaultResDecodeFailed, defgo.FaultResStructMismatch, defgo.FaultResStructMismatch, ""}
	n := 0
	for msg, err := range s.Messages() {
		if n >= len(codes) {
			t.Fatal("extra message")
		}
		requireCode(t, err, codes[n])
		if err != nil && msg.Value != 0 {
			t.Fatal("error entry not zero")
		}
		if err == nil && msg.Value != 2 {
			t.Fatal(msg)
		}
		n++
	}
	if n != 4 {
		t.Fatalf("decoded %d messages", n)
	}
}
func TestRawFramesAndJSONOptions(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	s := fakeSession[defgo.Bytes, any](t, f)
	cases := []struct {
		msg  any
		typ  MessageType
		data string
	}{{"text", MessageText, "text"}, {defgo.Text("text2"), MessageText, "text2"}, {[]byte("bytes"), MessageBinary, "bytes"}, {defgo.Bytes("bytes2"), MessageBinary, "bytes2"}, {wireMessage{Type: "ping"}, MessageText, `{"type":"ping"}`}}
	for _, test := range cases {
		if err := s.Send(testContext(t), test.msg); err != nil {
			t.Fatal(err)
		}
		got := await(t, f.writes)
		if got.typ != test.typ || string(got.data) != test.data {
			t.Fatalf("%+v", got)
		}
	}
	f.reads <- readEvent{typ: MessageBinary, data: []byte{0, 255, 1}}
	for msg, err := range s.Messages() {
		if err != nil || !slices.Equal([]byte(msg), []byte{0, 255, 1}) {
			t.Fatalf("%v %v", msg, err)
		}
		break
	}
	for _, decode := range []func([]byte) error{
		func(data []byte) error {
			x := Session[defgo.Text, string]{client: defgo.NewClient()}
			v, e := x.decode(data)
			if v != "raw" {
				t.Error(v)
			}
			return e
		},
		func(data []byte) error {
			x := Session[[]byte, string]{client: defgo.NewClient()}
			v, e := x.decode(data)
			if string(v) != "raw" {
				t.Error(v)
			}
			return e
		},
	} {
		if err := decode([]byte("raw")); err != nil {
			t.Fatal(err)
		}
	}
	c := defgo.NewClient(defgo.WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	x := Session[wireMessage, wireMessage]{client: c}
	_, err := x.decode([]byte(`{"unknown":true}`))
	requireCode(t, err, defgo.FaultResStructMismatch)
}
func TestConnectValidation(t *testing.T) {
	assertNoGoroutineLeaks(t)
	c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"))
	ctx := testContext(t)
	op := DefineWebSocket0[string, string]("valid", Spec0[string, string]{})
	options := []ConnectOption{WithDialer(nil), WithDialer(WSDialerFunc(nil)), WithSubprotocols(""), WithSubprotocols("a", "a"), WithSubprotocols("a b"), WithSubprotocols("a\x7f"), WithSubprotocols("a\n"), WithMaxIncomingQueueSize(-1), WithMaxOutgoingQueueSize(-1), WithHeartbeat(HeartbeatConfig[string, string]{}), WithHeartbeat(HeartbeatConfig[int, string]{Message: func() string { return "ping" }, IsAck: func(int) bool { return true }}), WithHeartbeat(HeartbeatConfig[string, string]{Interval: -1, Message: func() string { return "ping" }, IsAck: func(string) bool { return true }})}
	for _, opt := range options {
		_, err := op.Connect(ctx, c, opt)
		requireCode(t, err, defgo.FaultReqBuildFailed)
	}
	_, err := op.Connect(nil, c)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	_, err = op.Connect(ctx, nil)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	var nilOp *WebSocketOp0[string, string]
	_, err = nilOp.Connect(ctx, c)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	var nilGeneric *WebSocketOp[int, string, string]
	_, err = nilGeneric.Connect(ctx, c, 1)
	requireCode(t, err, defgo.FaultReqBuildFailed)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = op.Connect(canceled, c)
	requireCode(t, err, defgo.FaultNetAborted)
	_, err = DefineWebSocket[invalidInput, string, string]("validation", Spec[invalidInput, string, string]{}).Connect(ctx, c, invalidInput{})
	requireCode(t, err, defgo.FaultReqInputInvalid)
	for _, spec := range []Spec0[string, string]{{Path: "../bad"}, {Path: "/:missing"}, {Builder: func() (defgo.WSPlacement, error) { return defgo.WSPlacement{}, io.EOF }}, {Builder: func() (defgo.WSPlacement, error) { panic("builder") }}} {
		_, err = DefineWebSocket0("invalid", spec).Connect(ctx, c)
		requireCode(t, err, defgo.FaultReqBuildFailed)
	}
	h := HeartbeatConfig[string, string]{Message: func() string { return "ping" }, IsAck: func(string) bool { return true }}
	if err = h.normalize(); err != nil || h.Interval != 30*time.Second || h.Timeout != 10*time.Second {
		t.Fatalf("defaults %+v %v", h, err)
	}
	r := normalizeRetry(defgo.RetryOptions{})
	if r.MaxRetries != 3 || r.BaseDelay != time.Second || r.MaxDelay != 30*time.Second || r.Factor != 2 || r.Jitter != .2 || r.MaxRetryAfter != time.Minute || !slices.Equal(r.StatusCodes, []int{429, 502, 503, 504}) {
		t.Fatalf("retry defaults %+v", r)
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
			d := WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				if calls.Add(1) == 1 {
					return DialResponse{Conn: a, Status: 101}, nil
				}
				return DialResponse{Conn: b, Status: 101}, nil
			})
			reconnected := make(chan ReconnectInfo, 1)
			c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithBalancer(picker))
			s, err := DefineWebSocket0[string, string]("account", Spec0[string, string]{}).Connect(testContext(t), c, WithDialer(d), WithRetry(fastRetry()), WithOnReconnect(func(i ReconnectInfo) { reconnected <- i }))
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
func TestRetryExhaustionAndOutageReset(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b, c := newFake(), newFake(), newFake()
	var calls atomic.Int64
	d := WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		switch calls.Add(1) {
		case 1:
			return DialResponse{Conn: a}, nil
		case 3:
			return DialResponse{Conn: b}, nil
		case 5:
			return DialResponse{Conn: c}, nil
		default:
			return DialResponse{}, io.EOF
		}
	})
	policy := fastRetry()
	policy.MaxRetries = 2
	events := make(chan ReconnectInfo, 3)
	s := fakeSession[string, string](t, a, WithDialer(d), WithRetry(policy), WithOnReconnect(func(i ReconnectInfo) { events <- i }))
	a.fail(io.EOF)
	if e := await(t, events); e.Attempt != 3 {
		t.Fatal(e)
	}
	b.fail(io.EOF)
	if e := await(t, events); e.Attempt != 5 {
		t.Fatal(e)
	}
	c.fail(io.EOF)
	await(t, s.done)
	if calls.Load() != 7 {
		t.Fatalf("attempt count=%d", calls.Load())
	}
	for _, err := range s.Messages() {
		requireCode(t, err, defgo.FaultNetUnreachable)
	}
}
func TestAttemptTimeoutAndInitialRetry(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	var calls atomic.Int64
	var dialContexts []context.Context
	policy := fastRetry()
	policy.AttemptTimeout = 10 * time.Millisecond
	d := WSDialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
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
func TestRetryHooksAndCap(t *testing.T) {
	for _, mode := range []string{"no-retries", "retry-after-cap", "hook-error", "hook-panic", "observer-panic"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			a, b := newFake(), newFake()
			var calls atomic.Int64
			policy := fastRetry()
			expected := defgo.FaultNetUnreachable
			switch mode {
			case "no-retries":
				policy.NoRetries = true
			case "retry-after-cap":
				policy.MaxRetryAfter = time.Millisecond
				expected = defgo.FaultHTTPStatus
			case "hook-error":
				policy.ShouldRetry = func(defgo.RetryContext) (bool, error) { return false, io.EOF }
				expected = defgo.FaultExtHookFailed
			case "hook-panic":
				policy.ShouldRetry = func(defgo.RetryContext) (bool, error) { panic("hook") }
				expected = defgo.FaultExtHookFailed
			case "observer-panic":
				expected = defgo.FaultExtObserverFailed
			}
			d := WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				n := calls.Add(1)
				if mode == "retry-after-cap" {
					return DialResponse{Status: 503, Headers: http.Header{"Retry-After": {"100"}}}, io.EOF
				}
				if n == 1 {
					return DialResponse{Conn: a}, nil
				}
				return DialResponse{Conn: b}, nil
			})
			op := DefineWebSocket0[string, string]("hooks", Spec0[string, string]{Reconnect: &policy})
			s, err := op.Connect(testContext(t), defgo.NewClient(defgo.WithEndpoint("http://fake.test")), WithDialer(d), WithOnReconnect(func(ReconnectInfo) {
				if mode == "observer-panic" {
					panic("observer")
				}
			}))
			if mode == "retry-after-cap" {
				requireCode(t, err, expected)
				if calls.Load() != 1 {
					t.Fatal("cap ignored")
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
				requireCode(t, err, expected)
			}
		})
	}
}
func TestHeartbeatFailuresAndBlockedWrite(t *testing.T) {
	for _, mode := range []string{"message-panic", "ack-panic", "write-error", "blocked-write"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			h := HeartbeatConfig[string, string]{Interval: time.Millisecond, Timeout: 10 * time.Millisecond, Message: func() string { return "ping" }, IsAck: func(s string) bool { return s == "pong" }}
			switch mode {
			case "message-panic":
				h.Message = func() string { panic("heartbeat") }
			case "ack-panic":
				h.IsAck = func(string) bool { panic("ack") }
			case "write-error":
				f.write = func(context.Context, MessageType, []byte) error { return io.EOF }
			case "blocked-write":
				f.write = func(ctx context.Context, _ MessageType, _ []byte) error { <-ctx.Done(); return ctx.Err() }
			}
			s := fakeSession[string, string](t, f, WithHeartbeat(h))
			if mode == "ack-panic" {
				f.message("pong")
			}
			await(t, s.done)
			for _, err := range s.Messages() {
				requireCode(t, err, defgo.FaultNetUnreachable)
			}
		})
	}
}
func TestSendFailureReconnectAndConcurrentClose(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b := newFake(), newFake()
	a.write = func(context.Context, MessageType, []byte) error { return io.EOF }
	var calls atomic.Int64
	d := WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		if calls.Add(1) == 1 {
			return DialResponse{Conn: a}, nil
		}
		return DialResponse{Conn: b}, nil
	})
	events := make(chan ReconnectInfo, 1)
	s := fakeSession[string, string](t, a, WithDialer(d), WithRetry(fastRetry()), WithOnReconnect(func(i ReconnectInfo) { events <- i }))
	requireCode(t, s.Send(testContext(t), "fail"), defgo.FaultNetUnreachable)
	await(t, events)
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() { s.Info(); _ = s.Send(t.Context(), "race"); s.Close() })
	}
	wg.Wait()
	requireCode(t, s.Send(testContext(t), "closed"), defgo.FaultNetAborted)
}
func TestOperationVetoClosesConnection(t *testing.T) {
	for _, mode := range []string{"error", "panic", "skip"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			interceptor := defgo.OperationInterceptor(func(ctx context.Context, _ defgo.OperationInfo, next func(context.Context) error) error {
				if mode == "skip" {
					return nil
				}
				if err := next(ctx); err != nil {
					return err
				}
				if mode == "panic" {
					panic("outer")
				}
				return errors.New("veto")
			})
			c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithInterceptors(interceptor))
			_, err := DefineWebSocket0[string, string]("veto", Spec0[string, string]{}).Connect(testContext(t), c, WithDialer(fakeDialer(f)))
			requireCode(t, err, defgo.FaultExtInterceptorFailed)
			if mode != "skip" {
				await(t, f.closed)
			}
		})
	}
}

func TestHeartbeatACKWhileWriteBlocked(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	entered := make(chan struct{})
	var count atomic.Int64
	f.write = func(ctx context.Context, _ MessageType, _ []byte) error {
		count.Add(1)
		f.message("pong")
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	h := HeartbeatConfig[string, string]{Interval: time.Millisecond, Timeout: 30 * time.Millisecond, Message: func() string { return "ping" }, IsAck: func(msg string) bool { return msg == "pong" }}
	s := fakeSession[string, string](t, f, WithHeartbeat(h))
	await(t, entered)
	time.Sleep(70 * time.Millisecond)
	select {
	case <-s.done:
		t.Fatal("ACK received during blocked Write did not disarm timeout")
	default:
	}
	s.Close()
	if count.Load() != 1 {
		t.Fatal("sent another heartbeat before Write completed")
	}
}
func TestSendWritePanicDoesNotStrandMutex(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	f.write = func(context.Context, MessageType, []byte) error { panic("custom connection") }
	s := fakeSession[string, string](t, f)
	requireCode(t, s.Send(testContext(t), "panic"), defgo.FaultNetUnreachable)
	await(t, s.done)
	s.Close()
}
func TestCloseInterruptsBlockedSend(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	entered := make(chan struct{})
	f.write = func(ctx context.Context, _ MessageType, _ []byte) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	s := fakeSession[string, string](t, f)
	sent := make(chan error, 1)
	go func() { sent <- s.Send(context.Background(), "blocked") }()
	await(t, entered)
	s.Close()
	requireCode(t, await(t, sent), defgo.FaultNetAborted)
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
	c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithBalancer(picker))
	policy := fastRetry()
	policy.NoRetries = true
	_, err := DefineWebSocket0[string, string]("failure", Spec0[string, string]{}).Connect(testContext(t), c, WithRetry(policy), WithDialer(WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		return DialResponse{Status: 503, Headers: http.Header{"Retry-After": {"0"}}}, io.EOF
	})))
	requireCode(t, err, defgo.FaultHTTPStatus)
	if !slices.Equal(events, []string{"start", "end", "done"}) || !outcome.Attempted || outcome.Code != balancer.PickFaultUnavailable || outcome.Status != 503 {
		t.Fatalf("%v %+v", events, outcome)
	}
}
func TestInterceptorFailureAfterDialClosesSocket(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithInterceptors(defgo.WSInterceptor(func(ctx context.Context, r *defgo.WSRequest, next defgo.WSNext) (*defgo.WSConnectionInfo, error) {
		_, err := next(ctx, r)
		if err != nil {
			return nil, err
		}
		panic("after dial")
	})))
	_, err := DefineWebSocket0[string, string]("panic", Spec0[string, string]{}).Connect(testContext(t), c, WithDialer(fakeDialer(f)))
	requireCode(t, err, defgo.FaultExtInterceptorFailed)
	await(t, f.closed)
}

func TestClientDialerPrecedenceAndIsolation(t *testing.T) {
	assertNoGoroutineLeaks(t)
	var calls []string
	dialer := func(name string) WSDialer {
		return WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
			calls = append(calls, name)
			return DialResponse{Conn: newFake(), Status: 101}, nil
		})
	}
	base := defgo.NewClient(defgo.WithEndpoint("http://example.test"), WithClientDialer(dialer("base")))
	child := base.With(WithClientDialer(dialer("child")))
	generic := base.With(defgo.WithAdapter[WSDialer](dialer("generic")))
	op := DefineWebSocket0[string, string]("adapters", Spec0[string, string]{})
	for _, tc := range []struct {
		client *defgo.Client
		opts   []ConnectOption
		want   string
	}{
		{base, nil, "base"}, {child, nil, "child"}, {base, nil, "base"}, {generic, nil, "generic"},
		{child, []ConnectOption{WithDialer(dialer("call"))}, "call"},
		{base.With(WithClientDialer(nil)), nil, "base"},
		{base.With(WithClientDialer(WSDialerFunc(nil))), nil, "base"},
	} {
		s, err := op.Connect(testContext(t), tc.client, tc.opts...)
		if err != nil {
			t.Fatal(err)
		}
		s.Close()
		if calls[len(calls)-1] != tc.want {
			t.Fatal(calls)
		}
	}
	for _, d := range []WSDialer{nil, WSDialerFunc(nil)} {
		_, err := op.Connect(testContext(t), base, WithDialer(d))
		requireCode(t, err, defgo.FaultReqBuildFailed)
	}
	// Both nil forms preserve the real default engine when no adapter exists.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := acceptTestSocket(t, w, r, "")
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, _, _ = conn.Read(r.Context())
	}))
	t.Cleanup(server.Close)
	for _, d := range []WSDialer{nil, WSDialerFunc(nil)} {
		client := defgo.NewClient(defgo.WithEndpoint(server.URL), WithClientDialer(d))
		s, err := op.Connect(testContext(t), client)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := s.Info().Conn.(*rfc6455Conn); !ok {
			t.Fatal("default engine not selected")
		}
		s.Close()
	}
}

func TestBindDefaultsAndOverrides(t *testing.T) {
	assertNoGoroutineLeaks(t)
	var seen []DialOptions
	d := WSDialerFunc(func(_ context.Context, _ string, o DialOptions) (DialResponse, error) {
		seen = append(seen, o)
		return DialResponse{Conn: newFake(), Status: 101}, nil
	})
	client := defgo.NewClient(defgo.WithEndpoint("http://example.test"), WithClientDialer(d))
	defaults := []ConnectOption{WithHeaders(http.Header{"X-Bind": {"default"}}), WithSubprotocols("default")}
	op := DefineWebSocket[int, string, string]("input", Spec[int, string, string]{Path: "/:id", Builder: func(in int) (defgo.WSPlacement, error) {
		return defgo.WSPlacement{Path: map[string]string{"id": strconv.Itoa(in)}}, nil
	}})
	bound := Bind(client, op, defaults...)
	bound0 := Bind0(client, DefineWebSocket0[string, string]("zero", Spec0[string, string]{}), defaults...)
	defaults[0] = WithHeaders(http.Header{"X-Bind": {"mutated"}})
	defaults[1] = WithSubprotocols("mutated")
	for _, override := range []bool{false, true, false} {
		var opts []ConnectOption
		want := "default"
		if override {
			want = "call"
			opts = []ConnectOption{WithHeaders(http.Header{"X-Bind": {"call"}}), WithSubprotocols("call")}
		}
		s, err := bound(testContext(t), 42, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(s.Info().URL, "/42") {
			t.Fatal(s.Info().URL)
		}
		s.Close()
		s, err = bound0(testContext(t), opts...)
		if err != nil {
			t.Fatal(err)
		}
		s.Close()
		for _, got := range seen[len(seen)-2:] {
			if got.Headers.Get("X-Bind") != want || !slices.Equal(got.Subprotocols, []string{want}) {
				t.Fatalf("%+v want %s", got, want)
			}
		}
	}
	// Per-call dialers override bound defaults, which override the client adapter.
	defaultConn, callConn := newFake(), newFake()
	withDefault := Bind0(client, DefineWebSocket0[string, string]("dialer", Spec0[string, string]{}), WithDialer(fakeDialer(defaultConn)))
	s, err := withDefault(testContext(t), WithDialer(fakeDialer(callConn)))
	if err != nil {
		t.Fatal(err)
	}
	if s.Info().Conn != callConn {
		t.Fatal("per-call dialer did not override default")
	}
	s.Close()
	s, err = withDefault(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if s.Info().Conn != defaultConn {
		t.Fatal("bound dialer did not override client")
	}
	s.Close()
}

// An independent JSON source can fail inside a streaming unmarshaler.
type failedJSONReader struct{ err error }

func (r failedJSONReader) Read([]byte) (int, error) { return 0, r.err }

func TestDecodeCustomUnmarshalerErrors(t *testing.T) {
	cause := errors.New("custom decoder failed")
	for _, tc := range []struct {
		name         string
		unmarshalers *jsonv2.Unmarshalers
		code         defgo.FaultCode
		semantic     bool
	}{
		{"plain", jsonv2.UnmarshalFunc(func([]byte, *wireMessage) error { return cause }), defgo.FaultResStructMismatch, true},
		{"streaming-plain", jsonv2.UnmarshalFromFunc(func(*jsontext.Decoder, *wireMessage) error { return cause }), defgo.FaultResStructMismatch, true},
		{"streaming-io", jsonv2.UnmarshalFromFunc(func(*jsontext.Decoder, *wireMessage) error {
			_, err := jsontext.NewDecoder(failedJSONReader{cause}).ReadValue()
			return err
		}), defgo.FaultResDecodeFailed, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := jsonv2.WithUnmarshalers(tc.unmarshalers)
			var msg wireMessage
			err := jsonv2.Unmarshal([]byte(`{}`), &msg, opts)
			_, semantic := errors.AsType[*jsonv2.SemanticError](err)
			if !errors.Is(err, cause) || semantic != tc.semantic {
				t.Fatalf("Unmarshal = %T %v; semantic = %v", err, err, semantic)
			}
			if !tc.semantic && defgo.ClassifyJSONError(err) != "" {
				t.Fatalf("I/O error unexpectedly classified: %v", err)
			}
			s := Session[wireMessage, string]{client: defgo.NewClient(defgo.WithJSONOptions(opts))}
			got, err := s.decode([]byte(`{}`))
			requireCode(t, err, tc.code)
			if got != (wireMessage{}) || !errors.Is(err, cause) {
				t.Fatalf("decode = %+v, %v", got, err)
			}
		})
	}
}

func TestHeartbeatEncodingFailure(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	s := fakeSession[string, any](t, f, WithHeartbeat(HeartbeatConfig[string, any]{
		Interval: time.Millisecond, Timeout: time.Second,
		Message: func() any { return make(chan int) }, IsAck: func(string) bool { return false },
	}))
	await(t, s.done)
	requireCode(t, s.terminalErr, defgo.FaultNetUnreachable)
	if len(f.writes) != 0 {
		t.Fatal("unencodable heartbeat was written")
	}
}

func TestHeartbeatCanceledBeforeWriteLock(t *testing.T) {
	assertNoGoroutineLeaks(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	f := newFake()
	p := &activeConn{ctx: ctx, cancel: cancel, conn: f}
	ping := make(chan struct{})
	s := Session[string, string]{heartbeat: &HeartbeatConfig[string, string]{
		Interval: time.Millisecond, Timeout: time.Second,
		Message: func() string { close(ping); return "ping" },
	}}
	h := &heartbeatState{}
	p.writeMu.Lock()
	done := make(chan struct{})
	go func() { s.heartbeatLoop(p, h); close(done) }()
	<-ping // The tick was selected; the write lock still belongs to this test.
	cancel(context.Canceled)
	p.writeMu.Unlock()
	await(t, done)
	if len(f.writes) != 0 || h.waiting || h.timer != nil {
		t.Fatal("canceled heartbeat armed a timer or wrote a frame")
	}
}

func TestSessionStateErrors(t *testing.T) {
	cause := errors.New("terminal failure")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name string
		s    *Session[string, string]
		code defgo.FaultCode
	}{
		{"canceled", &Session[string, string]{ctx: ctx}, defgo.FaultNetAborted},
		{"terminal-error", &Session[string, string]{ctx: t.Context(), terminal: true, terminalErr: cause}, ""},
		{"terminal-clean", &Session[string, string]{ctx: t.Context(), terminal: true}, defgo.FaultNetUnreachable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.s.Send(t.Context(), "message")
			requireCode(t, err, tc.code)
			if tc.name == "terminal-error" && err != cause {
				t.Fatalf("terminal cause lost: %v", err)
			}
		})
	}
	var nilSession *Session[string, string]
	requireCode(t, nilSession.Send(t.Context(), "message"), defgo.FaultReqBuildFailed)
}

type cancelOnValidate struct {
	Value  string
	cancel context.CancelFunc
}

func (v cancelOnValidate) Validate() error { v.cancel(); return nil }

func TestSendCanceledDuringEncoding(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := Session[string, cancelOnValidate]{client: defgo.NewClient()}
	requireCode(t, s.Send(ctx, cancelOnValidate{cancel: cancel}), defgo.FaultNetAborted)
}

// Observe selection of the active connection without changing context semantics.
type observedContext struct {
	context.Context
	once    sync.Once
	checked chan struct{}
}

func (c *observedContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.checked) })
	return err
}

func TestSendRechecksAfterWriteLock(t *testing.T) {
	for _, mode := range []string{"caller-canceled", "connection-swapped", "session-closed"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			oldCtx, oldCancel := context.WithCancelCause(t.Context())
			defer oldCancel(nil)
			observed := &observedContext{Context: oldCtx, checked: make(chan struct{})}
			old, replacement := newFake(), newFake()
			p := &activeConn{ctx: observed, cancel: oldCancel, conn: old}
			q := &activeConn{ctx: t.Context(), conn: replacement}
			s := Session[string, string]{ctx: t.Context(), active: p, ready: true}
			p.writeMu.Lock()
			sent := make(chan error, 1)
			go func() { sent <- s.Send(ctx, "message") }()
			<-observed.checked
			// Taking mu proves Send selected p and released mu before we change state.
			s.mu.Lock()
			switch mode {
			case "caller-canceled":
				cancel()
			case "connection-swapped":
				s.active = q
			case "session-closed":
				s.closed = true
			}
			s.mu.Unlock()
			p.writeMu.Unlock()
			err := await(t, sent)
			if mode == "connection-swapped" {
				if err != nil {
					t.Fatal(err)
				}
				if got := await(t, replacement.writes); string(got.data) != "message" {
					t.Fatalf("replacement frame: %+v", got)
				}
			} else {
				requireCode(t, err, defgo.FaultNetAborted)
			}
			if len(old.writes) != 0 {
				t.Fatal("wrote on stale connection")
			}
		})
	}
}

func TestSendWriteErrorCauses(t *testing.T) {
	for _, mode := range []string{"caller-canceled", "clean-close"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := newFake()
			f.write = func(context.Context, MessageType, []byte) error {
				if mode == "caller-canceled" {
					cancel()
					return io.ErrClosedPipe
				}
				return CloseError{Code: StatusNormalClosure}
			}
			s := fakeSession[string, string](t, f)
			want := defgo.FaultNetUnreachable
			if mode == "caller-canceled" {
				want = defgo.FaultNetAborted
			}
			requireCode(t, s.Send(ctx, "message"), want)
			if mode == "clean-close" {
				await(t, s.done)
				if s.terminalErr != nil {
					t.Fatal(s.terminalErr)
				}
			}
		})
	}
}

// Override reads and graceful close while reusing the fake's writes and forced close.
type edgeConn struct {
	*fakeConn
	read     func(context.Context) (MessageType, []byte, error)
	closeErr error
}

func (c *edgeConn) Read(ctx context.Context) (MessageType, []byte, error) { return c.read(ctx) }
func (c *edgeConn) Close(int, string) error                               { return c.closeErr }

func TestReadLoopStopsBeforeEnqueue(t *testing.T) {
	for _, mode := range []string{"zero-type", "connection-canceled", "session-closed", "session-canceled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			pctx, pcancel := context.WithCancelCause(t.Context())
			defer pcancel(nil)
			s := Session[string, string]{ctx: ctx, incoming: make(chan incomingMessage[string], 1)}
			reads := 0
			f := &edgeConn{fakeConn: newFake(), read: func(context.Context) (MessageType, []byte, error) {
				reads++
				if reads > 1 {
					t.Fatal("readLoop did not stop")
				}
				switch mode {
				case "zero-type":
					return 0, nil, nil
				case "connection-canceled":
					pcancel(context.Canceled)
				case "session-closed":
					s.closed = true
				case "session-canceled":
					cancel()
				}
				return MessageText, []byte("ignored"), nil
			}}
			p := &activeConn{ctx: pctx, cancel: pcancel, conn: f}
			s.readLoop(p, &heartbeatState{})
			if len(s.incoming) != 0 {
				t.Fatal("enqueued after cancellation or close")
			}
			if mode == "zero-type" && !errors.Is(context.Cause(pctx), errCleanClose) {
				t.Fatalf("zero-type cause: %v", context.Cause(pctx))
			}
		})
	}
}

func TestFlushStopsOnSessionState(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(strconv.FormatBool(closed), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := newFake()
			s := Session[string, string]{ctx: ctx, outgoing: []frame{{MessageText, []byte("first")}, {MessageText, []byte("second")}}}
			writes := 0
			f.write = func(context.Context, MessageType, []byte) error {
				writes++
				s.closed = closed
				if !closed {
					cancel()
				}
				return nil
			}
			err := s.flush(&activeConn{ctx: t.Context(), conn: f})
			if closed {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				requireCode(t, err, defgo.FaultNetAborted)
			}
			if writes != 1 || len(s.outgoing) != 1 || s.ready {
				t.Fatal("flush continued after shutdown")
			}
		})
	}
}

func TestReconnectFlushWriteFailure(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b, c := newFake(), newFake(), newFake()
	b.write = func(context.Context, MessageType, []byte) error { return io.ErrClosedPipe }
	dialing, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	d := WSDialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
		switch calls.Add(1) {
		case 1:
			return DialResponse{Conn: a}, nil
		case 2:
			close(dialing)
			select {
			case <-release:
				return DialResponse{Conn: b}, nil
			case <-ctx.Done():
				return DialResponse{}, ctx.Err()
			}
		default:
			return DialResponse{Conn: c}, nil
		}
	})
	s := fakeSession[string, string](t, a, WithDialer(d), WithRetry(fastRetry()), WithMaxOutgoingQueueSize(2))
	a.fail(io.EOF)
	await(t, dialing)
	for _, msg := range []string{"first", "second"} {
		if err := s.Send(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	for _, want := range []string{"first", "second"} {
		if got := await(t, c.writes); string(got.data) != want {
			t.Fatalf("got %q, want %q", got.data, want)
		}
	}
	await(t, b.closed)
	if calls.Load() != 3 {
		t.Fatalf("attempts = %d", calls.Load())
	}
}

func TestCloseFallsBackToCloseNow(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	conn := &edgeConn{fakeConn: f, read: f.Read, closeErr: io.ErrClosedPipe}
	op := DefineWebSocket0[string, string]("close", Spec0[string, string]{})
	s, err := op.Connect(t.Context(), defgo.NewClient(defgo.WithEndpoint("http://fake.test")), WithDialer(WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		return DialResponse{Conn: conn}, nil
	})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	await(t, f.closed)
}

func TestInvalidOperationContinuations(t *testing.T) {
	for _, twice := range []bool{false, true} {
		t.Run(strconv.FormatBool(twice), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			var calls int
			c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithInterceptors(defgo.OperationInterceptor(func(ctx context.Context, _ defgo.OperationInfo, next func(context.Context) error) error {
				if !twice {
					return next(nil)
				}
				if err := next(ctx); err != nil {
					return err
				}
				return next(ctx)
			})))
			s, err := DefineWebSocket0[string, string]("continuation", Spec0[string, string]{}).Connect(t.Context(), c, WithDialer(WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				calls++
				return DialResponse{Conn: f}, nil
			})))
			requireCode(t, err, defgo.FaultExtInterceptorFailed)
			if s != nil {
				t.Fatal("invalid continuation returned a session")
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

func TestNetworkFaultClassification(t *testing.T) {
	fault := defgo.NewFault(defgo.FaultCapBufferExceeded, "limit", nil)
	if got := networkFault(t.Context(), fault); got != fault {
		t.Fatalf("fault replaced: %v", got)
	}
	err := &net.DNSError{Err: "timeout", IsTimeout: true}
	got := networkFault(t.Context(), err)
	requireCode(t, got, defgo.FaultNetTimeout)
	if !errors.Is(got, err) {
		t.Fatal("timeout cause lost")
	}
}

func TestAttemptCanceledAndPickFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := Session[string, string]{ctx: ctx}
	p, err := s.attempt()
	requireCode(t, err, defgo.FaultNetAborted)
	if p != nil || s.totalAttempt != 0 {
		t.Fatal("attempt started after cancellation")
	}
	cause := errors.New("picker failed")
	c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
		return balancer.PickResult{}, cause
	})))
	s.ctx, s.client, s.request = t.Context(), c, &defgo.WSRequest{}
	p, err = s.attempt()
	if p != nil || !errors.Is(err, cause) || s.totalAttempt != 1 {
		t.Fatalf("attempt: %v, %v", p, err)
	}
}

func TestInvalidWSContinuations(t *testing.T) {
	for _, mode := range []string{"nil-context", "nil-request", "twice", "empty-protocol", "invalid-conn"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			f := newFake()
			calls := 0
			c := defgo.NewClient(defgo.WithEndpoint("http://fake.test"), defgo.WithInterceptors(defgo.WSInterceptor(func(ctx context.Context, r *defgo.WSRequest, next defgo.WSNext) (*defgo.WSConnectionInfo, error) {
				switch mode {
				case "nil-context":
					return next(nil, r)
				case "nil-request":
					return next(ctx, nil)
				case "empty-protocol":
					r.Subprotocols = []string{""}
					return next(ctx, r)
				case "invalid-conn":
					return &defgo.WSConnectionInfo{Conn: struct{}{}}, nil
				default:
					if _, err := next(ctx, r); err != nil {
						return nil, err
					}
					return next(ctx, r)
				}
			})))
			s, err := DefineWebSocket0[string, string]("continuation", Spec0[string, string]{}).Connect(t.Context(), c, WithDialer(WSDialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
				calls++
				return DialResponse{Conn: f}, nil
			})))
			want := defgo.FaultExtInterceptorFailed
			if mode == "empty-protocol" {
				want = defgo.FaultReqBuildFailed
			}
			requireCode(t, err, want)
			if s != nil {
				t.Fatal("invalid interceptor returned a session")
			}
			wantCalls := 0
			if mode == "twice" {
				wantCalls = 1
				await(t, f.closed)
			}
			if calls != wantCalls {
				t.Fatalf("dial calls = %d, want %d", calls, wantCalls)
			}
		})
	}
}

func TestRetryCanceledDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := Session[string, string]{ctx: ctx, options: connectOptions{retry: &defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Hour, MaxDelay: time.Hour}}}
		result := make(chan error, 1)
		go func() { result <- s.retry(defgo.NewFault(defgo.FaultNetUnreachable, "offline", nil), 0) }()
		synctest.Wait() // The retry is sleeping on its backoff timer.
		select {
		case err := <-result:
			t.Fatalf("retry returned before cancellation: %v", err)
		default:
		}
		cancel()
		requireCode(t, <-result, defgo.FaultNetAborted)
	})
}
