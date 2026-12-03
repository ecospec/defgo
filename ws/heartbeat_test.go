package ws

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
)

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
	op := Define[struct{}, wireMessage, wireMessage]("/", WithMeta(map[string]any{"name": "heartbeat"}))
	s, err := op.Connect(testContext(t), defgo.NewClient(defgo.WithEndpoints(server.URL)), struct{}{}, WithHeartbeat(heartbeat()))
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
			op := Define[struct{}, wireMessage, wireMessage]("/", WithMeta(map[string]any{"name": "failover"}))
			s, err := op.Connect(testContext(t), client, struct{}{}, WithHeartbeat(hb), WithOnReconnect(func(info ReconnectInfo) { events <- info }))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			event := await(t, events)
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

func TestHeartbeatNormalizeDefaults(t *testing.T) {
	h := HeartbeatConfig[string, string]{Message: func() string { return "ping" }, IsAck: func(string) bool { return true }}
	if err := h.normalize(); err != nil || h.Interval != 30*time.Second || h.Timeout != 10*time.Second {
		t.Fatalf("defaults %+v %v", h, err)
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
				if err == nil {
					t.Fatal("expected error")
				}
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

func TestHeartbeatEncodingFailure(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	s := fakeSession[string, any](t, f, WithHeartbeat(HeartbeatConfig[string, any]{
		Interval: time.Millisecond, Timeout: time.Second,
		Message: func() any { return make(chan int) }, IsAck: func(string) bool { return false },
	}))
	await(t, s.done)
	if s.terminalErr == nil {
		t.Fatal("expected terminal error")
	}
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
	<-ping
	cancel(context.Canceled)
	p.writeMu.Unlock()
	await(t, done)
	if len(f.writes) != 0 || h.waiting || h.timer != nil {
		t.Fatal("canceled heartbeat armed a timer or wrote a frame")
	}
}
