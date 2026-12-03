package ws

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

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

type checkedMessage struct {
	Value int `json:"value"`
}

func (m *checkedMessage) Validate() error {
	if m.Value < 0 {
		return errors.New("negative value")
	}
	return nil
}

type panicMarshal struct{}

func (panicMarshal) MarshalJSON() ([]byte, error) { panic("marshal panic") }

type failedJSONReader struct{ err error }

func (r failedJSONReader) Read([]byte) (int, error) { return 0, r.err }

type cancelOnValidate struct {
	Value  string
	cancel context.CancelFunc
}

func (v cancelOnValidate) Validate() error { v.cancel(); return nil }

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

type edgeConn struct {
	*fakeConn
	read     func(context.Context) (MessageType, []byte, error)
	closeErr error
}

func (c *edgeConn) Read(ctx context.Context) (MessageType, []byte, error) { return c.read(ctx) }
func (c *edgeConn) Close(int, string) error                               { return c.closeErr }

func TestOutgoingQueueFIFO(t *testing.T) {
	assertNoGoroutineLeaks(t)
	first, second := newFake(), newFake()
	dialStarted, releaseDial := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	dial := DialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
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
	if err := s.Send(testContext(t), "overflow"); !errors.Is(err, defgo.ErrBodyTooLarge) {
		t.Fatalf("expected ErrBodyTooLarge, got %v", err)
	}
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

func TestOutgoingBinaryQueueClonesAndRealBytesRoundTrip(t *testing.T) {
	assertNoGoroutineLeaks(t)
	first, second := newFake(), newFake()
	dialing, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	dial := DialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
		if calls.Add(1) == 1 {
			return DialResponse{Conn: first, Status: 101}, nil
		}
		close(dialing)
		<-release
		return DialResponse{Conn: second, Status: 101}, nil
	})
	s := fakeSession[[]byte, []byte](t, first, WithDialer(dial), WithRetry(fastRetry()), WithMaxOutgoingQueueSize(1))
	first.fail(io.EOF)
	await(t, dialing)
	buf := []byte("queued-bytes")
	if err := s.Send(testContext(t), buf); err != nil {
		t.Fatal(err)
	}
	copy(buf, "MUTATED!!!!!")
	close(release)
	if got := await(t, second.writes); got.typ != MessageBinary || string(got.data) != "queued-bytes" {
		t.Fatalf("queued bytes mutated: %+v", got)
	}
	s.Close()

	// Exercise real *rfc6455Conn []byte send/decode fast paths.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := acceptTestSocket(t, w, r, "")
		if err != nil {
			return
		}
		defer conn.CloseNow()
		typ, data, err := conn.Read(r.Context())
		if err == nil {
			_ = conn.Write(r.Context(), typ, data)
		}
		_ = conn.Close(StatusNormalClosure, "")
	}))
	t.Cleanup(srv.Close)
	rs, err := Define[struct{}, []byte, []byte]("/").Connect(testContext(t), defgo.NewClient(defgo.WithEndpoints(srv.URL)), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	if err := rs.Send(testContext(t), []byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	for msg, err := range rs.Messages() {
		if err != nil || !slices.Equal(msg, []byte{1, 2, 3}) {
			t.Fatalf("bytes roundtrip: %v %v", msg, err)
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
			d := DialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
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
				if !errors.Is(err, defgo.ErrBodyTooLarge) {
					t.Fatalf("expected ErrBodyTooLarge, got %v", err)
				}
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
	s := fakeSession[string, string](t, f, WithMaxIncomingQueueSize(2), WithRetry(fastRetry()), WithDialer(DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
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
	if !errors.Is(terminal, defgo.ErrBodyTooLarge) || dials.Load() != 1 {
		t.Fatalf("overflow retried: %d %v", dials.Load(), terminal)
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
			s, err := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "iterate"})).Connect(ctx, defgo.NewClient(defgo.WithEndpoints("http://fake.test")), struct{}{}, WithDialer(fakeDialer(f)))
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
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				}
			case "deadline":
				<-ctx.Done()
				for _, err := range s.Messages() {
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal(err)
					}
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
					if !errors.Is(terminal, io.EOF) {
						t.Fatal(terminal)
					}
				} else if terminal != nil {
					t.Fatal(terminal)
				}
			case "second-consumer":
				next, stop := iter.Pull2(s.Messages())
				next()
				for _, err := range s.Messages() {
					if err == nil || !strings.Contains(err.Error(), "already consumed") {
						t.Fatal(err)
					}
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
	for _, bad := range []any{invalidInput{}, make(chan int), panicMarshal{}} {
		if err := s.Send(testContext(t), bad); err == nil {
			t.Fatalf("expected error for %T", bad)
		}
	}
	canceled, cancel := context.WithCancel(testContext(t))
	cancel()
	if err := s.Send(canceled, "message"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := s.Send(nil, "message"); err == nil {
		t.Fatal("expected nil context error")
	}
	for _, text := range []string{`{"value":`, `{"value":"no"}`, `{"value":-1}`, `{"value":2}`} {
		f.message(text)
	}
	f.fail(CloseError{Code: 1000})
	wantErr := []bool{true, true, true, false}
	n := 0
	for msg, err := range s.Messages() {
		if n >= len(wantErr) {
			t.Fatal("extra message")
		}
		if (err != nil) != wantErr[n] {
			t.Fatalf("msg %d err=%v wantErr=%v", n, err, wantErr[n])
		}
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
	s := fakeSession[[]byte, any](t, f)
	cases := []struct {
		msg  any
		typ  MessageType
		data string
	}{
		{"text", MessageText, "text"},
		{[]byte("bytes"), MessageBinary, "bytes"},
		{wireMessage{Type: "ping"}, MessageText, `{"type":"ping"}`},
	}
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
		if err != nil || !slices.Equal(msg, []byte{0, 255, 1}) {
			t.Fatalf("%v %v", msg, err)
		}
		break
	}
	xStr := Session[string, string]{cr: wire.ExtractClient(defgo.NewClient())}
	if v, err := xStr.decode([]byte("raw")); err != nil || v != "raw" {
		t.Fatalf("%q %v", v, err)
	}
	xBytes := Session[[]byte, string]{cr: wire.ExtractClient(defgo.NewClient())}
	if v, err := xBytes.decode([]byte("raw")); err != nil || string(v) != "raw" {
		t.Fatalf("%q %v", v, err)
	}
	c := defgo.NewClient(defgo.WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	x := Session[wireMessage, wireMessage]{cr: wire.ExtractClient(c)}
	if _, err := x.decode([]byte(`{"unknown":true}`)); err == nil {
		t.Fatal("expected RejectUnknownMembers error")
	}
	if v, err := (&Session[wireMessage, wireMessage]{cr: wire.ExtractClient(defgo.NewClient())}).decode([]byte(`{"type":"ok"}`)); err != nil || v.Type != "ok" {
		t.Fatalf("%+v %v", v, err)
	}
}

func TestRetryExhaustionAndOutageReset(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b, c := newFake(), newFake(), newFake()
	var calls atomic.Int64
	d := DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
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
		if !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
	}
}

func TestSendFailureReconnectAndConcurrentClose(t *testing.T) {
	assertNoGoroutineLeaks(t)
	a, b := newFake(), newFake()
	a.write = func(context.Context, MessageType, []byte) error { return io.EOF }
	var calls atomic.Int64
	d := DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
		if calls.Add(1) == 1 {
			return DialResponse{Conn: a}, nil
		}
		return DialResponse{Conn: b}, nil
	})
	events := make(chan ReconnectInfo, 1)
	s := fakeSession[string, string](t, a, WithDialer(d), WithRetry(fastRetry()), WithOnReconnect(func(i ReconnectInfo) { events <- i }))
	if err := s.Send(testContext(t), "fail"); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	await(t, events)
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() { s.Info(); _ = s.Send(t.Context(), "race"); s.Close() })
	}
	wg.Wait()
	if err := s.Send(testContext(t), "closed"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSendWritePanicDoesNotStrandMutex(t *testing.T) {
	assertNoGoroutineLeaks(t)
	f := newFake()
	f.write = func(context.Context, MessageType, []byte) error { panic("custom connection") }
	s := fakeSession[string, string](t, f)
	if err := s.Send(testContext(t), "panic"); err == nil {
		t.Fatal("expected error")
	}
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
	if err := await(t, sent); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestDecodeCustomUnmarshalerErrors(t *testing.T) {
	cause := errors.New("custom decoder failed")
	for _, tc := range []struct {
		name         string
		unmarshalers *jsonv2.Unmarshalers
		semantic     bool
	}{
		{"plain", jsonv2.UnmarshalFunc(func([]byte, *wireMessage) error { return cause }), true},
		{"streaming-plain", jsonv2.UnmarshalFromFunc(func(*jsontext.Decoder, *wireMessage) error { return cause }), true},
		{"streaming-io", jsonv2.UnmarshalFromFunc(func(*jsontext.Decoder, *wireMessage) error {
			_, err := jsontext.NewDecoder(failedJSONReader{cause}).ReadValue()
			return err
		}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := jsonv2.WithUnmarshalers(tc.unmarshalers)
			s := Session[wireMessage, string]{cr: wire.ExtractClient(defgo.NewClient(defgo.WithJSONOptions(opts)))}
			got, err := s.decode([]byte(`{}`))
			if got != (wireMessage{}) || !errors.Is(err, cause) {
				t.Fatalf("decode = %+v, %v", got, err)
			}
		})
	}
}

func TestSessionStateErrors(t *testing.T) {
	cause := errors.New("terminal failure")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name string
		s    *Session[string, string]
	}{
		{"canceled", &Session[string, string]{ctx: ctx}},
		{"terminal-error", &Session[string, string]{ctx: t.Context(), terminal: true, terminalErr: cause}},
		{"terminal-clean", &Session[string, string]{ctx: t.Context(), terminal: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.s.Send(t.Context(), "message")
			if err == nil {
				t.Fatal("expected error")
			}
			if tc.name == "terminal-error" && err != cause {
				t.Fatalf("terminal cause lost: %v", err)
			}
		})
	}
	var nilSession *Session[string, string]
	if err := nilSession.Send(t.Context(), "message"); err == nil {
		t.Fatal("expected nil session error")
	}
}

func TestSendCanceledDuringEncoding(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := Session[string, cancelOnValidate]{jsonOpts: wire.ExtractClient(defgo.NewClient()).JSONOptions}
	if err := s.Send(ctx, cancelOnValidate{cancel: cancel}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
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
			s.mu.Lock()
			switch mode {
			case "caller-canceled":
				cancel()
			case "connection-swapped":
				s.active = q
			case "session-closed":
				s.closed.Store(true)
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
			} else if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if len(old.writes) != 0 {
				t.Fatal("wrote on stale connection")
			}
		})
	}
}

func TestSendWriteErrorCauses(t *testing.T) {
	for _, mode := range []string{"caller-canceled", "session-canceled", "clean-close"} {
		t.Run(mode, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := newFake()
			s := fakeSession[string, string](t, f)
			f.write = func(context.Context, MessageType, []byte) error {
				switch mode {
				case "caller-canceled":
					cancel()
				case "session-canceled":
					s.cancel()
				}
				if mode == "clean-close" {
					return CloseError{Code: StatusNormalClosure}
				}
				return io.ErrClosedPipe
			}
			err := s.Send(ctx, "message")
			if err == nil {
				t.Fatal("expected error")
			}
			if (mode == "caller-canceled" || mode == "session-canceled") && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if mode == "clean-close" {
				await(t, s.done)
				if s.terminalErr != nil {
					t.Fatal(s.terminalErr)
				}
			}
		})
	}
}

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
					s.closed.Store(true)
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
				s.closed.Store(closed)
				if !closed {
					cancel()
				}
				return nil
			}
			err := s.flush(&activeConn{ctx: t.Context(), conn: f})
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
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
	d := DialerFunc(func(ctx context.Context, _ string, _ DialOptions) (DialResponse, error) {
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
	op := Define[struct{}, string, string]("/", WithMeta(map[string]any{"name": "close"}))
	s, err := op.Connect(t.Context(), defgo.NewClient(defgo.WithEndpoints("http://fake.test")), struct{}{}, WithDialer(DialerFunc(func(context.Context, string, DialOptions) (DialResponse, error) {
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

func TestSendNoWatchContextsAndValidation(t *testing.T) {
	assertNoGoroutineLeaks(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := acceptTestSocket(t, w, r, "")
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			typ, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if err := conn.Write(r.Context(), typ, data); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	parentCtx, cancelParent := context.WithCancel(testContext(t))
	defer cancelParent()
	s, err := Define[struct{}, string, string]("/").Connect(parentCtx, defgo.NewClient(defgo.WithEndpoints(srv.URL)), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	childCtx, cancelChild := context.WithCancel(parentCtx)
	defer cancelChild()
	ctxs := []context.Context{parentCtx, context.Background(), s.ctx, childCtx}
	for i, ctx := range ctxs {
		if err := s.Send(ctx, "msg-"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	next, stop := iter.Pull2(s.Messages())
	defer stop()
	for i := range ctxs {
		got, err, ok := next()
		if !ok || err != nil || got != "msg-"+strconv.Itoa(i) {
			t.Fatalf("msg %d: got=%q err=%v ok=%v", i, got, err, ok)
		}
	}
	if err := s.Send(parentCtx, "\xff"); err == nil {
		t.Fatal("expected invalid UTF-8 error from writeNoWatch")
	}
}

type fastPathSwapCtx struct {
	context.Context
	calls int
	swap  func()
}

func (c *fastPathSwapCtx) Err() error {
	c.calls++
	if c.calls == 2 && c.swap != nil {
		c.swap()
	}
	return c.Context.Err()
}

func TestSendFastPathRecheckAndConnCancel(t *testing.T) {
	a, b := newFake(), newFake()
	p := &activeConn{ctx: t.Context(), conn: a}
	q := &activeConn{ctx: t.Context(), conn: b}
	s := &Session[string, string]{ctx: t.Context(), active: p, ready: true}
	s.activeReady.Store(p)

	ctx := &fastPathSwapCtx{
		Context: t.Context(),
		swap: func() {
			s.mu.Lock()
			s.active = q
			s.activeReady.Store(nil)
			s.mu.Unlock()
		},
	}
	if err := s.Send(ctx, "fallback"); err != nil {
		t.Fatal(err)
	}
	if got := await(t, b.writes); string(got.data) != "fallback" {
		t.Fatalf("got %q, want fallback", got.data)
	}
	if len(a.writes) != 0 {
		t.Fatal("wrote to stale activeReady connection")
	}

	assertNoGoroutineLeaks(t)
	f := newFake()
	s2 := fakeSession[string, string](t, f, WithRetry(defgo.RetryOptions{NoRetries: true}))
	p2 := s2.activeReady.Load()
	cause := errors.New("conn dropped")
	f.write = func(context.Context, MessageType, []byte) error {
		p2.cancel(cause)
		return io.ErrClosedPipe
	}
	if err := s2.Send(t.Context(), "fail"); !errors.Is(err, cause) {
		t.Fatalf("got %v, want %v", err, cause)
	}
}

func TestMessagesBlockingSelectAndDoneDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		s := &Session[string, string]{ctx: ctx, incoming: make(chan incomingMessage[string], 1)}
		gotErr := make(chan error, 1)
		go func() {
			for _, err := range s.Messages() {
				gotErr <- err
			}
		}()
		synctest.Wait()
		cancel()
		if err := <-gotErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected Canceled, got %v", err)
		}
	})

	synctest.Test(t, func(t *testing.T) {
		s := &Session[string, string]{ctx: t.Context(), incoming: make(chan incomingMessage[string], 1)}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for msg, err := range s.Messages() {
				t.Errorf("unexpected item %q %v", msg, err)
			}
		}()
		synctest.Wait()
		s.closed.Store(true)
		s.incoming <- incomingMessage[string]{value: "late"}
		<-done
	})

	term := errors.New("terminal")
	for range 20 {
		synctest.Test(t, func(t *testing.T) {
			s := &Session[string, string]{
				ctx:         t.Context(),
				incoming:    make(chan incomingMessage[string], 4),
				done:        make(chan struct{}),
				terminalErr: term,
			}
			var got []string
			var gotErr error
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				for msg, err := range s.Messages() {
					if err != nil {
						gotErr = err
					} else {
						got = append(got, msg)
					}
				}
			}()
			synctest.Wait()
			s.incoming <- incomingMessage[string]{value: "a"}
			s.incoming <- incomingMessage[string]{value: "b"}
			close(s.done)
			<-finished
			if !slices.Equal(got, []string{"a", "b"}) || !errors.Is(gotErr, term) {
				t.Fatalf("got=%v err=%v", got, gotErr)
			}
		})
	}
}
