package ws

import (
	"bytes"
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

const (
	msgAny uint8 = iota
	msgString
	msgBytes
	msgJSON
)

type frame struct {
	typ  MessageType
	data []byte
}
type incomingMessage[T any] struct {
	value T
	err   error
}
type terminalError struct{ cause error }

func (e terminalError) Error() string { return e.cause.Error() }
func (e terminalError) Unwrap() error { return e.cause }

var errSessionEnded = errors.New("ws: websocket session ended")

// Session owns a single-consumer message stream and its reconnecting transport.
// Close or exhaust Messages to release the session. Callbacks must return promptly.
type Session[InMsg, OutMsg any] struct {
	ctx                            context.Context
	parentCtx                      context.Context
	cancel                         context.CancelFunc
	cr                             *wire.ClientRuntime
	jsonOpts                       jsonv2.Options
	options                        connectOptions
	heartbeat                      *HeartbeatConfig[InMsg, OutMsg]
	pingInterval, pingTimeout      time.Duration
	opPath, relPath, correlationID string
	query                          url.Values
	headers                        http.Header
	meta                           map[string]any
	policy                         *wire.RetryPolicy
	inKind, outKind                uint8
	noInValidate, noOutValidate    bool
	totalAttempt                   int
	mu                             sync.Mutex
	active                         *activeConn
	activeReady                    atomic.Pointer[activeConn]
	ready, terminal                bool
	closed                         atomic.Bool
	info                           ConnectionInfo
	terminalErr                    error
	outgoing                       []frame
	incoming                       chan incomingMessage[InMsg]
	done                           chan struct{}
	consuming                      atomic.Bool
}

func (s *Session[InMsg, OutMsg]) jsonOptions() jsonv2.Options {
	if s.cr != nil {
		return s.cr.JSONOptions
	}
	return s.jsonOpts
}
func (s *Session[InMsg, OutMsg]) isAck(msg InMsg) (ack bool, err error) {
	defer recoverError(&err)
	return s.heartbeat.IsAck(msg), nil
}
func (s *Session[InMsg, OutMsg]) ping() (f frame, err error) {
	defer recoverTerminalError(&err)
	if f, err = s.encode(s.heartbeat.Message()); err != nil {
		return f, terminalError{cause: fmt.Errorf("ws: heartbeat encoding failed: %w", err)}
	}
	return f, nil
}

// Info returns a snapshot of the active connection's handshake metadata.
func (s *Session[InMsg, OutMsg]) Info() ConnectionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	info := s.info
	info.Headers = info.Headers.Clone()
	return info
}
func (s *Session[InMsg, OutMsg]) encode(msg OutMsg) (f frame, err error) {
	switch s.outKind {
	case msgString:
		return frame{MessageText, []byte(*(*string)(unsafe.Pointer(&msg)))}, nil
	case msgBytes:
		return frame{MessageBinary, *(*[]byte)(unsafe.Pointer(&msg))}, nil
	}
	defer recoverError(&err)
	if !s.noOutValidate {
		if err = validate(msg); err != nil {
			return f, err
		}
	}
	if s.outKind == msgAny {
		switch v := any(msg).(type) {
		case string:
			return frame{MessageText, []byte(v)}, nil
		case []byte:
			return frame{MessageBinary, v}, nil
		}
	}
	if f.data, err = jsonv2.Marshal(msg, s.jsonOptions()); err != nil {
		return f, fmt.Errorf("ws: encoding failed: %w", err)
	}
	f.typ = MessageText
	return f, nil
}
func (s *Session[InMsg, OutMsg]) decode(data []byte) (InMsg, error) {
	return s.decodeOwned(data, true)
}
func (s *Session[InMsg, OutMsg]) decodeOwned(data []byte, clone bool) (InMsg, error) {
	var v InMsg
	k := s.inKind
	if k == msgAny {
		k, _ = typeMeta[InMsg]()
	}
	switch k {
	case msgString:
		*(*string)(unsafe.Pointer(&v)) = string(data)
		return v, nil
	case msgBytes:
		if clone {
			data = bytes.Clone(data)
		}
		*(*[]byte)(unsafe.Pointer(&v)) = data
		return v, nil
	}
	return s.decodeJSON(data)
}
func (s *Session[InMsg, OutMsg]) decodeJSON(data []byte) (msg InMsg, err error) {
	defer recoverError(&err)
	var v InMsg
	if err = jsonv2.Unmarshal(data, &v, s.jsonOptions()); err != nil {
		return msg, fmt.Errorf("ws: decoding failed: %w", err)
	}
	if !s.noInValidate {
		if _, ok := any(&v).(defgo.Validator); ok {
			err = validate(&v)
		} else {
			err = validate(v)
		}
		if err != nil {
			return msg, err
		}
	}
	return v, nil
}

// stateError is called with mu held.
func (s *Session[InMsg, OutMsg]) stateError() error {
	if s.closed.Load() {
		return fmt.Errorf("ws: websocket session closed: %w", context.Canceled)
	}
	if s.ctx != nil && s.ctx.Err() != nil {
		return context.Cause(s.ctx)
	}
	if s.terminal {
		return cmp.Or(s.terminalErr, errSessionEnded)
	}
	return nil
}

// writeActive writes f on p with p.writeMu held, unlocking p.writeMu before handling errors.
func (s *Session[InMsg, OutMsg]) writeActive(ctx context.Context, p *activeConn, f frame) (err error) {
	if f.typ == 0 {
		err = s.writePingFrame(ctx, p, f.data)
	} else if rc, ok := p.conn.(*rfc6455Conn); ok {
		if ctx.Done() == nil || ctx == s.parentCtx || ctx == s.ctx {
			err = rc.writeNoWatch(f.typ, f.data)
		} else {
			err = rc.Write(ctx, f.typ, f.data)
		}
	} else if ctx.Done() == nil {
		err = p.write(p.ctx, f)
	} else {
		writeCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(p.ctx, cancel)
		err = p.write(writeCtx, f)
		stop()
		cancel()
	}
	p.writeMu.Unlock()
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if s.ctx != nil && s.ctx.Err() != nil {
		return context.Cause(s.ctx)
	}
	if p.ctx != nil && p.ctx.Err() != nil {
		return context.Cause(p.ctx)
	}
	err = connectionErr(err)
	p.cancel(err)
	return err
}

func (s *Session[InMsg, OutMsg]) writePingFrame(ctx context.Context, p *activeConn, payload []byte) error {
	if rc, ok := p.conn.(*rfc6455Conn); ok {
		if ctx.Done() == nil || ctx == s.parentCtx || ctx == s.ctx {
			return rc.pingNoWatch(payload)
		}
		return rc.Ping(ctx, payload)
	}
	writeCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(p.ctx, cancel)
	err := p.ping(writeCtx, payload)
	stop()
	cancel()
	return err
}

// Ping sends an RFC 6455 Ping control frame (payload at most 125 bytes) on the active connection.
func (s *Session[InMsg, OutMsg]) Ping(ctx context.Context, payload []byte) error {
	if ctx == nil || s == nil {
		return errors.New("ws: nil session or context")
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if len(payload) > 125 {
		return errors.New("ws: ping payload exceeds 125 bytes")
	}
	return s.sendFrame(ctx, frame{data: payload}, false)
}

// Send encodes and writes msg on the active WebSocket connection, or queues it while reconnecting.
func (s *Session[InMsg, OutMsg]) Send(ctx context.Context, msg OutMsg) (err error) {
	defer recoverError(&err)
	if ctx == nil || s == nil {
		return errors.New("ws: nil session or context")
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	f, err := s.encode(msg)
	if err != nil {
		return err
	}
	if p := s.activeReady.Load(); p != nil && !s.closed.Load() {
		p.writeMu.Lock()
		if ctx.Err() == nil && s.activeReady.Load() == p && !s.closed.Load() && p.ctx.Err() == nil && s.ctx.Err() == nil {
			return s.writeActive(ctx, p, f)
		}
		p.writeMu.Unlock()
	}
	return s.sendFrame(ctx, f, true)
}

func (s *Session[InMsg, OutMsg]) sendFrame(ctx context.Context, f frame, queue bool) error {
	for {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		s.mu.Lock()
		if err := s.stateError(); err != nil {
			s.mu.Unlock()
			return err
		}
		p := s.active
		if !s.ready || p == nil || p.ctx.Err() != nil {
			if !queue {
				s.mu.Unlock()
				return errors.New("ws: websocket not connected")
			}
			if s.options.outgoing <= 0 || len(s.outgoing) >= s.options.outgoing {
				s.mu.Unlock()
				return fmt.Errorf("%w: websocket outgoing queue exceeded", defgo.ErrBodyTooLarge)
			}
			if f.typ == MessageBinary {
				f.data = bytes.Clone(f.data)
			}
			s.outgoing = append(s.outgoing, f)
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		p.writeMu.Lock()
		if ctx.Err() != nil {
			p.writeMu.Unlock()
			return context.Cause(ctx)
		}
		s.mu.Lock()
		if err := s.stateError(); err != nil || s.active != p || !s.ready || p.ctx.Err() != nil {
			s.mu.Unlock()
			p.writeMu.Unlock()
			if err != nil {
				return err
			}
			continue
		}
		s.mu.Unlock()
		return s.writeActive(ctx, p, f)
	}
}

// Messages iterates decoded incoming WebSocket messages until session closure or terminal error.
// Messages may only be consumed once per Session.
func (s *Session[InMsg, OutMsg]) Messages() iter.Seq2[InMsg, error] {
	return func(yield func(InMsg, error) bool) {
		var zero InMsg
		if !s.consuming.CompareAndSwap(false, true) {
			yield(zero, errors.New("ws: websocket messages already consumed"))
			return
		}
		defer s.Close()
		for ended := false; ; {
			if s.closed.Load() || s.ctx.Err() != nil {
				if !s.closed.Load() {
					yield(zero, context.Cause(s.ctx))
				}
				return
			}
			var item incomingMessage[InMsg]
			select {
			case item = <-s.incoming:
			default:
				if ended {
					if s.terminalErr != nil {
						yield(zero, s.terminalErr)
					}
					return
				}
				select {
				case item = <-s.incoming:
					if s.closed.Load() || s.ctx.Err() != nil {
						continue
					}
				case <-s.ctx.Done():
					continue
				case <-s.done:
					ended = true
					continue
				}
			}
			if !yield(item.value, item.err) {
				return
			}
		}
	}
}

// Close terminates the active WebSocket connection and stops reconnect handling.
func (s *Session[InMsg, OutMsg]) Close() error {
	s.mu.Lock()
	p := s.active
	if p != nil && !s.closed.Load() {
		p.graceful.Store(true)
	}
	first := !s.closed.Swap(true)
	s.activeReady.Store(nil)
	s.outgoing = nil
	s.mu.Unlock()
	if first && p != nil {
		if p.conn.Close(1000, "") != nil {
			_ = p.conn.CloseNow()
		}
		if p.gracefulDone != nil {
			close(p.gracefulDone)
		}
	}
	if s.cancel != nil {
		s.cancel()
	}
	if s.done != nil {
		<-s.done
	}
	for {
		select {
		case <-s.incoming:
		default:
			return nil
		}
	}
}
func (s *Session[InMsg, OutMsg]) readLoop(p *activeConn, heartbeat *heartbeatState) {
	read, clone := p.conn.Read, true
	if rc, ok := p.conn.(*rfc6455Conn); ok {
		read, clone = rc.readNoWatch, false
	}
	for {
		typ, data, err := read(p.ctx)
		if err != nil {
			p.cancel(connectionErr(err))
			return
		}
		if typ == 0 {
			p.cancel(errCleanClose)
			return
		}
		if p.ctx.Err() != nil {
			return
		}
		msg, err := s.decodeOwned(data, clone)
		if err == nil && s.heartbeat != nil {
			if ack, ackErr := s.isAck(msg); ackErr != nil {
				p.cancel(ackErr)
				return
			} else if ack {
				heartbeat.ack()
				continue
			}
		}
		if s.closed.Load() || s.ctx.Err() != nil {
			return
		}
		select {
		case s.incoming <- incomingMessage[InMsg]{msg, err}:
		default:
			p.cancel(fmt.Errorf("%w: websocket incoming queue exceeded", defgo.ErrBodyTooLarge))
			return
		}
	}
}
func (s *Session[InMsg, OutMsg]) flush(p *activeConn) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	for {
		if p.ctx.Err() != nil {
			return context.Cause(p.ctx)
		}
		s.mu.Lock()
		if err := s.stateError(); err != nil {
			s.mu.Unlock()
			return err
		}
		if len(s.outgoing) == 0 {
			s.ready = true
			s.activeReady.Store(p)
			s.mu.Unlock()
			return nil
		}
		f := s.outgoing[0]
		s.mu.Unlock()
		if err := p.write(p.ctx, f); err != nil {
			return connectionErr(err)
		}
		s.mu.Lock()
		if len(s.outgoing) > 0 {
			s.outgoing[0], s.outgoing = frame{}, s.outgoing[1:]
		}
		s.mu.Unlock()
	}
}
func (s *Session[InMsg, OutMsg]) observe(p *activeConn, cause error) (err error) {
	defer recoverTerminalError(&err)
	if fn := s.options.onReconnect; fn != nil {
		fn(ReconnectInfo{Attempt: p.info.Attempt, Endpoint: p.info.Endpoint, URL: p.info.URL, CorrelationID: p.info.CorrelationID, Err: cause})
	}
	return nil
}
func (s *Session[InMsg, OutMsg]) serve(p *activeConn, cause error) error {
	var wg sync.WaitGroup
	hb := &heartbeatState{}
	var pongHB *heartbeatState
	hasPongHook := false
	if s.pingInterval > 0 {
		pongHB = &heartbeatState{}
		if ps, ok := p.conn.(interface{ setOnPong(func([]byte)) }); ok {
			ps.setOnPong(func([]byte) { pongHB.ack() })
			hasPongHook = true
		}
	}
	wg.Go(func() {
		<-p.ctx.Done()
		if p.graceful.Load() && p.gracefulDone != nil {
			<-p.gracefulDone
		}
		_ = p.conn.CloseNow()
	})
	wg.Go(func() { s.readLoop(p, hb) })
	if s.heartbeat != nil {
		wg.Go(func() { s.heartbeatLoop(p, hb) })
	}
	if s.pingInterval > 0 {
		wg.Go(func() {
			s.runHeartbeatLoop(p, pongHB, s.pingInterval, s.pingTimeout,
				func() (frame, error) { return frame{}, nil },
				func(frame) error {
					if err := p.ping(p.ctx, nil); err != nil {
						return err
					}
					if !hasPongHook {
						pongHB.ack()
					}
					return nil
				},
			)
		})
	}
	if err := s.flush(p); err != nil {
		p.cancel(err)
	} else if cause != nil {
		if err := s.observe(p, cause); err != nil {
			p.cancel(err)
		}
	}
	<-p.ctx.Done()
	err := context.Cause(p.ctx)
	if s.ctx.Err() != nil || errors.Is(err, errCleanClose) {
		err = nil
	}
	s.mu.Lock()
	s.activeReady.Store(nil)
	s.active, s.ready = nil, false
	if err == nil || isTerminalSessionError(err) || !wire.EligibleForRetry(s.policy, "") {
		s.terminal = true
		if err != nil {
			s.terminalErr = err
		} else if s.ctx.Err() != nil {
			s.terminalErr = context.Cause(s.ctx)
		}
		s.outgoing = nil
	}
	s.mu.Unlock()
	wg.Wait()
	p.writeMu.Lock()
	p.writeMu.Unlock()
	p.finish(err)
	return err
}
func isTerminalSessionError(err error) bool {
	_, ok := errors.AsType[terminalError](err)
	return ok || errors.Is(err, defgo.ErrBodyTooLarge) || isPermanentCloseCode(CloseStatus(err))
}
func (s *Session[InMsg, OutMsg]) loop(p *activeConn) {
	var terminal, cause error
	defer func() {
		s.mu.Lock()
		s.terminal, s.terminalErr, s.outgoing = true, terminal, nil
		s.mu.Unlock()
		close(s.done)
	}()
	for {
		err := s.serve(p, cause)
		if s.ctx.Err() != nil {
			terminal = context.Cause(s.ctx)
			return
		}
		if err == nil || isTerminalSessionError(err) {
			terminal = err
			return
		}
		cause = err
		if p, err = s.open(s.ctx, err); err != nil {
			terminal = err
			return
		}
		s.mu.Lock()
		s.active, s.ready, s.info = p, false, p.info
		s.mu.Unlock()
	}
}
