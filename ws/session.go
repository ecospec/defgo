package ws

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/defjs/defgo"
)

type frame struct {
	typ  MessageType
	data []byte
}
type incomingMessage[T any] struct {
	value T
	err   error
}

// Session owns a single-consumer message stream and its reconnecting transport.
// Close or exhaust Messages to release the session. Callbacks must return promptly.
type Session[InMsg, OutMsg any] struct {
	ctx              context.Context
	cancel           context.CancelFunc
	client           *defgo.Client
	options          connectOptions
	heartbeat        *HeartbeatConfig[InMsg, OutMsg]
	request          *defgo.WSRequest
	totalAttempt     int
	mu               sync.Mutex
	active           *activeConn
	ready            bool
	info             defgo.WSConnectionInfo
	closed, terminal bool
	terminalErr      error
	outgoing         []frame
	incoming         chan incomingMessage[InMsg]
	notify           chan struct{}
	done             chan struct{}
	consuming        atomic.Bool
}

func (s *Session[InMsg, OutMsg]) signal() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}
func (s *Session[InMsg, OutMsg]) Info() defgo.WSConnectionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	info := s.info
	info.Headers = info.Headers.Clone()
	return info
}
func (s *Session[InMsg, OutMsg]) encode(msg OutMsg) (f frame, err error) {
	defer recoverFault(&err, defgo.FaultReqBuildFailed)
	if err = validate(msg, defgo.FaultReqInputInvalid); err != nil {
		return f, err
	}
	f.typ = MessageText
	switch v := any(msg).(type) {
	case string:
		f.data = []byte(v)
	case defgo.Text:
		f.data = []byte(v)
	case []byte:
		f.typ, f.data = MessageBinary, bytes.Clone(v)
	case defgo.Bytes:
		f.typ, f.data = MessageBinary, bytes.Clone(v)
	default:
		f.data, err = jsonv2.Marshal(msg, s.client.JSONOptions())
		if err != nil {
			return f, buildFault("websocket encoding failed", err)
		}
	}
	return f, nil
}
func (s *Session[InMsg, OutMsg]) decode(data []byte) (msg InMsg, err error) {
	defer recoverFault(&err, defgo.FaultResStructMismatch)
	switch dst := any(&msg).(type) {
	case *string:
		*dst = string(data)
	case *defgo.Text:
		*dst = defgo.Text(data)
	case *[]byte:
		*dst = bytes.Clone(data)
	case *defgo.Bytes:
		*dst = defgo.Bytes(bytes.Clone(data))
	default:
		if err = jsonv2.Unmarshal(data, &msg, s.client.JSONOptions()); err != nil {
			code := defgo.ClassifyJSONError(err)
			if code == "" {
				code = defgo.FaultResDecodeFailed
			}
			var zero InMsg
			return zero, defgo.NewFault(code, "websocket decoding failed", err)
		}
	}
	if _, ok := any(&msg).(defgo.Validator); ok {
		err = validate(&msg, defgo.FaultResStructMismatch)
	} else {
		err = validate(msg, defgo.FaultResStructMismatch)
	}
	if err != nil {
		var zero InMsg
		return zero, err
	}
	return msg, nil
}

// stateError is called with mu held.
func (s *Session[InMsg, OutMsg]) stateError() error {
	if s.closed {
		return defgo.NewFault(defgo.FaultNetAborted, "websocket session closed", nil)
	}
	if err := contextFault(s.ctx); err != nil {
		return err
	}
	if s.terminal {
		if s.terminalErr != nil {
			return s.terminalErr
		}
		return defgo.NewFault(defgo.FaultNetUnreachable, "websocket session ended", nil)
	}
	return nil
}
func (s *Session[InMsg, OutMsg]) Send(ctx context.Context, msg OutMsg) (err error) {
	defer recoverFault(&err, defgo.FaultReqBuildFailed)
	if err = contextFault(ctx); err != nil {
		return err
	}
	if s == nil {
		return buildFault("nil websocket session", nil)
	}
	f, err := s.encode(msg)
	if err != nil {
		return err
	}
	for {
		if err = contextFault(ctx); err != nil {
			return err
		}
		s.mu.Lock()
		if err = s.stateError(); err != nil {
			s.mu.Unlock()
			return err
		}
		p := s.active
		if !s.ready || p == nil || p.ctx.Err() != nil {
			if s.options.outgoing <= 0 || len(s.outgoing) >= s.options.outgoing {
				s.mu.Unlock()
				return defgo.NewFault(defgo.FaultCapBufferExceeded, "websocket outgoing queue exceeded", defgo.ErrBufferExceeded)
			}
			s.outgoing = append(s.outgoing, f)
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		p.writeMu.Lock()
		if err = contextFault(ctx); err != nil {
			p.writeMu.Unlock()
			return err
		}
		s.mu.Lock()
		current := s.active == p && s.ready && p.ctx.Err() == nil
		err = s.stateError()
		s.mu.Unlock()
		if err != nil {
			p.writeMu.Unlock()
			return err
		}
		if !current {
			p.writeMu.Unlock()
			continue
		}
		// Connection cancellation also interrupts writes with an unrelated caller context.
		writeCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(p.ctx, cancel)
		err = p.write(writeCtx, f)
		stop()
		cancel()
		p.writeMu.Unlock()
		if err != nil {
			if e := contextFault(ctx); e != nil {
				return e
			}
			if e := contextFault(s.ctx); e != nil {
				return e
			}
			fault := connectionFault(err)
			p.cancel(fault)
			if errors.Is(fault, errCleanClose) {
				return defgo.NewFault(defgo.FaultNetUnreachable, "websocket closed normally", nil)
			}
			return fault
		}
		return nil
	}
}
func (s *Session[InMsg, OutMsg]) Messages() iter.Seq2[InMsg, error] {
	return func(yield func(InMsg, error) bool) {
		var zero InMsg
		if !s.consuming.CompareAndSwap(false, true) {
			yield(zero, buildFault("websocket messages already consumed", nil))
			return
		}
		defer s.Close()
		for {
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return
			}
			if err := contextFault(s.ctx); err != nil {
				s.mu.Unlock()
				yield(zero, err)
				return
			}
			select {
			case item := <-s.incoming:
				s.mu.Unlock()
				if !yield(item.value, item.err) {
					return
				}
				continue
			default:
			}
			ended, err := s.terminal, s.terminalErr
			s.mu.Unlock()
			if ended {
				if err != nil {
					yield(zero, err)
				}
				return
			}
			select {
			case <-s.notify:
			case <-s.ctx.Done():
			}
		}
	}
}
func (s *Session[InMsg, OutMsg]) Close() error {
	s.mu.Lock()
	first := !s.closed
	s.closed = true
	s.outgoing = nil
	for len(s.incoming) > 0 {
		<-s.incoming
	}
	p := s.active
	s.mu.Unlock()
	s.cancel()
	s.signal()
	if first && p != nil {
		// The connection watcher interrupts the close handshake if the peer is dead.
		if err := p.conn.Close(1000, ""); err != nil {
			_ = p.conn.CloseNow()
		}
	}
	<-s.done
	return nil
}
func (s *Session[InMsg, OutMsg]) readLoop(p *activeConn, heartbeat *heartbeatState) {
	for {
		typ, data, err := p.conn.Read(p.ctx)
		if err != nil {
			p.cancel(connectionFault(err))
			return
		}
		if typ == 0 {
			p.cancel(errCleanClose)
			return
		}
		if p.ctx.Err() != nil {
			return
		}
		msg, err := s.decode(data)
		if err != nil {
			var zero InMsg
			msg = zero
		}
		if err == nil && s.heartbeat != nil {
			ack, ackErr := s.isAck(msg)
			if ackErr != nil {
				p.cancel(ackErr)
				return
			}
			if ack {
				heartbeat.ack()
				continue
			}
		}
		s.mu.Lock()
		if s.closed || s.ctx.Err() != nil {
			s.mu.Unlock()
			return
		}
		select {
		case s.incoming <- incomingMessage[InMsg]{msg, err}:
			s.mu.Unlock()
			s.signal()
		default:
			s.mu.Unlock()
			p.cancel(defgo.NewFault(defgo.FaultCapBufferExceeded, "websocket incoming queue exceeded", defgo.ErrBufferExceeded))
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
		if s.closed || s.ctx.Err() != nil {
			s.mu.Unlock()
			return contextFault(s.ctx)
		}
		if len(s.outgoing) == 0 {
			s.ready = true
			s.mu.Unlock()
			s.signal()
			return nil
		}
		f := s.outgoing[0]
		s.mu.Unlock()
		if err := p.write(p.ctx, f); err != nil {
			return connectionFault(err)
		}
		s.mu.Lock()
		// Close may have cleared the queue while the write was in flight.
		if len(s.outgoing) > 0 {
			s.outgoing[0] = frame{}
			s.outgoing = s.outgoing[1:]
		}
		s.mu.Unlock()
	}
}
func (s *Session[InMsg, OutMsg]) observe(p *activeConn, cause error) (err error) {
	defer recoverFault(&err, defgo.FaultExtObserverFailed)
	if fn := s.options.onReconnect; fn != nil {
		fn(ReconnectInfo{Attempt: p.info.Attempt, Endpoint: p.info.Endpoint, URL: p.info.URL, CorrelationID: p.info.CorrelationID, Err: cause})
	}
	return nil
}
func (s *Session[InMsg, OutMsg]) serve(p *activeConn, reconnectCause error) error {
	var wg sync.WaitGroup
	heartbeat := &heartbeatState{}
	wg.Go(func() { <-p.ctx.Done(); _ = p.conn.CloseNow() })
	wg.Go(func() { s.readLoop(p, heartbeat) })
	if s.heartbeat != nil {
		wg.Go(func() { s.heartbeatLoop(p, heartbeat) })
	}
	if err := s.flush(p); err != nil {
		p.cancel(err)
	} else if reconnectCause != nil {
		if err := s.observe(p, reconnectCause); err != nil {
			p.cancel(err)
		}
	}
	<-p.ctx.Done()
	s.mu.Lock()
	s.active, s.ready = nil, false
	s.mu.Unlock()
	wg.Wait()
	// Wait for direct sends to leave the old socket before reporting its outcome.
	p.writeMu.Lock()
	p.writeMu.Unlock()
	err := context.Cause(p.ctx)
	if s.ctx.Err() != nil || errors.Is(err, errCleanClose) {
		err = nil
	}
	if f, ok := defgo.AsFault(err); ok {
		// Each fault owns its metadata; callers may still hold the original Send error.
		clone := *f
		err = clone.WithMeta(defgo.ResponseMeta{Status: p.status, Headers: p.info.Headers, URL: p.info.URL, Endpoint: p.info.Endpoint, Attempt: p.info.Attempt, CorrelationID: p.info.CorrelationID})
	}
	p.finish(err)
	return err
}
func (s *Session[InMsg, OutMsg]) loop(p *activeConn) {
	var terminal error
	defer func() {
		s.mu.Lock()
		s.terminal, s.terminalErr = true, terminal
		s.outgoing = nil
		s.mu.Unlock()
		s.signal()
		close(s.done)
	}()
	var reconnectCause error
	for {
		err := s.serve(p, reconnectCause)
		if s.ctx.Err() != nil {
			terminal = contextFault(s.ctx)
			return
		}
		if err == nil {
			return
		}
		switch defgo.CodeOf(err) {
		case defgo.FaultCapBufferExceeded, defgo.FaultExtObserverFailed, defgo.FaultExtHookFailed:
			terminal = err
			return
		}
		reconnectCause = err
		p, err = s.open(err)
		if err != nil {
			terminal = err
			return
		}
		s.mu.Lock()
		s.active, s.ready, s.info = p, false, p.info
		s.mu.Unlock()
	}
}
