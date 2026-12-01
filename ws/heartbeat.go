package ws

import (
	"sync"
	"time"

	"github.com/defjs/defgo"
)

type HeartbeatConfig[InMsg, OutMsg any] struct {
	Interval time.Duration
	Timeout  time.Duration
	Message  func() OutMsg
	IsAck    func(InMsg) bool
}

func (h *HeartbeatConfig[InMsg, OutMsg]) normalize() error {
	if h.Message == nil || h.IsAck == nil || h.Interval < 0 || h.Timeout < 0 {
		return buildFault("invalid websocket heartbeat", nil)
	}
	if h.Interval == 0 {
		h.Interval = 30 * time.Second
	}
	if h.Timeout == 0 {
		h.Timeout = 10 * time.Second
	}
	return nil
}
func (s *Session[InMsg, OutMsg]) isAck(msg InMsg) (ack bool, err error) {
	defer recoverFault(&err, defgo.FaultNetUnreachable)
	return s.heartbeat.IsAck(msg), nil
}
func (s *Session[InMsg, OutMsg]) ping() (f frame, err error) {
	defer recoverFault(&err, defgo.FaultNetUnreachable)
	f, err = s.encode(s.heartbeat.Message())
	if err != nil {
		err = defgo.NewFault(defgo.FaultNetUnreachable, "websocket heartbeat encoding failed", err)
	}
	return
}

type heartbeatState struct {
	mu         sync.Mutex
	timer      *time.Timer
	generation uint64
	waiting    bool
	callbacks  sync.WaitGroup
}

func (h *heartbeatState) ack() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiting = false
	if h.timer != nil && h.timer.Stop() {
		h.callbacks.Done()
	}
	h.timer = nil
}
func (h *heartbeatState) arm(p *activeConn, timeout time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiting = true
	h.generation++
	generation := h.generation
	h.callbacks.Add(1)
	h.timer = time.AfterFunc(timeout, func() {
		defer h.callbacks.Done()
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.waiting && h.generation == generation {
			p.cancel(defgo.NewFault(defgo.FaultNetUnreachable, "websocket heartbeat timeout", nil))
		}
	})
}
func (s *Session[InMsg, OutMsg]) heartbeatLoop(p *activeConn, h *heartbeatState) {
	ticker := time.NewTicker(s.heartbeat.Interval)
	defer ticker.Stop()
	defer func() { h.ack(); h.callbacks.Wait() }()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			h.mu.Lock()
			waiting := h.waiting
			h.mu.Unlock()
			if waiting {
				continue
			}
			f, err := s.ping()
			if err != nil {
				p.cancel(err)
				return
			}
			p.writeMu.Lock()
			if p.ctx.Err() != nil {
				p.writeMu.Unlock()
				return
			}
			// Arm before writing; readLoop disarms immediately, even while Write is blocked.
			h.arm(p, s.heartbeat.Timeout)
			err = p.write(p.ctx, f)
			p.writeMu.Unlock()
			if err != nil {
				p.cancel(connectionFault(err))
				return
			}
		}
	}
}
