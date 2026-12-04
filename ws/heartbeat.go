package ws

import (
	"cmp"
	"errors"
	"sync"
	"time"
)

// HeartbeatConfig configures application-level keepalive frames and ACK matching.
type HeartbeatConfig[InMsg, OutMsg any] struct {
	Interval, Timeout time.Duration
	Message           func() OutMsg
	IsAck             func(InMsg) bool
}
type heartbeatState struct {
	mu      sync.Mutex
	timer   *time.Timer
	gen     uint64
	waiting bool
}

func (h *HeartbeatConfig[InMsg, OutMsg]) normalize() error {
	if h.Interval, h.Timeout = cmp.Or(h.Interval, 30*time.Second), cmp.Or(h.Timeout, 10*time.Second); h.Message == nil || h.IsAck == nil || h.Interval < 0 || h.Timeout < 0 {
		return errors.New("ws: invalid websocket heartbeat")
	}
	return nil
}
func (h *heartbeatState) ack() {
	if h.mu.Lock(); h.timer != nil {
		h.timer.Stop()
	}
	h.waiting, h.timer = false, nil
	h.mu.Unlock()
}
func (s *Session[InMsg, OutMsg]) heartbeatLoop(p *activeConn, h *heartbeatState) {
	s.runHeartbeatLoop(p, h, s.heartbeat.Interval, s.heartbeat.Timeout, s.ping, func(f frame) error {
		return p.write(p.ctx, f)
	})
}

func (s *Session[InMsg, OutMsg]) runHeartbeatLoop(p *activeConn, h *heartbeatState, interval, timeout time.Duration, prepare func() (frame, error), send func(frame) error) {
	ticker := time.NewTicker(interval)
	defer func() { ticker.Stop(); h.ack() }()
	for p.ctx.Err() == nil {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			if h.mu.Lock(); !h.waiting {
				h.mu.Unlock()
				f, err := prepare()
				if err == nil {
					if p.writeMu.Lock(); p.ctx.Err() == nil {
						h.mu.Lock()
						h.waiting, h.gen = true, h.gen+1
						gen := h.gen
						h.timer = time.AfterFunc(timeout, func() {
							if h.mu.Lock(); h.waiting && h.gen == gen {
								p.cancel(errors.New("ws: websocket heartbeat timeout"))
							}
							h.mu.Unlock()
						})
						h.mu.Unlock()
						err = send(f)
					}
					p.writeMu.Unlock()
				}
				if err != nil {
					p.cancel(connectionErr(err))
					return
				}
			} else {
				h.mu.Unlock()
			}
		}
	}
}
