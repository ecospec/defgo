package middleware

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"

	"github.com/ecospec/defgo"
)

// ErrBulkheadOverflow is returned (wrapped inside *BulkheadOverflowError) when
// the concurrency limit's wait queue is full.
var ErrBulkheadOverflow = errors.New("middleware: concurrency limit queue overflow")

// BulkheadOverflowError describes the rejected key and configured bounds when
// ConcurrencyLimit overflows.
type BulkheadOverflowError struct {
	Key                      string
	MaxConcurrency, MaxQueue int
}

// Error implements the error interface.
func (e *BulkheadOverflowError) Error() string {
	return fmt.Sprintf("%s: key=%q concurrency=%d queue=%d", ErrBulkheadOverflow, e.Key, e.MaxConcurrency, e.MaxQueue)
}

// Is allows errors.Is(err, ErrBulkheadOverflow) to match *BulkheadOverflowError.
func (e *BulkheadOverflowError) Is(target error) bool { return target == ErrBulkheadOverflow }

type bulkheadOptions struct {
	key func(*http.Request) string
}

// BulkheadOption configures ConcurrencyLimit.
type BulkheadOption func(*bulkheadOptions)

// WithBulkheadKey selects a per-key concurrency bucket from req.
func WithBulkheadKey(fn func(*http.Request) string) BulkheadOption {
	return func(o *bulkheadOptions) { o.key = fn }
}

type bulkheadState struct {
	active  int
	waiters []chan struct{}
}

func closeReqBody(req *http.Request) {
	if req != nil && req.Body != nil {
		_ = req.Body.Close()
	}
}

// ConcurrencyLimit limits in-flight requests per key, queuing up to maxQueued
// waiters (or unlimited if maxQueued < 0) before failing with *BulkheadOverflowError.
func ConcurrencyLimit(maxConcurrent, maxQueued int, opts ...BulkheadOption) defgo.Middleware {
	var o bulkheadOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var mu sync.Mutex
	states := make(map[string]*bulkheadState)
	// Called under mu; a handed-off permit stays active until its new owner releases it.
	release := func(key string, s *bulkheadState) {
		if len(s.waiters) > 0 {
			w := s.waiters[0]
			s.waiters = slices.Delete(s.waiters, 0, 1)
			close(w)
			return
		}
		s.active--
		if s.active == 0 {
			delete(states, key)
		}
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if maxConcurrent <= 0 {
				closeReqBody(req)
				return nil, errors.New("middleware: max concurrency must be positive")
			}
			ctx := req.Context()
			if err := ctx.Err(); err != nil {
				closeReqBody(req)
				return nil, err
			}
			key := ""
			if o.key != nil {
				key = o.key(req)
			}
			mu.Lock()
			s := states[key]
			if s == nil {
				s = &bulkheadState{}
				states[key] = s
			}
			if s.active < maxConcurrent {
				s.active++
				mu.Unlock()
			} else {
				if maxQueued >= 0 && len(s.waiters) >= maxQueued {
					mu.Unlock()
					closeReqBody(req)
					return nil, &BulkheadOverflowError{
						Key:            key,
						MaxConcurrency: maxConcurrent,
						MaxQueue:       maxQueued,
					}
				}
				w := make(chan struct{})
				s.waiters = append(s.waiters, w)
				mu.Unlock()
				select {
				case <-w:
				case <-ctx.Done():
				}
				mu.Lock()
				if err := ctx.Err(); err != nil {
					if i := slices.Index(s.waiters, w); i >= 0 {
						s.waiters = slices.Delete(s.waiters, i, i+1)
					} else {
						release(key, s)
					}
					mu.Unlock()
					closeReqBody(req)
					return nil, err
				}
				mu.Unlock()
			}
			defer func() {
				mu.Lock()
				release(key, s)
				mu.Unlock()
			}()
			return next.RoundTrip(req)
		})
	}
}
