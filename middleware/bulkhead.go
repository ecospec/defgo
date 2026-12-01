package middleware

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/defjs/defgo"
)

var ErrBulkheadOverflow = errors.New("middleware: concurrency limit queue overflow")

type BulkheadOverflowError struct {
	Key                      string
	MaxConcurrency, MaxQueue int
}

func (e *BulkheadOverflowError) Error() string {
	return fmt.Sprintf("%s: key=%q concurrency=%d queue=%d", ErrBulkheadOverflow, e.Key, e.MaxConcurrency, e.MaxQueue)
}
func (e *BulkheadOverflowError) Is(target error) bool { return target == ErrBulkheadOverflow }

type bulkheadOptions struct {
	key func(defgo.HTTPRequest) string
}
type BulkheadOption func(*bulkheadOptions)

func WithBulkheadKey(fn func(defgo.HTTPRequest) string) BulkheadOption {
	return func(o *bulkheadOptions) { o.key = fn }
}

type bulkheadState struct {
	active  int
	waiters []chan struct{}
}

func ConcurrencyLimitHTTP(maxConcurrent, maxQueued int, opts ...BulkheadOption) defgo.HTTPInterceptor {
	o := bulkheadOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var mu sync.Mutex
	states := make(map[string]*bulkheadState)
	// Called under mu; a handed-off permit remains active until its new owner releases it.
	release := func(key string, s *bulkheadState) {
		if len(s.waiters) > 0 {
			w := s.waiters[0]
			s.waiters = slices.Delete(s.waiters, 0, 1)
			close(w)
		} else {
			s.active--
			if s.active == 0 {
				delete(states, key)
			}
		}
	}
	return func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
		if maxConcurrent <= 0 {
			return nil, defgo.NewFault(defgo.FaultExtInterceptorFailed, "max concurrency must be positive", nil)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := ""
		if o.key != nil {
			key = o.key(*req)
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
				return nil, defgo.NewFault(defgo.FaultExtInterceptorFailed, "bulkhead queue overflow", &BulkheadOverflowError{Key: key, MaxConcurrency: maxConcurrent, MaxQueue: maxQueued})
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
				return nil, err
			}
			mu.Unlock()
		}
		defer func() { mu.Lock(); release(key, s); mu.Unlock() }()
		return next(ctx, req)
	}
}
