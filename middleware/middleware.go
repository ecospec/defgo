package middleware

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

func cloneSetHeader(req *http.Request, canonKey, val string) *http.Request {
	r := *req
	if len(req.Header) == 0 {
		r.Header = http.Header{canonKey: {val}}
		return &r
	}
	h := make(http.Header, len(req.Header)+1)
	for k, vs := range req.Header {
		h[k] = slices.Clip(vs)
	}
	h[canonKey] = []string{val}
	r.Header = h
	return &r
}
func hasHeader(h http.Header, canonKey string) bool {
	vs := h[canonKey]
	return len(vs) > 0 && vs[0] != ""
}
func closeReqBody(req *http.Request) {
	if req != nil && req.Body != nil {
		_ = req.Body.Close()
	}
}
func BasicAuth(user, pass string) defgo.Middleware {
	value := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if wire.IsCrossOriginRedirect(req.Context()) || hasHeader(req.Header, "Authorization") {
				return next.RoundTrip(req)
			}
			return next.RoundTrip(cloneSetHeader(req, "Authorization", value))
		})
	}
}
func IdempotencyKey(headerName string, keyFn ...func(*http.Request) string) defgo.Middleware {
	if headerName = http.CanonicalHeaderKey(strings.TrimSpace(headerName)); headerName == "" {
		headerName = "Idempotency-Key"
	}
	gen := func(*http.Request) string { return wire.NewCorrelationID() }
	if len(keyFn) > 0 && keyFn[0] != nil {
		gen = keyFn[0]
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			isTarget := req.Method == http.MethodPost || req.Method == http.MethodPatch || strings.EqualFold(req.Method, http.MethodPost) || strings.EqualFold(req.Method, http.MethodPatch)
			if wire.IsCrossOriginRedirect(req.Context()) || !isTarget || hasHeader(req.Header, headerName) {
				return next.RoundTrip(req)
			}
			if key := gen(req); key != "" {
				return next.RoundTrip(cloneSetHeader(req, headerName, key))
			}
			return next.RoundTrip(req)
		})
	}
}

var ErrBulkheadOverflow = errors.New("middleware: concurrency limit queue overflow")

type (
	BulkheadOverflowError struct {
		Key                      string
		MaxConcurrency, MaxQueue int
	}
	BulkheadOption func(*func(*http.Request) string)
	bulkheadState  struct {
		active  int
		waiters []chan struct{}
	}
)

func (e *BulkheadOverflowError) Error() string {
	return fmt.Sprintf("%s: key=%q concurrency=%d queue=%d", ErrBulkheadOverflow, e.Key, e.MaxConcurrency, e.MaxQueue)
}
func (e *BulkheadOverflowError) Is(target error) bool { return target == ErrBulkheadOverflow }
func WithBulkheadKey(fn func(*http.Request) string) BulkheadOption {
	return func(k *func(*http.Request) string) { *k = fn }
}

func ConcurrencyLimit(maxConcurrent, maxQueued int, opts ...BulkheadOption) defgo.Middleware {
	var keyFn func(*http.Request) string
	for _, opt := range opts {
		if opt != nil {
			opt(&keyFn)
		}
	}
	var (
		mu     sync.Mutex
		single bulkheadState
		states map[string]*bulkheadState
	)
	if keyFn != nil {
		states = make(map[string]*bulkheadState)
	}
	release := func(key string, s *bulkheadState) {
		if len(s.waiters) > 0 {
			close(s.waiters[0])
			s.waiters = slices.Delete(s.waiters, 0, 1)
		} else if s.active--; s.active == 0 && states != nil {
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
			key, s := "", &single
			if keyFn != nil {
				key = keyFn(req)
			}
			if mu.Lock(); keyFn != nil {
				if s = states[key]; s == nil {
					s = &bulkheadState{}
					states[key] = s
				}
			}
			if s.active < maxConcurrent {
				s.active++
			} else if maxQueued >= 0 && len(s.waiters) >= maxQueued {
				mu.Unlock()
				closeReqBody(req)
				return nil, &BulkheadOverflowError{Key: key, MaxConcurrency: maxConcurrent, MaxQueue: maxQueued}
			} else {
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
			}
			mu.Unlock()
			defer func() { mu.Lock(); release(key, s); mu.Unlock() }()
			return next.RoundTrip(req)
		})
	}
}

type (
	refreshingBearerOptions struct {
		header        string
		read          func() string
		refresh       func(context.Context, string) (string, error)
		shouldRefresh func(*http.Response) bool
	}
	RefreshingBearerOption func(*refreshingBearerOptions)
	tokenFlight            struct {
		done         chan struct{}
		cancel       context.CancelFunc
		waiters      int
		stale, token string
		err          error
	}
)

func WithTokenReader(fn func() string) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) { o.read = fn }
}
func WithTokenRefresher(fn func(context.Context, string) (string, error)) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) { o.refresh = fn }
}
func WithRefreshHeader(name string) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) {
		if k := http.CanonicalHeaderKey(strings.TrimSpace(name)); k != "" {
			o.header = k
		}
	}
}
func WithShouldRefresh(fn func(*http.Response) bool) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) {
		if fn != nil {
			o.shouldRefresh = fn
		}
	}
}

func refreshBearerFlight(ctx context.Context, stale string, seen *tokenFlight, mu *sync.Mutex, flight **tokenFlight, o refreshingBearerOptions) (string, error) {
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		mu.Lock()
		if tok := o.read(); tok != stale {
			mu.Unlock()
			return tok, nil
		}
		if f := *flight; f != nil {
			select {
			case <-f.done:
				if f == seen || f.stale != stale {
					*flight = nil
				}
			default:
			}
		}
		var refreshCtx context.Context
		f, owner := *flight, false
		if f == nil {
			var cancel context.CancelFunc
			refreshCtx, cancel = context.WithCancel(context.WithoutCancel(ctx))
			f, owner = &tokenFlight{done: make(chan struct{}), cancel: cancel, waiters: 1, stale: stale}, true
			*flight = f
		} else {
			f.waiters++
		}
		mu.Unlock()
		if owner {
			go func() {
				defer func() {
					if p := recover(); p != nil {
						f.err = fmt.Errorf("refresh callback panicked: %v", p)
					}
					f.cancel()
					close(f.done)
				}()
				f.token, f.err = o.refresh(refreshCtx, stale)
			}()
		}
		select {
		case <-ctx.Done():
			mu.Lock()
			f.waiters--
			abandoned := f.waiters == 0
			if abandoned && *flight == f {
				*flight = nil
			}
			mu.Unlock()
			if abandoned {
				f.cancel()
			}
			return "", ctx.Err()
		case <-f.done:
			if f.stale == stale {
				return f.token, f.err
			}
		}
	}
}
func RefreshingBearer(opts ...RefreshingBearerOption) defgo.Middleware {
	o := refreshingBearerOptions{header: "Authorization", shouldRefresh: func(r *http.Response) bool { return r != nil && r.StatusCode == http.StatusUnauthorized }}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var (
		mu     sync.Mutex
		flight *tokenFlight
	)
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if o.read == nil || o.refresh == nil {
				closeReqBody(req)
				return nil, errors.New("middleware: token reader and refresher are required")
			}
			if wire.IsCrossOriginRedirect(req.Context()) {
				return next.RoundTrip(req)
			}
			mu.Lock()
			seen := flight
			mu.Unlock()
			used := o.read()
			resp, err := next.RoundTrip(cloneSetHeader(req, o.header, "Bearer "+used))
			if err != nil || !o.shouldRefresh(resp) || (req.Body != nil && req.Body != http.NoBody && req.GetBody == nil) {
				return resp, err
			}
			if resp != nil {
				_ = wire.DrainAndClose(resp.Body, 4096)
			}
			token, err := refreshBearerFlight(req.Context(), used, seen, &mu, &flight, o)
			if err != nil {
				return nil, fmt.Errorf("middleware: token refresh failed: %w", err)
			}
			retryReq := cloneSetHeader(req, o.header, "Bearer "+token)
			if req.GetBody != nil {
				if retryReq.Body, err = req.GetBody(); err != nil {
					return nil, err
				}
			}
			return next.RoundTrip(retryReq)
		})
	}
}
