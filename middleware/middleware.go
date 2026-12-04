package middleware

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

func cloneSetHeader(req *http.Request, key, val string) *http.Request {
	r := req.Clone(req.Context())
	if r.Header == nil {
		r.Header = make(http.Header)
	}
	r.Header.Set(key, val)
	return r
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
			if wire.IsCrossOriginRedirect(req.Context()) || (req.Header != nil && req.Header.Get("Authorization") != "") {
				return next.RoundTrip(req)
			}
			return next.RoundTrip(cloneSetHeader(req, "Authorization", value))
		})
	}
}
func IdempotencyKey(headerName string, keyFn ...func(*http.Request) string) defgo.Middleware {
	if strings.TrimSpace(headerName) == "" {
		headerName = "Idempotency-Key"
	}
	gen := func(*http.Request) string { return wire.NewCorrelationID() }
	if len(keyFn) > 0 && keyFn[0] != nil {
		gen = keyFn[0]
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if wire.IsCrossOriginRedirect(req.Context()) ||
				(!strings.EqualFold(req.Method, http.MethodPost) && !strings.EqualFold(req.Method, http.MethodPatch)) ||
				(req.Header != nil && req.Header.Get(headerName) != "") {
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

type BulkheadOverflowError struct {
	Key                      string
	MaxConcurrency, MaxQueue int
}

func (e *BulkheadOverflowError) Error() string {
	return fmt.Sprintf("%s: key=%q concurrency=%d queue=%d", ErrBulkheadOverflow, e.Key, e.MaxConcurrency, e.MaxQueue)
}
func (e *BulkheadOverflowError) Is(target error) bool { return target == ErrBulkheadOverflow }
func WithBulkheadKey(fn func(*http.Request) string) BulkheadOption {
	return func(k *func(*http.Request) string) { *k = fn }
}

type (
	BulkheadOption func(*func(*http.Request) string)
	bulkheadState  struct {
		active  int
		waiters []chan struct{}
	}
)

func ConcurrencyLimit(maxConcurrent, maxQueued int, opts ...BulkheadOption) defgo.Middleware {
	var keyFn func(*http.Request) string
	for _, opt := range opts {
		if opt != nil {
			opt(&keyFn)
		}
	}
	var mu sync.Mutex
	var single bulkheadState
	var states map[string]*bulkheadState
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
			mu.Lock()
			if keyFn != nil {
				if s = states[key]; s == nil {
					s = &bulkheadState{}
					states[key] = s
				}
			}
			if s.active < maxConcurrent {
				s.active++
				mu.Unlock()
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
				mu.Unlock()
			}
			defer func() { mu.Lock(); release(key, s); mu.Unlock() }()
			return next.RoundTrip(req)
		})
	}
}

type refreshingBearerOptions struct {
	header        string
	read          func() string
	refresh       func(context.Context, string) (string, error)
	shouldRefresh func(*http.Response) bool
}
type RefreshingBearerOption func(*refreshingBearerOptions)

func WithTokenReader(fn func() string) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) { o.read = fn }
}
func WithTokenRefresher(fn func(context.Context, string) (string, error)) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) { o.refresh = fn }
}
func WithRefreshHeader(name string) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) {
		if strings.TrimSpace(name) != "" {
			o.header = name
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

type tokenFlight struct {
	done         chan struct{}
	cancel       context.CancelFunc
	waiters      int
	stale, token string
	err          error
}

func RefreshingBearer(opts ...RefreshingBearerOption) defgo.Middleware {
	o := refreshingBearerOptions{header: "Authorization", shouldRefresh: func(r *http.Response) bool { return r != nil && r.StatusCode == http.StatusUnauthorized }}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var mu sync.Mutex
	var flight *tokenFlight
	refresh := func(ctx context.Context, stale string, seen *tokenFlight) (string, error) {
		for {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			mu.Lock()
			if tok := o.read(); tok != stale {
				mu.Unlock()
				return tok, nil
			}
			f, owner := flight, false
			if f != nil {
				select {
				case <-f.done:
					if f == seen || f.stale != stale {
						f = nil
					}
				default:
				}
			}
			var refreshCtx context.Context
			if f == nil {
				var cancel context.CancelFunc
				refreshCtx, cancel = context.WithCancel(context.WithoutCancel(ctx))
				f, owner = &tokenFlight{done: make(chan struct{}), cancel: cancel, waiters: 1, stale: stale}, true
				flight = f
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
				if abandoned && flight == f {
					flight = nil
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
			if resp != nil && resp.Body != nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
			}
			token, err := refresh(req.Context(), used, seen)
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
