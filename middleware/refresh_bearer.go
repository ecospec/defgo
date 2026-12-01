package middleware

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"github.com/defjs/defgo"
)

type refreshingBearerOptions struct {
	read          func() string
	refresh       func(context.Context, string) (string, error)
	header        string
	shouldRefresh func(*defgo.HTTPResponse) bool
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
		if name != "" {
			o.header = name
		}
	}
}
func WithShouldRefresh(fn func(*defgo.HTTPResponse) bool) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) {
		if fn != nil {
			o.shouldRefresh = fn
		}
	}
}

type tokenFlight struct {
	done         chan struct{}
	stale, token string
	err          error
}

func RefreshingBearerHTTP(opts ...RefreshingBearerOption) defgo.HTTPInterceptor {
	o := refreshingBearerOptions{header: "Authorization", shouldRefresh: func(r *defgo.HTTPResponse) bool { return r != nil && r.Status == http.StatusUnauthorized }}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var mu sync.Mutex
	var flight *tokenFlight
	// A generation observed before sending distinguishes delayed 401s from a new call.
	selectFlight := func(stale string, seen *tokenFlight) (string, *tokenFlight, bool) {
		mu.Lock()
		defer mu.Unlock()
		if token := o.read(); token != stale {
			return token, nil, false
		}
		if flight != nil {
			select {
			case <-flight.done:
				if flight != seen && flight.stale == stale {
					return "", flight, false
				}
			default:
				return "", flight, false
			}
		}
		flight = &tokenFlight{done: make(chan struct{}), stale: stale}
		return "", flight, true
	}
	refresh := func(ctx context.Context, stale string, seen *tokenFlight) (string, error) {
		for {
			token, f, owner := selectFlight(stale, seen)
			if f == nil {
				return token, nil
			}
			if owner {
				func() {
					defer func() {
						if p := recover(); p != nil {
							f.err = fmt.Errorf("refresh callback panicked: %v", p)
						}
						close(f.done)
					}()
					f.token, f.err = o.refresh(ctx, stale)
				}()
				return f.token, f.err
			}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-f.done:
				if f.stale == stale {
					return f.token, f.err
				}
			}
		}
	}

	authorize := func(req *defgo.HTTPRequest, token string) *defgo.HTTPRequest {
		r := req.Clone()
		if r.Headers == nil {
			r.Headers = make(http.Header)
		}
		r.Headers.Set(o.header, "Bearer "+token)
		return r
	}
	return func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
		if o.read == nil || o.refresh == nil {
			return nil, defgo.NewFault(defgo.FaultExtInterceptorFailed, "token reader and refresher are required", nil)
		}
		mu.Lock()
		seen := flight
		mu.Unlock()
		used := o.read()
		resp, err := next(ctx, authorize(req, used))
		if err != nil || !req.Replayable || !o.shouldRefresh(resp) {
			return resp, err
		}
		token, err := refresh(ctx, used, seen)
		if err != nil {
			return resp, defgo.NewFault(defgo.FaultExtInterceptorFailed, "token refresh failed", err)
		}
		return next(ctx, authorize(req, token))
	}
}
