package middleware

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/ecospec/defgo"
)

type refreshingBearerOptions struct {
	header        string
	read          func() string
	refresh       func(context.Context, string) (string, error)
	shouldRefresh func(*http.Response) bool
}

// RefreshingBearerOption configures RefreshingBearer.
type RefreshingBearerOption func(*refreshingBearerOptions)

// WithTokenReader supplies a callback returning the current bearer token.
func WithTokenReader(fn func() string) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) { o.read = fn }
}

// WithTokenRefresher supplies the singleflight token refresh callback receiving
// the token that just failed authentication and returning the new token.
func WithTokenRefresher(fn func(context.Context, string) (string, error)) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) { o.refresh = fn }
}

// WithRefreshHeader overrides the authorization header name (default "Authorization").
func WithRefreshHeader(name string) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) {
		if strings.TrimSpace(name) != "" {
			o.header = name
		}
	}
}

// WithShouldRefresh overrides the response predicate triggering token refresh
// (default: status == 401 Unauthorized).
func WithShouldRefresh(fn func(*http.Response) bool) RefreshingBearerOption {
	return func(o *refreshingBearerOptions) {
		if fn != nil {
			o.shouldRefresh = fn
		}
	}
}

type tokenFlight struct {
	done  chan struct{}
	stale string
	token string
	err   error
}

// RefreshingBearer injects a bearer token on outgoing requests and coalesces
// concurrent token refreshes via singleflight before replaying replayable
// requests.
func RefreshingBearer(opts ...RefreshingBearerOption) defgo.Middleware {
	o := refreshingBearerOptions{
		header:        "Authorization",
		shouldRefresh: func(resp *http.Response) bool { return resp != nil && resp.StatusCode == http.StatusUnauthorized },
	}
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

	authorize := func(req *http.Request, token string) *http.Request {
		r := req.Clone(req.Context())
		if r.Header == nil {
			r.Header = make(http.Header)
		}
		r.Header.Set(o.header, "Bearer "+token)
		return r
	}

	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if o.read == nil || o.refresh == nil {
				closeReqBody(req)
				return nil, errors.New("middleware: token reader and refresher are required")
			}
			mu.Lock()
			seen := flight
			mu.Unlock()
			used := o.read()

			firstReq := authorize(req, used)
			resp, err := next.RoundTrip(firstReq)
			if err != nil || !o.shouldRefresh(resp) || (req.Body != nil && req.GetBody == nil) {
				return resp, err
			}
			if resp != nil && resp.Body != nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
			}
			token, refreshErr := refresh(req.Context(), used, seen)
			if refreshErr != nil {
				return nil, fmt.Errorf("middleware: token refresh failed: %w", refreshErr)
			}
			retryReq := authorize(req, token)
			if req.GetBody != nil {
				body, bodyErr := req.GetBody()
				if bodyErr != nil {
					return nil, bodyErr
				}
				retryReq.Body = body
			}
			return next.RoundTrip(retryReq)
		})
	}
}
