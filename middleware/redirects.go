package middleware

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

// ErrTooManyRedirects is returned when the configured redirect hop limit is exceeded.
var ErrTooManyRedirects = errors.New("middleware: too many redirects")

type redirectOptions struct {
	maxRedirects     int
	sensitiveHeaders []string
}

// RedirectOption configures Redirects middleware behavior.
type RedirectOption func(*redirectOptions)

// WithMaxRedirects sets the maximum number of redirect hops to follow (default 10; 0 disallows redirects).
func WithMaxRedirects(n int) RedirectOption {
	return func(o *redirectOptions) {
		o.maxRedirects = max(0, n)
	}
}

// WithSensitiveRedirectHeaders configures extra headers stripped on cross-origin redirects or HTTPS-to-HTTP downgrades.
func WithSensitiveRedirectHeaders(keys ...string) RedirectOption {
	return func(o *redirectOptions) {
		o.sensitiveHeaders = append(o.sensitiveHeaders, keys...)
	}
}

// Redirects returns a Middleware that follows HTTP 301, 302, 303, 307, and 308 redirects.
func Redirects(opts ...RedirectOption) defgo.Middleware {
	o := redirectOptions{maxRedirects: 10}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			curReq := req
			for hops := 0; ; hops++ {
				resp, err := next.RoundTrip(curReq)
				if err != nil || resp == nil {
					return resp, err
				}
				switch resp.StatusCode {
				case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
				default:
					if hops > 0 && resp.Request == nil {
						resp.Request = curReq
					}
					return resp, nil
				}
				loc := resp.Header.Get("Location")
				if loc == "" {
					if hops > 0 && resp.Request == nil {
						resp.Request = curReq
					}
					return resp, nil
				}
				drainRedirectBody(resp.Body)
				if hops >= o.maxRedirects {
					return nil, fmt.Errorf("%w (%d)", ErrTooManyRedirects, o.maxRedirects)
				}
				baseReq := curReq
				if resp.Request != nil && resp.Request.URL != nil {
					baseReq = resp.Request
				}
				targetURL, err := baseReq.URL.Parse(loc)
				if err != nil || (targetURL.Scheme != "http" && targetURL.Scheme != "https") || targetURL.Host == "" || targetURL.User != nil {
					if err == nil {
						err = fmt.Errorf("middleware: unsupported redirect target %q", loc)
					}
					return nil, err
				}
				nextReq, err := buildRedirectRequest(curReq, baseReq.URL, targetURL, resp.StatusCode, o.sensitiveHeaders)
				if err != nil {
					return nil, err
				}
				curReq = nextReq
			}
		})
	}
}

func drainRedirectBody(rc io.ReadCloser) {
	if rc == nil || rc == http.NoBody {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(rc, 4096))
	_ = rc.Close()
}

func buildRedirectRequest(prevReq *http.Request, baseURL, targetURL *url.URL, status int, extraSensitive []string) (*http.Request, error) {
	method, dropBody := redirectMethod(prevReq.Method, status)
	hopCtx := wire.WithRedirectHop(prevReq.Context())
	crossOrigin := wire.IsCrossOriginRedirect(hopCtx) || !sameRedirectOrigin(baseURL, targetURL)
	if crossOrigin {
		hopCtx = wire.WithCrossOriginRedirect(hopCtx)
	}
	nextReq := prevReq.Clone(hopCtx)
	nextReq.Method = method
	nextReq.URL = targetURL
	if crossOrigin {
		nextReq.Host = ""
		stripSensitiveHeaders(nextReq.Header, extraSensitive)
	}
	if dropBody {
		nextReq.Body = http.NoBody
		nextReq.GetBody = nil
		nextReq.ContentLength = 0
		nextReq.Header.Del("Content-Length")
		nextReq.Header.Del("Content-Type")
		nextReq.Header.Del("Content-Encoding")
		return nextReq, nil
	}
	if prevReq.Body != nil && prevReq.Body != http.NoBody {
		if prevReq.GetBody == nil {
			return nil, defgo.ErrStreamNotSeekable
		}
		body, err := prevReq.GetBody()
		if err != nil {
			return nil, err
		}
		nextReq.Body = body
		nextReq.GetBody = prevReq.GetBody
		nextReq.ContentLength = prevReq.ContentLength
	}
	return nextReq, nil
}

func redirectMethod(method string, status int) (string, bool) {
	switch status {
	case http.StatusSeeOther:
		if method == http.MethodHead {
			return http.MethodHead, true
		}
		return http.MethodGet, true
	case http.StatusMovedPermanently, http.StatusFound:
		if method == http.MethodPost {
			return http.MethodGet, true
		}
		return method, method == http.MethodGet || method == http.MethodHead
	default:
		return method, method == http.MethodGet || method == http.MethodHead
	}
}

func sameRedirectOrigin(a, b *url.URL) bool {
	if a == nil || b == nil || a.User != nil || b.User != nil {
		return false
	}
	sa, sb := strings.ToLower(a.Scheme), strings.ToLower(b.Scheme)
	if sa != sb || !strings.EqualFold(a.Hostname(), b.Hostname()) {
		return false
	}
	return effectiveRedirectPort(sa, a.Port()) == effectiveRedirectPort(sb, b.Port())
}

func effectiveRedirectPort(scheme, port string) string {
	if port != "" {
		return port
	}
	if scheme == "https" {
		return "443"
	}
	return "80"
}

func stripSensitiveHeaders(h http.Header, extra []string) {
	for _, k := range []string{"Authorization", "Proxy-Authorization", "Cookie", "X-Api-Key", "X-Auth-Token", "Idempotency-Key", "X-Idempotency-Key", "X-Csrf-Token"} {
		h.Del(k)
	}
	for _, k := range extra {
		h.Del(k)
	}
}
