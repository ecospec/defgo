// Package restyadapter exposes Resty as a standard HTTP transport for defgo.
package restyadapter

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"resty.dev/v3"
)

type options struct{ client *resty.Client }

// Option configures the transport. Options are applied in order.
type Option func(*options)

// WithClient clones c before configuration. Nil is ignored.
// shortcut: rc.4 shares http.Client and transport; revisit when Resty deep-clones them.
// Configure those on a dedicated client before passing it here.
func WithClient(c *resty.Client) Option {
	return func(o *options) {
		if c != nil {
			o.client = c.Clone(context.Background())
		}
	}
}

// WithTransport sets Resty's underlying transport. Nil is ignored.
func WithTransport(rt http.RoundTripper) Option {
	return WithConfigure(func(c *resty.Client) {
		if rt != nil {
			c.SetTransport(rt)
		}
	})
}

// WithConfigure configures Resty before the transport is used. Nil is ignored.
func WithConfigure(fn func(*resty.Client)) Option {
	return func(o *options) {
		if fn != nil {
			fn(o.client)
		}
	}
}

// NewRoundTripper delegates requests through Resty while leaving response bodies
// open for the caller. Configure middleware before using the transport concurrently.
func NewRoundTripper(opts ...Option) http.RoundTripper {
	o := options{client: resty.New()}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return &roundTripper{client: o.client}
}

type roundTripper struct{ client *resty.Client }

func (rt *roundTripper) RoundTrip(httpReq *http.Request) (*http.Response, error) {
	if httpReq == nil || httpReq.URL == nil {
		if httpReq != nil && httpReq.Body != nil {
			_ = httpReq.Body.Close()
		}
		return nil, errors.New("restyadapter: request and URL must be non-nil")
	}
	rr := rt.client.R().SetContext(httpReq.Context()).
		SetResponseDoNotParse(true).
		SetMethodDeleteAllowPayload(true).
		SetMethodGetAllowPayload(true)
	rr.SetHeaderMultiValues(httpReq.Header)
	// rc.4 joins header values; retain separate values and caller-owned slices.
	for key, values := range httpReq.Header {
		rr.Header[http.CanonicalHeaderKey(key)] = slices.Clone(values)
	}
	if httpReq.Host != "" && httpReq.Header.Get("Host") == "" {
		rr.SetHeader("Host", httpReq.Host)
	}
	if httpReq.Body != nil && httpReq.Body != http.NoBody {
		rr.SetBody(httpReq.Body)
		if httpReq.ContentLength >= 0 {
			rr.SetContentLength(httpReq.ContentLength)
		}
	}
	res, err := rr.Execute(httpReq.Method, httpReq.URL.String())
	if err != nil {
		if httpReq.Body != nil && (res == nil || res.Request == nil || res.Request.RawRequest == nil) {
			_ = httpReq.Body.Close()
		}
		if res != nil {
			if res.Body != nil {
				_ = res.Body.Close()
			} else if res.RawResponse != nil && res.RawResponse.Body != nil {
				_ = res.RawResponse.Body.Close()
			}
		}
		return nil, err
	}
	if res == nil || res.RawResponse == nil {
		if httpReq.Body != nil {
			_ = httpReq.Body.Close()
		}
		if res != nil && res.Body != nil {
			_ = res.Body.Close()
		}
		return nil, errors.New("restyadapter: missing HTTP response")
	}
	out := *res.RawResponse
	out.Body = res.Body
	if out.Body == nil {
		out.Body = http.NoBody
	}
	if out.Header == nil {
		out.Header = make(http.Header)
	}
	if out.Request == nil {
		out.Request = httpReq
	}
	return &out, nil
}
