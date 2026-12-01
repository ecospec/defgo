// Package reqadapter bridges req's transport to the standard http.RoundTripper interface.
package reqadapter

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/imroc/req/v3"
)

type options struct {
	client             *req.Client
	transport          *req.Transport
	configure          []func(*req.Client)
	transportConfigure []func(*req.Transport)
}

// Option configures a round tripper before its first request.
type Option func(*options)

// WithClient uses a clone of c, leaving c's headers and transport unchanged.
// A nil client is ignored.
func WithClient(c *req.Client) Option {
	return func(o *options) {
		if c != nil {
			o.client = c.Clone()
		}
	}
}

// WithTransport uses t in place of the client's transport. A nil transport is ignored.
// The transport is shared; do not reconfigure it while requests are running.
func WithTransport(t *req.Transport) Option {
	return func(o *options) {
		if t != nil {
			o.transport = t
		}
	}
}

// WithConfigure configures the selected client after WithClient and WithTransport.
// Only default headers and transport settings apply: client-level retries,
// redirects, cookies, and req.Request middleware are not run. For HTTP middleware,
// use c.GetTransport().WrapRoundTripFunc. A nil callback is ignored.
func WithConfigure(fn func(*req.Client)) Option {
	return func(o *options) {
		if fn != nil {
			o.configure = append(o.configure, fn)
		}
	}
}

// WithTransportConfigure configures the underlying transport after client callbacks.
// A nil callback is ignored.
func WithTransportConfigure(fn func(*req.Transport)) Option {
	return func(o *options) {
		if fn != nil {
			o.transportConfigure = append(o.transportConfigure, fn)
		}
	}
}

// NewRoundTripper creates a streaming transport with per-request header precedence.
// Callbacks run once during construction, in registration order within each kind.
// Automatic charset conversion is disabled to preserve response bytes.
func NewRoundTripper(opts ...Option) http.RoundTripper {
	o := options{}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.client == nil {
		o.client = req.C()
	}
	if o.transport != nil {
		o.client.Transport = o.transport
	}
	for _, fn := range o.configure {
		fn(o.client)
	}
	transport := o.client.GetTransport()
	for _, fn := range o.transportConfigure {
		fn(transport)
	}
	// Charset sniffing/conversion belongs above the transport, especially for streams.
	transport.DisableAutoDecode()
	return &roundTripper{transport: transport, headers: o.client.Headers.Clone()}
}

type roundTripper struct {
	transport *req.Transport
	headers   http.Header
}

func (t *roundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if r == nil {
		return nil, errors.New("reqadapter: nil request")
	}
	if r.URL == nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, errors.New("reqadapter: nil request URL")
	}
	r2 := r.Clone(r.Context())
	if r2.Header == nil {
		r2.Header = make(http.Header)
	}
defaults:
	for key, values := range t.headers {
		for existing := range r2.Header {
			if strings.EqualFold(existing, key) {
				continue defaults
			}
		}
		r2.Header[key] = slices.Clone(values)
	}
	resp, err := t.transport.RoundTrip(r2)
	if resp != nil && resp.Request == nil {
		resp.Request = r2
	}
	return resp, err
}

func (t *roundTripper) CloseIdleConnections() { t.transport.CloseIdleConnections() }
