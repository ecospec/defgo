package defgo

import (
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

func init() {
	wire.ExtractClient = func(client any) *wire.ClientRuntime {
		if c, ok := client.(*Client); ok && c != nil {
			return c.runtime()
		}
		return nil
	}
}

type (
	RetryContext       = wire.RetryDecisionInput
	RetryBudgetOptions = wire.RetryBudgetConfig
	ClientOption       func(*Client)
	CallOption         func(*callOptions)
)

type RetryOptions struct {
	MaxRetries                                         int
	NoRetries, IgnoreRetryAfter                        bool
	BaseDelay, MaxDelay, MaxRetryAfter, AttemptTimeout time.Duration
	Factor, Jitter                                     float64
	Methods                                            []string
	StatusCodes                                        []int
	ShouldRetry                                        func(RetryContext) (bool, error)
	Budget                                             *RetryBudgetOptions
}

func toWireRetry(opts RetryOptions) *wire.RetryPolicy {
	var should func(wire.RetryDecisionInput) (bool, error)
	if opts.ShouldRetry != nil {
		fn := opts.ShouldRetry
		should = func(in wire.RetryDecisionInput) (ok bool, err error) {
			defer func() {
				if p := recover(); p != nil {
					ok, err = false, fmt.Errorf("defgo: retry callback panic: %v", p)
				}
			}()
			return fn(in)
		}
	}
	return wire.NormalizeRetryPolicy(wire.RetryPolicy{
		MaxRetries: opts.MaxRetries, NoRetries: opts.NoRetries, IgnoreRetryAfter: opts.IgnoreRetryAfter,
		BaseDelay: opts.BaseDelay, MaxDelay: opts.MaxDelay, MaxRetryAfter: opts.MaxRetryAfter,
		AttemptTimeout: opts.AttemptTimeout, Factor: opts.Factor, Jitter: opts.Jitter,
		Methods: opts.Methods, StatusCodes: opts.StatusCodes, ShouldRetry: should, Budget: opts.Budget,
	})
}

type Client struct {
	httpTransport, attemptRT                 http.RoundTripper
	headers                                  http.Header
	jsonOpts                                 jsonv2.Options
	retry                                    *wire.RetryPolicy
	budget                                   *wire.RetryBudget
	maxRespBytes, maxDrainBytes              int64
	middleware, attemptMiddleware            []Middleware
	members                                  []balancer.EndpointMember
	balancer                                 balancer.Balancer
	customBalancer, fastSingle, stdTransport bool
	hasMiddleware, hasHeaders                bool
	hasAttemptTimeout                        bool
	endpoints                                []string
	parsedBases                              map[string]*url.URL
	parseErr                                 error
	singleBase                               *url.URL
	singleEndpoint                           string
	rt                                       *wire.ClientRuntime
}

type callOptions struct {
	transport                http.RoundTripper
	retry                    *wire.RetryPolicy
	budget                   *wire.RetryBudget
	headers                  http.Header
	uploadProg, downloadProg func(int64, int64)
	meta                     *ResponseMeta
}

func NewClient(opts ...ClientOption) *Client { return (&Client{}).With(opts...) }

func (c *Client) With(opts ...ClientOption) *Client {
	if c == nil {
		return NewClient(opts...)
	}
	n := *c
	n.rt = nil
	n.members, n.headers = slices.Clone(c.members), c.headers.Clone()
	if n.headers == nil {
		n.headers = make(http.Header)
	}
	n.retry = wire.CloneRetryPolicy(c.retry)
	n.middleware, n.attemptMiddleware = slices.Clone(c.middleware), slices.Clone(c.attemptMiddleware)
	if n.balancer == nil {
		n.balancer = balancer.NewPickFirst(nil)
	}
	if n.httpTransport == nil {
		n.httpTransport = http.DefaultTransport
	}
	n.maxRespBytes = cmp.Or(n.maxRespBytes, int64(64<<20))
	if n.maxDrainBytes == 0 && c.budget == nil {
		n.maxDrainBytes = 4096
	}
	prevRetry := n.retry
	for _, opt := range opts {
		if opt != nil {
			opt(&n)
		}
	}
	n.parseEndpoints()
	if n.retry != prevRetry || n.budget == nil {
		var cfg *wire.RetryBudgetConfig
		if n.retry != nil {
			cfg = n.retry.Budget
		}
		n.budget = wire.NewRetryBudget(cfg)
	}
	n.attemptRT = wire.ApplyMiddlewares(n.httpTransport, n.attemptMiddleware)
	_, n.stdTransport = n.httpTransport.(*http.Transport)
	n.hasMiddleware, n.hasHeaders, n.hasAttemptTimeout = len(n.middleware) > 0, len(n.headers) > 0, n.retry != nil && n.retry.AttemptTimeout > 0
	n.fastSingle = !n.customBalancer && len(n.members) == 1 && n.parseErr == nil
	n.singleEndpoint, n.singleBase = "", nil
	if n.fastSingle {
		n.singleEndpoint, n.singleBase = n.members[0].URL, n.parsedBases[n.members[0].URL]
	}
	n.rt = n.buildRuntime()
	return &n
}

func (c *Client) parseEndpoints() {
	members := c.members
	c.members, c.endpoints, c.parsedBases, c.parseErr = nil, nil, make(map[string]*url.URL, len(members)), nil
	for _, m := range members {
		if _, seen := c.parsedBases[m.URL]; seen {
			continue
		}
		c.members, c.endpoints = append(c.members, m), append(c.endpoints, m.URL)
		u, err := wire.ParseBaseEndpoint(m.URL)
		if err != nil && c.parseErr == nil {
			c.parseErr = err
		}
		c.parsedBases[m.URL] = u
	}
}

func (c *Client) Endpoints() []string {
	if c == nil {
		return nil
	}
	return slices.Clone(c.endpoints)
}

func (c *Client) Transport() http.RoundTripper {
	if c != nil && c.httpTransport != nil {
		return c.httpTransport
	}
	return http.DefaultTransport
}

func (c *Client) Do[In, Out any](ctx context.Context, op *Request[In, Out], in In, opts ...CallOption) (Out, error) {
	return op.Do(ctx, c, in, opts...)
}

func WithEndpoints(urls ...string) ClientOption {
	urls = slices.Clone(urls)
	return func(c *Client) {
		for _, u := range urls {
			c.members = append(c.members, balancer.EndpointMember{URL: u, Weight: 1})
		}
	}
}

func WithEndpointMembers(members ...balancer.EndpointMember) ClientOption {
	members = slices.Clone(members)
	return func(c *Client) { c.members = append(c.members, members...) }
}

func WithBalancer(b balancer.Balancer) ClientOption {
	return func(c *Client) {
		if b != nil {
			c.balancer, c.customBalancer = b, true
		}
	}
}

func WithRetry(opts RetryOptions) ClientOption {
	r := toWireRetry(opts)
	return func(c *Client) { c.retry = wire.CloneRetryPolicy(r) }
}

func WithHeaders(h http.Header) ClientOption { return func(c *Client) { c.headers = h.Clone() } }
func WithTransport(rt http.RoundTripper) ClientOption {
	return func(c *Client) { c.httpTransport = rt }
}
func WithMaxDrainBytes(limit int64) ClientOption {
	return func(c *Client) { c.maxDrainBytes = max(0, limit) }
}
func WithMiddleware(mw ...Middleware) ClientOption {
	return func(c *Client) { appendNonNil(&c.middleware, mw) }
}
func WithAttemptMiddleware(mw ...Middleware) ClientOption {
	return func(c *Client) { appendNonNil(&c.attemptMiddleware, mw) }
}
func WithUploadProgress(fn func(int64, int64)) CallOption {
	return func(o *callOptions) { o.uploadProg = fn }
}
func WithDownloadProgress(fn func(int64, int64)) CallOption {
	return func(o *callOptions) { o.downloadProg = fn }
}
func WithResponseMeta(dst *ResponseMeta) CallOption { return func(o *callOptions) { o.meta = dst } }

func appendNonNil[T ~func(http.RoundTripper) http.RoundTripper](dst *[]T, items []T) {
	for _, it := range items {
		if it != nil {
			*dst = append(*dst, it)
		}
	}
}

func WithJSONOptions(opts ...jsonv2.Options) ClientOption {
	return func(c *Client) {
		if len(opts) > 0 {
			c.jsonOpts = jsonv2.JoinOptions(append([]jsonv2.Options{c.jsonOpts}, opts...)...)
		}
	}
}

func WithMaxResponseBytes(limit int64) ClientOption {
	return func(c *Client) {
		if limit > 0 {
			c.maxRespBytes = limit
		}
	}
}

func WithCallTransport(rt http.RoundTripper) CallOption {
	return func(o *callOptions) {
		if rt != nil {
			o.transport = rt
		}
	}
}

func WithCallRetry(opts RetryOptions) CallOption {
	r := toWireRetry(opts)
	var b *wire.RetryBudget
	if opts.Budget != nil {
		b = wire.NewRetryBudget(r.Budget)
	}
	return func(o *callOptions) { o.retry, o.budget = wire.CloneRetryPolicy(r), b }
}

func WithCallHeaders(h http.Header) CallOption {
	h = h.Clone()
	return func(o *callOptions) {
		if o.headers == nil {
			o.headers = make(http.Header, len(h))
		}
		wire.MergeHeaders(o.headers, h)
	}
}

func (c *Client) effectiveBalancer() balancer.Balancer {
	return cmp.Or(c.balancer, balancer.Balancer(balancer.NewPickFirst(nil)))
}

func (c *Client) effectiveMaxResponseBytes() int64 { return cmp.Or(c.maxRespBytes, int64(64<<20)) }

func (c *Client) effectiveMaxDrainBytes() int64 {
	if c.budget == nil && c.maxDrainBytes == 0 {
		return 4096
	}
	return c.maxDrainBytes
}

func (c *Client) baseFor(ep string) (*url.URL, error) {
	if u := c.parsedBases[ep]; u != nil {
		return u, nil
	}
	return wire.ParseBaseEndpoint(ep)
}

func (c *Client) pickEndpoint(meta map[string]any, method, path string, attempt int) (balancer.PickResult, *url.URL, error) {
	if c.parseErr != nil {
		return balancer.PickResult{}, nil, c.parseErr
	}
	p, err := c.effectiveBalancer().Pick(balancer.PickInfo{Members: slices.Clone(c.members), Meta: maps.Clone(meta), Method: method, Path: path, Attempt: attempt})
	if err != nil {
		return p, nil, fmt.Errorf("defgo: endpoint selection failed: %w", err)
	}
	u, err := c.baseFor(p.Endpoint)
	if err != nil {
		d := balancer.DoneInfo{Err: err}
		if p.Start != nil {
			p.Start()
		}
		if p.End != nil {
			p.End(d)
		}
		if p.Done != nil {
			p.Done(d)
		}
		return balancer.PickResult{}, nil, err
	}
	return p, u, nil
}

func (c *Client) resolveEndpointURL(endpoint, path string, query url.Values, websocket bool) (*url.URL, error) {
	u, err := c.baseFor(endpoint)
	if err != nil {
		return nil, err
	}
	if websocket {
		return wire.ResolveWSURL(u, path, query)
	}
	return wire.ResolveRequestURL(u, path, query)
}

func toRTFuncs(list []Middleware) []func(http.RoundTripper) http.RoundTripper {
	if len(list) == 0 {
		return nil
	}
	out := make([]func(http.RoundTripper) http.RoundTripper, len(list))
	for i, mw := range list {
		out[i] = mw
	}
	return out
}

func (c *Client) runtime() *wire.ClientRuntime {
	if c.rt != nil {
		return c.rt
	}
	return c.buildRuntime()
}

func (c *Client) buildRuntime() *wire.ClientRuntime {
	return &wire.ClientRuntime{
		Transport: c.Transport(), BaseHeaders: c.headers, JSONOptions: c.jsonOpts,
		Retry: c.retry, RetryBudget: c.budget, MaxResponseBytes: c.effectiveMaxResponseBytes(), MaxDrainBytes: c.effectiveMaxDrainBytes(),
		Middleware: toRTFuncs(c.middleware), AttemptMiddleware: toRTFuncs(c.attemptMiddleware),
		Endpoints: c.endpoints, PickEndpoint: c.pickEndpoint, ResolveEndpointURL: c.resolveEndpointURL,
	}
}
