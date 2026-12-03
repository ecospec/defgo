package defgo

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

func init() {
	wire.ExtractClient = func(v any) *wire.ClientRuntime {
		c, _ := v.(*Client)
		if c == nil {
			return nil
		}
		return c.runtime()
	}
}

// RetryContext describes a completed attempt when evaluating a custom ShouldRetry hook.
type RetryContext struct {
	Kind          string
	Attempt       int
	Cause         error
	Retryable     bool
	Method        string
	Endpoint      string
	Status        int
	Headers       http.Header
	RetryAfter    time.Duration
	HasRetryAfter bool
}

// RetryBudgetOptions configures a sliding-window token bucket that limits
// retry amplification across operations sharing a retry budget.
type RetryBudgetOptions struct {
	Disabled            bool
	PercentCanRetry     float64
	MinRetriesPerSecond int64
	TTL                 time.Duration
}

// RetryOptions configures bounded automatic retries and optional per-client retry budgets.
type RetryOptions struct {
	MaxRetries       int
	NoRetries        bool
	BaseDelay        time.Duration
	MaxDelay         time.Duration
	Factor           float64
	Jitter           float64
	MaxRetryAfter    time.Duration
	AttemptTimeout   time.Duration
	Methods          []string
	StatusCodes      []int
	IgnoreRetryAfter bool
	ShouldRetry      func(RetryContext) (bool, error)
	Budget           *RetryBudgetOptions
}

func cloneRetry(r *RetryOptions) *RetryOptions {
	if r == nil {
		return nil
	}
	c := *r
	c.Methods = slices.Clone(r.Methods)
	c.StatusCodes = slices.Clone(r.StatusCodes)
	if r.Budget != nil {
		c.Budget = new(*r.Budget)
	}
	return &c
}

func normalizeRetry(r RetryOptions) *RetryOptions {
	r = *cloneRetry(&r)
	if r.NoRetries || r.MaxRetries < 0 {
		r.MaxRetries = 0
	} else if r.MaxRetries == 0 {
		r.MaxRetries = 3
	}
	if r.BaseDelay <= 0 {
		r.BaseDelay = time.Second
	}
	if r.MaxDelay <= 0 {
		r.MaxDelay = 30 * time.Second
	}
	if r.Factor <= 0 {
		r.Factor = 2
	}
	if r.Jitter == 0 {
		r.Jitter = .2
	} else if r.Jitter < 0 {
		r.Jitter = 0
	}
	if r.MaxRetryAfter <= 0 {
		r.MaxRetryAfter = time.Minute
	}
	if r.Methods == nil {
		r.Methods = []string{http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete}
	}
	for i := range r.Methods {
		r.Methods[i] = strings.ToUpper(r.Methods[i])
	}
	if r.StatusCodes == nil {
		r.StatusCodes = []int{429, 502, 503, 504}
	}
	if r.Budget == nil {
		r.Budget = &RetryBudgetOptions{PercentCanRetry: .2, MinRetriesPerSecond: 10, TTL: 10 * time.Second}
	}
	return &r
}

func toWireBudget(opts *RetryBudgetOptions) *wire.RetryBudgetConfig {
	if opts == nil {
		return nil
	}
	return &wire.RetryBudgetConfig{
		Disabled:            opts.Disabled,
		PercentCanRetry:     opts.PercentCanRetry,
		MinRetriesPerSecond: opts.MinRetriesPerSecond,
		TTL:                 opts.TTL,
	}
}

func toWireRetry(r *RetryOptions) *wire.RetryPolicy {
	if r == nil {
		return nil
	}
	p := &wire.RetryPolicy{
		MaxRetries:       r.MaxRetries,
		NoRetries:        r.NoRetries,
		BaseDelay:        r.BaseDelay,
		MaxDelay:         r.MaxDelay,
		Factor:           r.Factor,
		Jitter:           r.Jitter,
		MaxRetryAfter:    r.MaxRetryAfter,
		AttemptTimeout:   r.AttemptTimeout,
		Methods:          slices.Clone(r.Methods),
		StatusCodes:      slices.Clone(r.StatusCodes),
		IgnoreRetryAfter: r.IgnoreRetryAfter,
		Budget:           toWireBudget(r.Budget),
	}
	if r.ShouldRetry != nil {
		fn := r.ShouldRetry
		p.ShouldRetry = func(in wire.RetryDecisionInput) (bool, error) {
			return callShouldRetry(fn, RetryContext{
				Kind:          in.Kind,
				Attempt:       in.Attempt,
				Cause:         in.Cause,
				Retryable:     in.Retryable,
				Method:        in.Method,
				Endpoint:      in.Endpoint,
				Status:        in.Status,
				Headers:       in.Headers,
				RetryAfter:    in.RetryAfter,
				HasRetryAfter: in.HasRetryAfter,
			})
		}
	}
	return p
}

// Client dispatches typed HTTP, SSE, and WebSocket operations with shared
// balancing, retries, middlewares, and decoding defaults.
type Client struct {
	members           []balancer.EndpointMember
	parsedBases       map[string]*url.URL
	parseErr          error
	balancer          balancer.Balancer
	httpTransport     http.RoundTripper
	headers           http.Header
	retry             *RetryOptions
	budget            *wire.RetryBudget
	jsonOpts          jsonv2.Options
	maxRespBytes      int64
	maxDrainBytes     int64
	middleware        []Middleware
	attemptMiddleware []Middleware
}

// ClientOption configures a Client created by NewClient or derived by Client.With.
type ClientOption func(*Client)

// NewClient constructs a Client configured with opts.
func NewClient(opts ...ClientOption) *Client {
	return (&Client{}).With(opts...)
}

// With derives an independent Client configuration while sharing transports and retry budgets.
func (c *Client) With(opts ...ClientOption) *Client {
	if c == nil {
		return NewClient(opts...)
	}
	clone := *c
	clone.members = slices.Clone(c.members)
	clone.headers = c.headers.Clone()
	if clone.headers == nil {
		clone.headers = make(http.Header)
	}
	clone.retry = cloneRetry(c.retry)
	clone.middleware = slices.Clone(c.middleware)
	clone.attemptMiddleware = slices.Clone(c.attemptMiddleware)
	if clone.balancer == nil {
		clone.balancer = balancer.NewPickFirst(nil)
	}
	if clone.httpTransport == nil {
		clone.httpTransport = http.DefaultTransport
	}
	if clone.maxRespBytes == 0 {
		clone.maxRespBytes = 64 << 20
	}
	if clone.maxDrainBytes == 0 && c.budget == nil {
		clone.maxDrainBytes = 4096
	}
	prevRetry := clone.retry
	for _, opt := range opts {
		if opt != nil {
			opt(&clone)
		}
	}
	clone.parseEndpoints()
	if clone.retry != prevRetry || clone.budget == nil {
		var config *RetryBudgetOptions
		if clone.retry != nil {
			config = clone.retry.Budget
		}
		clone.budget = wire.NewRetryBudget(toWireBudget(config))
	}
	return &clone
}

func (c *Client) parseEndpoints() {
	members := c.members
	c.members = nil
	c.parsedBases = make(map[string]*url.URL)
	c.parseErr = nil
	for _, m := range members {
		if _, seen := c.parsedBases[m.URL]; seen {
			continue
		}
		c.members = append(c.members, m)
		u, err := wire.ParseBaseEndpoint(m.URL)
		if err != nil && c.parseErr == nil {
			c.parseErr = err
		}
		c.parsedBases[m.URL] = u
	}
}

// Endpoints returns a copy of the configured endpoint base URLs in order.
func (c *Client) Endpoints() []string {
	if c == nil || len(c.members) == 0 {
		return nil
	}
	out := make([]string, len(c.members))
	for i, m := range c.members {
		out[i] = m.URL
	}
	return out
}

// Transport returns the configured HTTP RoundTripper (or http.DefaultTransport).
func (c *Client) Transport() http.RoundTripper {
	if c == nil || c.httpTransport == nil {
		return http.DefaultTransport
	}
	return c.httpTransport
}

// Do executes op with input in against c.
func (c *Client) Do[In, Out any](ctx context.Context, op *Request[In, Out], in In, opts ...CallOption) (Out, error) {
	return op.Do(ctx, c, in, opts...)
}

// WithEndpoints appends unit-weighted endpoint base URLs.
func WithEndpoints(urls ...string) ClientOption {
	urls = slices.Clone(urls)
	return func(c *Client) {
		for _, u := range urls {
			c.members = append(c.members, balancer.EndpointMember{URL: u, Weight: 1})
		}
	}
}

// WithEndpointMembers appends weighted endpoint members.
func WithEndpointMembers(members ...balancer.EndpointMember) ClientOption {
	members = slices.Clone(members)
	return func(c *Client) { c.members = append(c.members, members...) }
}

// WithBalancer overrides the endpoint load balancer.
func WithBalancer(b balancer.Balancer) ClientOption {
	return func(c *Client) {
		if b != nil {
			c.balancer = b
		}
	}
}

// WithRetry configures retry and per-attempt timeout defaults.
func WithRetry(opts RetryOptions) ClientOption {
	r := normalizeRetry(opts)
	return func(c *Client) { c.retry = cloneRetry(r) }
}

// WithHeaders merges default headers sent on every request.
func WithHeaders(h http.Header) ClientOption {
	h = h.Clone()
	return func(c *Client) { mergeHeaders(c.headers, h) }
}

// WithTransport overrides the underlying http.RoundTripper.
func WithTransport(rt http.RoundTripper) ClientOption {
	return func(c *Client) {
		if rt != nil {
			c.httpTransport = rt
		}
	}
}

// WithMiddleware appends logical middlewares wrapping the entire retry/failover pipeline.
func WithMiddleware(mw ...Middleware) ClientOption {
	mw = slices.Clone(mw)
	return func(c *Client) {
		for _, item := range mw {
			if item != nil {
				c.middleware = append(c.middleware, item)
			}
		}
	}
}

// WithAttemptMiddleware appends middlewares executed inside each individual transport attempt.
func WithAttemptMiddleware(mw ...Middleware) ClientOption {
	mw = slices.Clone(mw)
	return func(c *Client) {
		for _, item := range mw {
			if item != nil {
				c.attemptMiddleware = append(c.attemptMiddleware, item)
			}
		}
	}
}

// WithJSONOptions configures encoding/json/v2 options used for request marshaling and response decoding.
func WithJSONOptions(opts ...jsonv2.Options) ClientOption {
	o := jsonv2.JoinOptions(opts...)
	return func(c *Client) { c.jsonOpts = o }
}

// WithMaxResponseBytes sets the maximum buffered response body size in bytes (default 64 MiB).
func WithMaxResponseBytes(limit int64) ClientOption {
	return func(c *Client) {
		if limit > 0 {
			c.maxRespBytes = limit
		}
	}
}

// WithMaxDrainBytes sets the maximum bytes drained when discarding unused response bodies (default 4096).
func WithMaxDrainBytes(limit int64) ClientOption {
	return func(c *Client) { c.maxDrainBytes = max(0, limit) }
}

type callOptions struct {
	transport        http.RoundTripper
	retry            *RetryOptions
	budget           *wire.RetryBudget
	headers          http.Header
	upload, download func(int64, int64)
	meta             *ResponseMeta
}

// CallOption overrides execution settings for a single operation invocation.
type CallOption func(*callOptions)

// WithCallTransport overrides the HTTP RoundTripper for a single call.
func WithCallTransport(rt http.RoundTripper) CallOption {
	return func(o *callOptions) {
		if rt != nil {
			o.transport = rt
		}
	}
}

// WithCallRetry overrides retry configuration for a single call.
func WithCallRetry(opts RetryOptions) CallOption {
	r := normalizeRetry(opts)
	var budget *wire.RetryBudget
	if opts.Budget != nil {
		budget = wire.NewRetryBudget(toWireBudget(r.Budget))
	}
	return func(o *callOptions) {
		o.retry = cloneRetry(r)
		o.budget = budget
	}
}

// WithCallHeaders merges request headers for a single call.
func WithCallHeaders(h http.Header) CallOption {
	h = h.Clone()
	return func(o *callOptions) { mergeHeaders(o.headers, h) }
}

// WithUploadProgress installs a byte progress callback on uploaded request bodies.
func WithUploadProgress(fn func(int64, int64)) CallOption {
	return func(o *callOptions) { o.upload = fn }
}

// WithDownloadProgress installs a byte progress callback on downloaded response bodies.
func WithDownloadProgress(fn func(int64, int64)) CallOption {
	return func(o *callOptions) { o.download = fn }
}

// WithResponseMeta populates dst with execution metadata from the final attempt.
func WithResponseMeta(dst *ResponseMeta) CallOption {
	return func(o *callOptions) { o.meta = dst }
}

func mergeHeaders(dst, src http.Header) {
	for k, v := range src {
		dst[http.CanonicalHeaderKey(k)] = slices.Clone(v)
	}
}

func (c *Client) effectiveBalancer() balancer.Balancer {
	if c.balancer == nil {
		return balancer.NewPickFirst(nil)
	}
	return c.balancer
}

func (c *Client) effectiveMaxResponseBytes() int64 {
	if c.maxRespBytes <= 0 {
		return 64 << 20
	}
	return c.maxRespBytes
}

func (c *Client) effectiveMaxDrainBytes() int64 {
	if c.budget == nil && c.maxDrainBytes == 0 {
		return 4096
	}
	return c.maxDrainBytes
}

func (c *Client) pickEndpoint(meta map[string]any, method, path string, attempt int) (balancer.PickResult, *url.URL, error) {
	if c.parseErr != nil {
		return balancer.PickResult{}, nil, c.parseErr
	}
	p, err := c.effectiveBalancer().Pick(balancer.PickInfo{
		Members: slices.Clone(c.members),
		Meta:    maps.Clone(meta),
		Method:  method,
		Path:    path,
		Attempt: attempt,
	})
	if err != nil {
		return p, nil, fmt.Errorf("defgo: endpoint selection failed: %w", err)
	}
	u := c.parsedBases[p.Endpoint]
	if u == nil {
		u, err = wire.ParseBaseEndpoint(p.Endpoint)
	}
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
	return p, u.Clone(), nil
}

func (c *Client) resolveEndpointURL(endpoint, path string, query url.Values, websocket bool) (*url.URL, error) {
	u := c.parsedBases[endpoint]
	if u == nil {
		var err error
		u, err = wire.ParseBaseEndpoint(endpoint)
		if err != nil {
			return nil, err
		}
	}
	if websocket {
		return wire.ResolveWSURL(u, path, query)
	}
	return wire.ResolveRequestURL(u, path, query)
}

func (c *Client) runtime() *wire.ClientRuntime {
	mw := make([]func(http.RoundTripper) http.RoundTripper, len(c.middleware))
	for i, item := range c.middleware {
		mw[i] = item
	}
	amw := make([]func(http.RoundTripper) http.RoundTripper, len(c.attemptMiddleware))
	for i, item := range c.attemptMiddleware {
		amw[i] = item
	}
	return &wire.ClientRuntime{
		Transport:          c.Transport(),
		BaseHeaders:        c.headers.Clone(),
		JSONOptions:        c.jsonOpts,
		Retry:              toWireRetry(c.retry),
		RetryBudget:        c.budget,
		MaxResponseBytes:   c.effectiveMaxResponseBytes(),
		MaxDrainBytes:      c.effectiveMaxDrainBytes(),
		Middleware:         mw,
		AttemptMiddleware:  amw,
		Endpoints:          c.Endpoints(),
		PickEndpoint:       c.pickEndpoint,
		ResolveEndpointURL: c.resolveEndpointURL,
	}
}
