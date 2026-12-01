package defgo

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/internal/resilience"
)

type RetryContext struct {
	Kind             OperationKind
	Attempt          int
	Cause            error
	Retryable        bool
	Method, Endpoint string
	Status           int
	Headers          http.Header
	RetryAfter       time.Duration
	HasRetryAfter    bool
}
type RetryOptions struct {
	MaxRetries                    int
	NoRetries                     bool
	BaseDelay, MaxDelay           time.Duration
	Factor, Jitter                float64
	MaxRetryAfter, AttemptTimeout time.Duration
	Methods                       []string
	StatusCodes                   []int
	IgnoreRetryAfter              bool
	ShouldRetry                   func(RetryContext) (bool, error)
	Budget                        *balancer.RetryBudgetConfig
}

func cloneRetry(r *RetryOptions) *RetryOptions {
	if r == nil {
		return nil
	}
	c := *r
	c.Methods, c.StatusCodes = slices.Clone(r.Methods), slices.Clone(r.StatusCodes)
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
		r.Methods = []string{"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"}
	}
	for i := range r.Methods {
		r.Methods[i] = strings.ToUpper(r.Methods[i])
	}
	if r.StatusCodes == nil {
		r.StatusCodes = []int{429, 502, 503, 504}
	}
	if r.Budget == nil {
		r.Budget = &balancer.RetryBudgetConfig{PercentCanRetry: .2, MinRetriesPerSecond: 10, TTL: 10 * time.Second}
	}
	return &r
}

type Client struct {
	adapters                    map[reflect.Type]any
	members                     []balancer.EndpointMember
	parsedBases                 map[string]*url.URL
	parseErr                    error
	balancer                    balancer.Balancer
	httpTransport               http.RoundTripper
	headers                     http.Header
	retry                       *RetryOptions
	budget                      *balancer.RetryBudget
	jsonOpts                    jsonv2.Options
	maxRespBytes, maxDrainBytes int64
	operationInterceptors       []OperationInterceptor
	httpInterceptors            []HTTPInterceptor
	sseInterceptors             []SSEInterceptor
	wsInterceptors              []WSInterceptor
}
type ClientOption func(*Client)

func NewClient(opts ...ClientOption) *Client {
	return (&Client{}).With(opts...)
}

// With derives an independent configuration while sharing transports and retry budget.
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
	clone.operationInterceptors = slices.Clone(c.operationInterceptors)
	clone.httpInterceptors = slices.Clone(c.httpInterceptors)
	clone.sseInterceptors = slices.Clone(c.sseInterceptors)
	clone.wsInterceptors = slices.Clone(c.wsInterceptors)
	clone.adapters = maps.Clone(c.adapters)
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
		var config *balancer.RetryBudgetConfig
		if clone.retry != nil {
			config = clone.retry.Budget
		}
		clone.budget = balancer.NewRetryBudget(config)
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
		u, err := ParseBaseEndpoint(m.URL)
		if err != nil && c.parseErr == nil {
			c.parseErr = err
		}
		c.parsedBases[m.URL] = u
	}
}

func WithAdapter[T any](adapter T) ClientOption {
	if any(adapter) == nil {
		return func(*Client) {}
	}
	return func(c *Client) {
		if c.adapters == nil {
			c.adapters = make(map[reflect.Type]any)
		}
		c.adapters[reflect.TypeFor[T]()] = adapter
	}
}

func AdapterOf[T any](c *Client) (T, bool) {
	var zero T
	if c == nil || c.adapters == nil {
		return zero, false
	}
	v, ok := c.adapters[reflect.TypeFor[T]()].(T)
	return v, ok
}

func WithEndpoint(urls ...string) ClientOption { return WithEndpoints(urls...) }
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
			c.balancer = b
		}
	}
}
func WithRetry(opts RetryOptions) ClientOption {
	r := normalizeRetry(opts)
	return func(c *Client) { c.retry = cloneRetry(r) }
}
func WithHeaders(h http.Header) ClientOption {
	h = h.Clone()
	return func(c *Client) { mergeHeaders(c.headers, h) }
}
func WithInterceptors(items ...Interceptor) ClientOption {
	items = slices.Clone(items)
	return func(c *Client) {
		for _, item := range items {
			switch v := item.(type) {
			case OperationInterceptor:
				if v != nil {
					c.operationInterceptors = append(c.operationInterceptors, v)
				}
			case HTTPInterceptor:
				if v != nil {
					c.httpInterceptors = append(c.httpInterceptors, v)
				}
			case SSEInterceptor:
				if v != nil {
					c.sseInterceptors = append(c.sseInterceptors, v)
				}
			case WSInterceptor:
				if v != nil {
					c.wsInterceptors = append(c.wsInterceptors, v)
				}
			}
		}
	}
}
func WithTransport(rt http.RoundTripper) ClientOption {
	return func(c *Client) {
		if rt != nil {
			c.httpTransport = rt
		}
	}
}
func WithTransportFunc(fn RoundTripperFunc) ClientOption {
	if fn == nil {
		return func(*Client) {}
	}
	return WithTransport(fn)
}
func WithJSONOptions(opts ...jsonv2.Options) ClientOption {
	o := jsonv2.JoinOptions(opts...)
	return func(c *Client) { c.jsonOpts = o }
}
func WithMaxResponseBytes(limit int64) ClientOption {
	return func(c *Client) {
		if limit > 0 {
			c.maxRespBytes = limit
		}
	}
}
func WithMaxDrainBytes(limit int64) ClientOption {
	return func(c *Client) { c.maxDrainBytes = max(0, limit) }
}

type callOptions struct {
	transport        http.RoundTripper
	streams          *[]*streamBody
	budget           *balancer.RetryBudget
	sent             *bool
	replayable       *bool
	retry            *RetryOptions
	headers          http.Header
	upload, download func(int64, int64)
	meta             *ResponseMeta
}
type CallOption func(*callOptions)

func WithCallTransport(rt http.RoundTripper) CallOption {
	return func(o *callOptions) {
		if rt != nil {
			o.transport = rt
		}
	}
}

func WithCallRetry(opts RetryOptions) CallOption {
	r := normalizeRetry(opts)
	var budget *balancer.RetryBudget
	if opts.Budget != nil {
		budget = balancer.NewRetryBudget(r.Budget)
	}
	return func(o *callOptions) { o.retry = cloneRetry(r); o.budget = budget }
}
func WithCallHeaders(h http.Header) CallOption {
	h = h.Clone()
	return func(o *callOptions) { mergeHeaders(o.headers, h) }
}
func WithUploadProgress(fn func(int64, int64)) CallOption {
	return func(o *callOptions) { o.upload = fn }
}
func WithDownloadProgress(fn func(int64, int64)) CallOption {
	return func(o *callOptions) { o.download = fn }
}
func WithResponseMeta(dst *ResponseMeta) CallOption { return func(o *callOptions) { o.meta = dst } }
func mergeHeaders(dst, src http.Header) {
	for k, v := range src {
		dst[http.CanonicalHeaderKey(k)] = slices.Clone(v)
	}
}
func (c *Client) Do[In, Out, Err any](ctx context.Context, op *Request[In, Out, Err], in In, opts ...CallOption) (Out, error) {
	return op.Do(ctx, c, in, opts...)
}
func (c *Client) DoMeta[In, Out, Err any](ctx context.Context, op *Request[In, Out, Err], in In, opts ...CallOption) (Out, ResponseMeta, error) {
	return op.DoMeta(ctx, c, in, opts...)
}
func (c *Client) Do0[Out, Err any](ctx context.Context, op *Request0[Out, Err], opts ...CallOption) (Out, error) {
	return op.Do(ctx, c, opts...)
}
func (c *Client) DoMeta0[Out, Err any](ctx context.Context, op *Request0[Out, Err], opts ...CallOption) (Out, ResponseMeta, error) {
	return op.DoMeta(ctx, c, opts...)
}
func (c *Client) Members() []balancer.EndpointMember { return slices.Clone(c.members) }
func (c *Client) PickEndpoint(meta map[string]any, method, path string, attempt int) (balancer.PickResult, *url.URL, error) {
	if c.parseErr != nil {
		return balancer.PickResult{}, nil, buildFault("invalid configured endpoint", c.parseErr)
	}
	p, err := c.balancer.Pick(balancer.PickInfo{Members: c.Members(), Meta: maps.Clone(meta), Method: method, Path: path, Attempt: attempt})
	if err != nil {
		return p, nil, NewFault(FaultNetUnreachable, "endpoint selection failed", err)
	}
	u := c.parsedBases[p.Endpoint]
	if u == nil {
		u, err = ParseBaseEndpoint(p.Endpoint)
	}
	if err != nil { // A successful pick must be released even if its endpoint is invalid.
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
func (c *Client) ResolveEndpointURL(endpoint, path string, query url.Values, websocket bool) (*url.URL, error) {
	u := c.parsedBases[endpoint]
	if u == nil {
		var err error
		u, err = ParseBaseEndpoint(endpoint)
		if err != nil {
			return nil, err
		}
	}
	if websocket {
		return ResolveWSURL(u, path, query)
	}
	return ResolveRequestURL(u, path, query)
}
func (c *Client) HTTPTransport() http.RoundTripper   { return c.httpTransport }
func (c *Client) BaseHeaders() http.Header           { return c.headers.Clone() }
func (c *Client) RetryConfig() *RetryOptions         { return cloneRetry(c.retry) }
func (c *Client) RetryBudget() *balancer.RetryBudget { return c.budget }
func (c *Client) JSONOptions() jsonv2.Options        { return c.jsonOpts }
func (c *Client) MaxResponseBytes() int64            { return c.maxRespBytes }
func (c *Client) MaxDrainBytes() int64               { return c.maxDrainBytes }
func (c *Client) OperationInterceptors() []OperationInterceptor {
	return slices.Clone(c.operationInterceptors)
}
func (c *Client) HTTPInterceptors() []HTTPInterceptor { return slices.Clone(c.httpInterceptors) }
func (c *Client) SSEInterceptors() []SSEInterceptor   { return slices.Clone(c.sseInterceptors) }
func (c *Client) WSInterceptors() []WSInterceptor     { return slices.Clone(c.wsInterceptors) }
func (c *Client) RunOperationChain(ctx context.Context, info OperationInfo, fn func(context.Context) error) (err error) {
	defer recoverFault(&err, FaultExtInterceptorFailed)
	for _, item := range slices.Backward(c.operationInterceptors) {
		next := fn
		fn = func(ctx context.Context) error { return item(ctx, info, next) }
	}
	err = fn(ctx)
	if err != nil && CodeOf(err) == "" && len(c.operationInterceptors) > 0 {
		err = NewFault(FaultExtInterceptorFailed, "operation interceptor failed", err)
	}
	return err
}
func recoverFault(err *error, code FaultCode) {
	if p := recover(); p != nil {
		*err = NewFault(code, fmt.Sprint(p), nil)
	}
}

var ErrBufferExceeded = resilience.ErrBufferExceeded

func BackoffDelay(attempt int, base, max time.Duration, factor, jitter float64, rngFloat func() float64) time.Duration {
	return resilience.BackoffDelay(attempt, base, max, factor, jitter, rngFloat)
}
func ParseRetryAfter(val string, now time.Time, maxRetryAfter time.Duration, jitter float64, rngFloat func() float64) (time.Duration, bool, bool) {
	return resilience.ParseRetryAfter(val, now, maxRetryAfter, jitter, rngFloat)
}
func DrainAndClose(r io.ReadCloser, maxBytes int64) error {
	return resilience.DrainAndClose(r, maxBytes)
}
func NewByteCountReader(r io.ReadCloser, maxBytes int64) *resilience.ByteCountReader {
	return &resilience.ByteCountReader{R: r, MaxBytes: maxBytes}
}
func ClassifyJSONError(err error) FaultCode { return FaultCode(resilience.ClassifyJSONError(err)) }
func NewCorrelationID() string              { return uuid.New().String() }
