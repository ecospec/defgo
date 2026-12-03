// Package ws provides typed, reconnecting WebSocket sessions for defgo clients.
package ws

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

// MessageType distinguishes WebSocket text and binary frames.
type MessageType int

const (
	MessageText MessageType = iota + 1
	MessageBinary
)

// StatusCode is a WebSocket close status, including locally reported statuses.
type StatusCode int

const (
	StatusNormalClosure           StatusCode = 1000
	StatusGoingAway               StatusCode = 1001
	StatusProtocolError           StatusCode = 1002
	StatusUnsupportedData         StatusCode = 1003
	StatusNoStatusRcvd            StatusCode = 1005
	StatusAbnormalClosure         StatusCode = 1006
	StatusInvalidFramePayloadData StatusCode = 1007
	StatusPolicyViolation         StatusCode = 1008
	StatusMessageTooBig           StatusCode = 1009
	StatusMandatoryExtension      StatusCode = 1010
	StatusInternalError           StatusCode = 1011
	StatusServiceRestart          StatusCode = 1012
	StatusTryAgainLater           StatusCode = 1013
	StatusBadGateway              StatusCode = 1014
	StatusTLSHandshake            StatusCode = 1015
)

// CloseError reports the status and reason received from a peer or a protocol failure.
type CloseError struct {
	Code   StatusCode
	Reason string
}

func (e CloseError) Error() string {
	return fmt.Sprintf("websocket closed: %d %s", e.Code, e.Reason)
}

// CloseStatus extracts a close status through wrapped errors, or returns -1.
func CloseStatus(err error) StatusCode {
	if e, ok := errors.AsType[CloseError](err); ok {
		return e.Code
	}
	if e, ok := errors.AsType[*CloseError](err); ok && e != nil {
		return e.Code
	}
	return -1
}

// Conn represents a single connected WebSocket transport session.
type Conn interface {
	Read(context.Context) (MessageType, []byte, error)
	Write(context.Context, MessageType, []byte) error
	Close(code int, reason string) error
	CloseNow() error
}

// DialOptions configures a single WebSocket dial attempt.
type DialOptions struct {
	Headers      http.Header
	Subprotocols []string
	HTTPClient   *http.Client
}

// DialResponse holds an established Conn and handshake metadata.
type DialResponse struct {
	Conn        Conn
	Headers     http.Header
	Subprotocol string
	Status      int
}

// Dialer dials a target WebSocket URL with DialOptions.
type Dialer interface {
	Dial(context.Context, string, DialOptions) (DialResponse, error)
}

// DialerFunc adapts a function into a Dialer.
type DialerFunc func(context.Context, string, DialOptions) (DialResponse, error)

// Dial invokes f(ctx, u, o).
func (f DialerFunc) Dial(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
	return f(ctx, u, o)
}

// DialerMiddleware wraps a Dialer, mirroring defgo.Middleware for HTTP.
type DialerMiddleware func(Dialer) Dialer

// ConnectionInfo holds metadata for an established WebSocket connection.
type ConnectionInfo struct {
	URL           string
	Endpoint      string
	Subprotocol   string
	Headers       http.Header
	Attempt       int
	CorrelationID string
}

// ReconnectInfo describes a completed WebSocket reconnect event.
type ReconnectInfo struct {
	Attempt       int
	Endpoint      string
	URL           string
	CorrelationID string
	Err           error
}

type opOptions struct {
	meta         map[string]any
	subprotocols []string
}

// Option configures a typed WebSocketOp descriptor.
type Option func(*opOptions)

// WithMeta merges metadata attached to CallInfo and balancer PickInfo.
func WithMeta(meta map[string]any) Option {
	meta = maps.Clone(meta)
	return func(o *opOptions) {
		if len(meta) == 0 {
			return
		}
		if o.meta == nil {
			o.meta = make(map[string]any, len(meta))
		}
		maps.Copy(o.meta, meta)
	}
}

// WithDefaultSubprotocols configures default WebSocket subprotocols for an operation.
func WithDefaultSubprotocols(protocols ...string) Option {
	protocols = slices.Clone(protocols)
	return func(o *opOptions) {
		o.subprotocols = slices.Clone(protocols)
	}
}

type opCore[In, InMsg, OutMsg any] struct {
	path         string
	meta         map[string]any
	subprotocols []string
	template     *wire.PathTemplate
	build        func(In) (wire.Placement, error)
}

// WebSocketOp describes a typed WebSocket endpoint taking handshake input In
// and exchanging incoming InMsg and outgoing OutMsg frames.
type WebSocketOp[In, InMsg, OutMsg any] struct {
	_    [0]func()
	_    [0]*In
	_    [0]*InMsg
	_    [0]*OutMsg
	_    struct{}
	core *opCore[In, InMsg, OutMsg]
}

// New validates and compiles a WebSocket operation descriptor for path.
func New[In, InMsg, OutMsg any](path string, opts ...Option) (*WebSocketOp[In, InMsg, OutMsg], error) {
	pt, err := wire.CompilePathTemplate(path)
	if err != nil {
		return nil, err
	}
	var o opOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if err := validateProtocols(o.subprotocols); err != nil {
		return nil, err
	}
	build, err := wire.Compile[In](path, "WS", wire.BodyTypes{})
	if err != nil {
		return nil, err
	}
	return &WebSocketOp[In, InMsg, OutMsg]{core: &opCore[In, InMsg, OutMsg]{
		path:         path,
		meta:         maps.Clone(o.meta),
		subprotocols: slices.Clone(o.subprotocols),
		template:     pt,
		build:        build,
	}}, nil
}

// Define compiles a WebSocket operation descriptor and panics on invalid configuration.
func Define[In, InMsg, OutMsg any](path string, opts ...Option) *WebSocketOp[In, InMsg, OutMsg] {
	op, err := New[In, InMsg, OutMsg](path, opts...)
	if err != nil {
		panic(err)
	}
	return op
}

// Path returns the configured URL path pattern.
func (o *WebSocketOp[In, InMsg, OutMsg]) Path() string { return o.core.path }

// Meta returns a defensive copy of the operation's metadata map.
func (o *WebSocketOp[In, InMsg, OutMsg]) Meta() map[string]any { return maps.Clone(o.core.meta) }

type connectOptions struct {
	dialer             Dialer
	middleware         []DialerMiddleware
	headers            http.Header
	subprotocols       []string
	heartbeat          any
	retry              *wire.RetryPolicy
	budget             *wire.RetryBudget
	hasBudget          bool
	incoming, outgoing int
	onReconnect        func(ReconnectInfo)
}

// ConnectOption configures an individual WebSocket Session connect call.
type ConnectOption func(*connectOptions)

// WithDialer overrides the Dialer used for handshake and reconnects.
func WithDialer(d Dialer) ConnectOption { return func(o *connectOptions) { o.dialer = d } }

// WithDialerMiddleware appends DialerMiddleware wrappers applied outer-to-inner on each dial attempt.
func WithDialerMiddleware(mw ...DialerMiddleware) ConnectOption {
	mw = slices.Clone(mw)
	return func(o *connectOptions) {
		for _, m := range mw {
			if m != nil {
				o.middleware = append(o.middleware, m)
			}
		}
	}
}

// WithSubprotocols overrides requested WebSocket subprotocols for this connection.
func WithSubprotocols(p ...string) ConnectOption {
	p = slices.Clone(p)
	return func(o *connectOptions) {
		o.subprotocols = slices.Clone(p)
	}
}

// WithHeaders merges additional handshake headers onto connect and reconnect requests.
func WithHeaders(h http.Header) ConnectOption {
	h = h.Clone()
	return func(o *connectOptions) { mergeHeaders(o.headers, h) }
}

// WithRetry overrides the client retry policy for opening and reconnecting this Session.
func WithRetry(opts defgo.RetryOptions) ConnectOption {
	temp := defgo.NewClient(defgo.WithRetry(opts))
	rt := wire.ExtractClient(temp)
	var budget *wire.RetryBudget
	if opts.Budget != nil {
		budget = rt.RetryBudget
	}
	return func(o *connectOptions) {
		o.retry = cloneWireRetry(rt.Retry)
		o.hasBudget = true
		o.budget = budget
	}
}

// WithHeartbeat enables application-level keepalive frames using h.
func WithHeartbeat[InMsg, OutMsg any](h HeartbeatConfig[InMsg, OutMsg]) ConnectOption {
	return func(o *connectOptions) { o.heartbeat = h }
}

// WithMaxIncomingQueueSize sets the buffered incoming message queue capacity.
func WithMaxIncomingQueueSize(n int) ConnectOption {
	return func(o *connectOptions) { o.incoming = n }
}

// WithMaxOutgoingQueueSize sets the offline outgoing queue capacity while reconnecting.
func WithMaxOutgoingQueueSize(n int) ConnectOption {
	return func(o *connectOptions) { o.outgoing = n }
}

// WithOnReconnect registers a callback invoked after a successful reconnect handshake.
func WithOnReconnect(fn func(ReconnectInfo)) ConnectOption {
	return func(o *connectOptions) { o.onReconnect = fn }
}

func cloneWireRetry(r *wire.RetryPolicy) *wire.RetryPolicy {
	c := *r
	c.Methods = slices.Clone(r.Methods)
	c.StatusCodes = slices.Clone(r.StatusCodes)
	if r.Budget != nil {
		c.Budget = new(*r.Budget)
	}
	return &c
}

func mergeHeaders(dst, src http.Header) {
	for k, v := range src {
		dst[http.CanonicalHeaderKey(k)] = slices.Clone(v)
	}
}

func validateProtocols(protocols []string) error {
	seen := make(map[string]bool, len(protocols))
	for _, p := range protocols {
		if p == "" || seen[p] {
			return errors.New("ws: empty or duplicate websocket subprotocol")
		}
		if !isHTTPToken(p) {
			return errors.New("ws: invalid websocket subprotocol")
		}
		seen[p] = true
	}
	return nil
}

func applyHTTPMiddlewares(base http.RoundTripper, list []func(http.RoundTripper) http.RoundTripper) http.RoundTripper {
	rt := base
	for _, mw := range slices.Backward(list) {
		rt = mw(rt)
	}
	return rt
}

func applyDialerMiddlewares(base Dialer, list []DialerMiddleware) Dialer {
	d := base
	for _, mw := range slices.Backward(list) {
		d = mw(d)
	}
	return d
}

func logicalBaseURL(endpoints []string, resolve func(string, string, url.Values, bool) (*url.URL, error), relPath string, query url.Values) *url.URL {
	for _, ep := range endpoints {
		if u, err := resolve(ep, relPath, query, true); err == nil {
			return u
		}
	}
	resolved, _ := wire.ResolveWSURL(&url.URL{Scheme: "https", Host: "defgo.local", Path: "/"}, relPath, query)
	return resolved
}

// Connect establishes a typed, auto-reconnecting WebSocket Session using client.
// Upgrade rejections return *defgo.HTTPError.
func (o *WebSocketOp[In, InMsg, OutMsg]) Connect(ctx context.Context, client *defgo.Client, in In, opts ...ConnectOption) (result *Session[InMsg, OutMsg], err error) {
	defer recoverError(&err)
	if o == nil || o.core == nil || client == nil || ctx == nil {
		return nil, errors.New("ws: nil operation, client, or context")
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	cr := wire.ExtractClient(client)
	var p wire.Placement
	p, err = o.core.build(in)
	if err != nil {
		return nil, fmt.Errorf("ws: input build failed: %w", err)
	}
	if err = validate(in); err != nil {
		return nil, err
	}
	relPath, err := o.core.template.Expand(p.Path)
	if err != nil {
		return nil, err
	}

	headers := cr.BaseHeaders.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	mergeHeaders(headers, p.Headers)

	cfg := connectOptions{
		dialer:       defaultDialer{cr: cr},
		headers:      headers,
		subprotocols: slices.Clone(o.core.subprotocols),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if isNil(cfg.dialer) {
		return nil, errors.New("ws: nil websocket dialer")
	}
	if err = validateProtocols(cfg.subprotocols); err != nil {
		return nil, err
	}
	if cfg.incoming < 0 || cfg.outgoing < 0 {
		return nil, errors.New("ws: negative websocket queue size")
	}
	if cfg.incoming == 0 {
		cfg.incoming = 1024
	}
	var heartbeat *HeartbeatConfig[InMsg, OutMsg]
	if cfg.heartbeat != nil {
		h, ok := cfg.heartbeat.(HeartbeatConfig[InMsg, OutMsg])
		if !ok {
			return nil, errors.New("ws: websocket heartbeat type mismatch")
		}
		if err = h.normalize(); err != nil {
			return nil, err
		}
		heartbeat = &h
	}

	policy := cr.Retry
	if cfg.retry != nil {
		policy = cfg.retry
	}
	budget := cr.RetryBudget
	if cfg.hasBudget {
		budget = cfg.budget
	}

	correlationID := wire.NewCorrelationID()
	logicalURL := logicalBaseURL(cr.Endpoints, cr.ResolveEndpointURL, relPath, p.Query)
	info := defgo.CallInfo{
		Kind:          "ws",
		Method:        http.MethodGet,
		Path:          o.core.path,
		CorrelationID: correlationID,
		Meta:          o.Meta(),
	}
	logicalReq := (&http.Request{
		Method: http.MethodGet,
		URL:    logicalURL,
		Header: cfg.headers.Clone(),
	}).WithContext(defgo.WithCallInfo(ctx, info))

	sessionCtx, cancel := context.WithCancel(ctx)
	s := &Session[InMsg, OutMsg]{
		ctx:           sessionCtx,
		cancel:        cancel,
		cr:            cr,
		jsonOpts:      cr.JSONOptions,
		options:       cfg,
		heartbeat:     heartbeat,
		opPath:        o.core.path,
		relPath:       relPath,
		query:         p.Query.Clone(),
		headers:       cfg.headers.Clone(),
		subprotocols:  slices.Clone(cfg.subprotocols),
		meta:          o.Meta(),
		correlationID: correlationID,
		policy:        policy,
		budget:        budget,
		incoming:      make(chan incomingMessage[InMsg], cfg.incoming),
		notify:        make(chan struct{}, 1),
		done:          make(chan struct{}),
	}
	if s.eligibleRetry() {
		budget.RecordRequest()
	}

	var first *activeConn
	var mu sync.Mutex
	var called atomic.Bool
	openAttemptRT := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req == nil || !called.CompareAndSwap(false, true) {
			return nil, errors.New("ws: middleware called continuation invalidly")
		}
		mu.Lock()
		s.headers = req.Header.Clone()
		mu.Unlock()
		conn, openErr := s.open(req.Context(), nil)
		if openErr != nil {
			return nil, openErr
		}
		mu.Lock()
		first = conn
		mu.Unlock()
		return &http.Response{
			StatusCode: http.StatusSwitchingProtocols,
			Header:     conn.info.Headers.Clone(),
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})

	pipeline := applyHTTPMiddlewares(openAttemptRT, cr.Middleware)
	resp, finalErr := pipeline.RoundTrip(logicalReq)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if finalErr == nil && first == nil {
		finalErr = errors.New("ws: middleware returned without connecting")
	}
	if finalErr == nil && ctx.Err() != nil {
		finalErr = context.Cause(ctx)
	}
	if finalErr != nil {
		s.cancel()
		if first != nil {
			_ = first.conn.CloseNow()
			first.finish(finalErr)
		}
		return nil, finalErr
	}
	s.active, s.ready, s.info = first, true, first.info
	go s.loop(first)
	return s, nil
}

func recoverError(err *error) {
	if p := recover(); p != nil {
		*err = fmt.Errorf("ws: panic: %v", p)
	}
}

func recoverTerminalError(err *error) {
	if p := recover(); p != nil {
		*err = terminalError{cause: fmt.Errorf("ws: panic: %v", p)}
	}
}

func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch reflect.ValueOf(v).Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return reflect.ValueOf(v).IsNil()
	}
	return false
}

func validate(v any) (err error) {
	defer recoverError(&err)
	if validator, ok := v.(defgo.Validator); ok && validator != nil {
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Pointer || !rv.IsNil() {
			if err = validator.Validate(); err != nil {
				return fmt.Errorf("ws: validation failed: %w", err)
			}
		}
	}
	return nil
}

func isTimeoutErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var te net.Error
	return errors.As(err, &te) && te.Timeout()
}

var errCleanClose = errors.New("ws: websocket closed normally")

func connectionErr(err error) error {
	if CloseStatus(err) == StatusNormalClosure || errors.Is(err, errCleanClose) {
		return errCleanClose
	}
	return err
}

func pickCode(err error, policy *wire.RetryPolicy, status int) balancer.PickFaultCode {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, defgo.ErrBodyTooLarge) {
		return balancer.PickFaultOK
	}
	if _, ok := errors.AsType[terminalError](err); ok {
		return balancer.PickFaultOK
	}
	if _, ok := errors.AsType[*defgo.HTTPError](err); ok {
		if policy != nil && slices.Contains(policy.StatusCodes, status) {
			return balancer.PickFaultUnavailable
		}
		if status >= 500 {
			return balancer.PickFaultHTTP
		}
		return balancer.PickFaultOK
	}
	if isTimeoutErr(err) {
		return balancer.PickFaultTimeout
	}
	if code := CloseStatus(err); code == StatusServiceRestart || code == StatusTryAgainLater {
		return balancer.PickFaultUnavailable
	}
	return balancer.PickFaultUnreachable
}

type activeConn struct {
	conn     Conn
	info     ConnectionInfo
	ctx      context.Context
	cancel   context.CancelCauseFunc
	writeMu  sync.Mutex
	doneOnce sync.Once
	done     func(balancer.DoneInfo)
	started  time.Time
	status   int
	policy   *wire.RetryPolicy
}

func (p *activeConn) write(ctx context.Context, f frame) (err error) {
	defer recoverError(&err)
	return p.conn.Write(ctx, f.typ, f.data)
}

func (p *activeConn) finish(err error) {
	p.doneOnce.Do(func() {
		if p.done != nil {
			p.done(balancer.DoneInfo{Attempted: true, Code: pickCode(err, p.policy, p.status), Status: p.status, Duration: time.Since(p.started), Err: err})
		}
	})
}

func enrichHTTPError(err error, status int, headers http.Header, targetURL, endpoint, correlationID string, attempt int) *defgo.HTTPError {
	if httpErr, ok := errors.AsType[*defgo.HTTPError](err); ok {
		cp := *httpErr
		if cp.Method == "" {
			cp.Method = http.MethodGet
		}
		if cp.URL == "" {
			cp.URL = targetURL
		}
		if cp.Endpoint == "" {
			cp.Endpoint = endpoint
		}
		if cp.CorrelationID == "" {
			cp.CorrelationID = correlationID
		}
		if cp.Attempt == 0 {
			cp.Attempt = attempt
		}
		return &cp
	}
	return &defgo.HTTPError{
		StatusCode:    status,
		Header:        headers.Clone(),
		Method:        http.MethodGet,
		URL:           targetURL,
		Endpoint:      endpoint,
		CorrelationID: correlationID,
		Attempt:       attempt,
	}
}

func (s *Session[InMsg, OutMsg]) attempt(parentCtx context.Context) (physical *activeConn, err error) {
	if s.ctx.Err() != nil {
		return nil, context.Cause(s.ctx)
	}
	if parentCtx.Err() != nil {
		return nil, context.Cause(parentCtx)
	}
	s.totalAttempt++
	attemptNum := s.totalAttempt
	pick, baseURL, err := s.cr.PickEndpoint(s.meta, http.MethodGet, s.relPath, attemptNum)
	if err != nil {
		return nil, err
	}
	u, err := s.cr.ResolveEndpointURL(baseURL.String(), s.relPath, s.query, true)
	if err != nil {
		return nil, err
	}
	targetURL := u.String()

	started := time.Now()
	dialCtx, cancelTimeout := context.WithCancelCause(parentCtx)
	var timer *time.Timer
	var timeoutDone chan struct{}
	if s.policy != nil && s.policy.AttemptTimeout > 0 {
		timeoutDone = make(chan struct{})
		timer = time.AfterFunc(s.policy.AttemptTimeout, func() {
			cancelTimeout(context.DeadlineExceeded)
			close(timeoutDone)
		})
	}
	stopTimer := func() {
		if timer != nil && !timer.Stop() {
			<-timeoutDone
		}
	}

	callInfo := defgo.CallInfo{
		Kind:          "ws",
		Method:        http.MethodGet,
		Path:          s.opPath,
		Endpoint:      pick.Endpoint,
		Attempt:       attemptNum,
		CorrelationID: s.correlationID,
		Meta:          maps.Clone(s.meta),
	}
	dialCtx = defgo.WithCallInfo(dialCtx, callInfo)

	status := 0
	var opened Conn
	defer func() {
		stopTimer()
		if p := recover(); p != nil {
			err = fmt.Errorf("ws: dial panic: %v", p)
		}
		if s.ctx.Err() != nil {
			err = context.Cause(s.ctx)
		} else if parentCtx.Err() != nil {
			err = context.Cause(parentCtx)
		} else if dialCtx.Err() != nil {
			err = context.Cause(dialCtx)
		}
		d := balancer.DoneInfo{
			Attempted: true,
			Code:      pickCode(err, s.policy, status),
			Status:    status,
			Duration:  time.Since(started),
			Err:       err,
		}
		if s.ctx.Err() != nil || parentCtx.Err() != nil {
			d.Code = balancer.PickFaultOK
		}
		if err == nil {
			d.Code = balancer.PickFaultOK
		}
		if pick.End != nil {
			pick.End(d)
		}
		cancelTimeout(context.Canceled)
		if err != nil {
			if !isNil(opened) {
				_ = opened.CloseNow()
			}
			if pick.Done != nil {
				pick.Done(d)
			}
			physical = nil
		}
	}()

	if pick.Start != nil {
		pick.Start()
	}

	dialOpts := DialOptions{
		Headers:      s.headers.Clone(),
		Subprotocols: slices.Clone(s.subprotocols),
	}
	if s.cr.Transport != nil {
		dialOpts.HTTPClient = &http.Client{Transport: s.cr.Transport}
	}
	dialChain := applyDialerMiddlewares(s.options.dialer, s.options.middleware)
	resp, dialErr := dialChain.Dial(dialCtx, targetURL, dialOpts)
	opened, status = resp.Conn, resp.Status
	if dialErr != nil {
		if status >= 400 {
			return nil, enrichHTTPError(dialErr, status, resp.Headers, targetURL, pick.Endpoint, s.correlationID, attemptNum)
		}
		return nil, dialErr
	}
	if isNil(resp.Conn) {
		return nil, errors.New("ws: dialer returned nil connection")
	}

	connCtx, connCancel := context.WithCancelCause(s.ctx)
	info := ConnectionInfo{
		URL:           targetURL,
		Endpoint:      pick.Endpoint,
		Headers:       resp.Headers.Clone(),
		Subprotocol:   resp.Subprotocol,
		Attempt:       attemptNum,
		CorrelationID: s.correlationID,
	}
	return &activeConn{
		conn:    resp.Conn,
		info:    info,
		ctx:     connCtx,
		cancel:  connCancel,
		done:    pick.Done,
		started: started,
		status:  status,
		policy:  s.policy,
	}, nil
}

func (s *Session[InMsg, OutMsg]) open(parentCtx context.Context, cause error) (*activeConn, error) {
	retries := 0
	for {
		if cause != nil {
			if err := s.retry(parentCtx, cause, retries); err != nil {
				return nil, err
			}
			retries++
		}
		conn, err := s.attempt(parentCtx)
		if err == nil {
			return conn, nil
		}
		cause = err
	}
}

func (s *Session[InMsg, OutMsg]) eligibleRetry() bool {
	return s.policy != nil && !s.policy.NoRetries && s.policy.MaxRetries > 0
}

func (s *Session[InMsg, OutMsg]) retry(parentCtx context.Context, cause error, retries int) error {
	if s.ctx.Err() != nil {
		return context.Cause(s.ctx)
	}
	if parentCtx.Err() != nil {
		return context.Cause(parentCtx)
	}
	if !s.eligibleRetry() || retries >= s.policy.MaxRetries {
		return cause
	}
	if isTerminalSessionError(cause) {
		return cause
	}
	p := s.policy
	rc := wire.RetryDecisionInput{
		Kind:      "ws",
		Method:    http.MethodGet,
		Attempt:   retries + 1,
		Cause:     cause,
		Retryable: true,
	}
	if httpErr, ok := errors.AsType[*defgo.HTTPError](cause); ok {
		rc.Endpoint = httpErr.Endpoint
		rc.Status = httpErr.StatusCode
		rc.Headers = httpErr.Header.Clone()
		rc.Retryable = slices.Contains(p.StatusCodes, httpErr.StatusCode)
	}
	delay := wire.BackoffDelay(retries, p.BaseDelay, p.MaxDelay, p.Factor, p.Jitter, rand.Float64)
	if !p.IgnoreRetryAfter && (rc.Status == http.StatusTooManyRequests || rc.Status == http.StatusServiceUnavailable) {
		var exceeds bool
		rc.RetryAfter, rc.HasRetryAfter, exceeds = wire.ParseRetryAfter(rc.Headers.Get("Retry-After"), time.Now(), p.MaxRetryAfter, p.Jitter, rand.Float64)
		if exceeds {
			return cause
		}
		if rc.HasRetryAfter {
			delay = rc.RetryAfter
		}
	}
	if p.ShouldRetry != nil {
		retryable, hookErr := p.ShouldRetry(rc)
		if hookErr != nil {
			return terminalError{cause: fmt.Errorf("ws: retry hook failed: %w", hookErr)}
		}
		rc.Retryable = retryable
	}
	if !rc.Retryable {
		return cause
	}
	if !s.budget.AllowRetry() {
		return cause
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		case <-parentCtx.Done():
			return context.Cause(parentCtx)
		case <-timer.C:
		}
	}
	return nil
}
