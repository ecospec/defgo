// Package ws provides typed, reconnecting WebSocket sessions for defgo clients.
package ws

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

type (
	// MessageType distinguishes WebSocket text and binary frames.
	MessageType int
	// StatusCode is a WebSocket close status, including locally reported statuses.
	StatusCode int
	// CloseError reports the status and reason received from a peer or a protocol failure.
	CloseError struct {
		Code   StatusCode
		Reason string
	}
	// Conn represents a single connected WebSocket transport session.
	Conn interface {
		Read(context.Context) (MessageType, []byte, error)
		Write(context.Context, MessageType, []byte) error
		Close(code int, reason string) error
		CloseNow() error
	}
	// DialOptions configures a single WebSocket dial attempt.
	DialOptions struct {
		Headers      http.Header
		Subprotocols []string
		HTTPClient   *http.Client
	}
	// DialResponse holds an established Conn and handshake metadata.
	DialResponse struct {
		Conn        Conn
		Headers     http.Header
		Subprotocol string
		Status      int
	}
	// Dialer dials a target WebSocket URL with DialOptions.
	Dialer interface {
		Dial(context.Context, string, DialOptions) (DialResponse, error)
	}
	// DialerFunc adapts a function into a Dialer.
	DialerFunc func(context.Context, string, DialOptions) (DialResponse, error)
	// DialerMiddleware wraps a Dialer, mirroring defgo.Middleware for HTTP.
	DialerMiddleware func(Dialer) Dialer
	// ConnectionInfo holds metadata for an established WebSocket connection.
	ConnectionInfo struct {
		URL, Endpoint, Subprotocol, CorrelationID string
		Headers                                   http.Header
		Attempt                                   int
	}
	// ReconnectInfo describes a completed WebSocket reconnect event.
	ReconnectInfo struct {
		Attempt                      int
		Endpoint, URL, CorrelationID string
		Err                          error
	}
	opOptions struct {
		meta         map[string]any
		subprotocols []string
	}
	// Option configures a typed WebSocketOp descriptor.
	Option func(*opOptions)
)

const (
	MessageText MessageType = iota + 1
	MessageBinary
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

func (e CloseError) Error() string { return fmt.Sprintf("websocket closed: %d %s", e.Code, e.Reason) }
func CloseStatus(err error) StatusCode {
	if e, ok := errors.AsType[CloseError](err); ok {
		return e.Code
	} else if e, ok := errors.AsType[*CloseError](err); ok && e != nil {
		return e.Code
	}
	return -1
}
func (f DialerFunc) Dial(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
	return f(ctx, u, o)
}
func WithMeta(meta map[string]any) Option {
	m := maps.Clone(meta)
	return func(o *opOptions) {
		if len(m) > 0 && o.meta == nil {
			o.meta = make(map[string]any, len(m))
		}
		maps.Copy(o.meta, m)
	}
}
func WithDefaultSubprotocols(protocols ...string) Option {
	p := slices.Clone(protocols)
	return func(o *opOptions) { o.subprotocols = slices.Clone(p) }
}

type opCore[In, InMsg, OutMsg any] struct {
	path                   string
	meta                   map[string]any
	subprotocols           []string
	build                  func(In) (wire.Placement, error)
	inKind, outKind        uint8
	inEmpty, inVal, outVal bool
}
type WebSocketOp[In, InMsg, OutMsg any] struct {
	_    [0]func()
	_    [0]*In
	_    [0]*InMsg
	_    [0]*OutMsg
	core *opCore[In, InMsg, OutMsg]
}

var validatorType = reflect.TypeFor[defgo.Validator]()

func typeMeta[T any]() (uint8, bool) {
	t := reflect.TypeFor[T]()
	canVal := t.Kind() == reflect.Interface || t.Implements(validatorType) || (t.Kind() != reflect.Pointer && reflect.PointerTo(t).Implements(validatorType))
	switch t {
	case reflect.TypeFor[string]():
		return msgString, canVal
	case reflect.TypeFor[[]byte]():
		return msgBytes, canVal
	}
	if t.Kind() == reflect.Interface {
		return msgAny, canVal
	}
	return msgJSON, canVal
}
func New[In, InMsg, OutMsg any](path string, opts ...Option) (*WebSocketOp[In, InMsg, OutMsg], error) {
	var o opOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if err := validateProtocols(o.subprotocols); err != nil {
		return nil, err
	}
	build, inEmpty, err := wire.Compile[In](path, "WS", wire.BodyTypes{})
	if err != nil {
		return nil, err
	}
	inKind, inVal := typeMeta[InMsg]()
	outKind, outVal := typeMeta[OutMsg]()
	return &WebSocketOp[In, InMsg, OutMsg]{core: &opCore[In, InMsg, OutMsg]{
		path: path, meta: maps.Clone(o.meta), subprotocols: slices.Clone(o.subprotocols), build: build,
		inKind: inKind, outKind: outKind, inEmpty: inEmpty, inVal: inVal, outVal: outVal,
	}}, nil
}
func Define[In, InMsg, OutMsg any](path string, opts ...Option) *WebSocketOp[In, InMsg, OutMsg] {
	op, err := New[In, InMsg, OutMsg](path, opts...)
	if err != nil {
		panic(err)
	}
	return op
}
func (o *WebSocketOp[In, InMsg, OutMsg]) Path() string         { return o.core.path }
func (o *WebSocketOp[In, InMsg, OutMsg]) Meta() map[string]any { return maps.Clone(o.core.meta) }

type (
	connectOptions struct {
		dialer                    Dialer
		middleware                []DialerMiddleware
		headers                   http.Header
		subprotocols              []string
		heartbeat                 any
		pingInterval, pingTimeout time.Duration
		retry                     *wire.RetryPolicy
		budget                    *wire.RetryBudget
		incoming, outgoing        int
		onReconnect               func(ReconnectInfo)
	}
	ConnectOption func(*connectOptions)
)

func WithDialer(d Dialer) ConnectOption { return func(o *connectOptions) { o.dialer = d } }
func WithDialerMiddleware(mw ...DialerMiddleware) ConnectOption {
	list := slices.DeleteFunc(slices.Clone(mw), func(m DialerMiddleware) bool { return m == nil })
	return func(o *connectOptions) { o.middleware = append(o.middleware, list...) }
}
func WithSubprotocols(p ...string) ConnectOption {
	s := slices.Clone(p)
	return func(o *connectOptions) { o.subprotocols = slices.Clone(s) }
}
func WithHeaders(h http.Header) ConnectOption {
	c := h.Clone()
	return func(o *connectOptions) { wire.MergeHeaders(o.headers, c) }
}
func WithRetry(opts defgo.RetryOptions) ConnectOption {
	p, budget := wire.BuildRetryPolicy(wire.RetryPolicy{
		MaxRetries: opts.MaxRetries, NoRetries: opts.NoRetries, IgnoreRetryAfter: opts.IgnoreRetryAfter,
		BaseDelay: opts.BaseDelay, MaxDelay: opts.MaxDelay, MaxRetryAfter: opts.MaxRetryAfter, AttemptTimeout: opts.AttemptTimeout,
		Factor: opts.Factor, Jitter: opts.Jitter, Methods: opts.Methods, StatusCodes: opts.StatusCodes,
		ShouldRetry: opts.ShouldRetry, Budget: opts.Budget,
	}, "ws: retry hook panic")
	return func(o *connectOptions) { o.retry, o.budget = p, budget }
}
func WithHeartbeat[InMsg, OutMsg any](h HeartbeatConfig[InMsg, OutMsg]) ConnectOption {
	return func(o *connectOptions) { o.heartbeat = h }
}
func WithPingKeepalive(interval, timeout time.Duration) ConnectOption {
	return func(o *connectOptions) {
		o.pingInterval, o.pingTimeout = cmp.Or(interval, 30*time.Second), cmp.Or(timeout, 10*time.Second)
	}
}
func WithMaxIncomingQueueSize(n int) ConnectOption { return func(o *connectOptions) { o.incoming = n } }
func WithMaxOutgoingQueueSize(n int) ConnectOption { return func(o *connectOptions) { o.outgoing = n } }
func WithOnReconnect(fn func(ReconnectInfo)) ConnectOption {
	return func(o *connectOptions) { o.onReconnect = fn }
}

func validateProtocols(protocols []string) error {
	seen := make(map[string]bool, len(protocols))
	for _, p := range protocols {
		if seen[p] || !wire.ValidToken(p) {
			return errors.New("ws: invalid or duplicate websocket subprotocol")
		}
		seen[p] = true
	}
	return nil
}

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
	if !o.core.inEmpty {
		if p, err = o.core.build(in); err != nil {
			return nil, fmt.Errorf("ws: input build failed: %w", err)
		}
	}
	if err = validate(in); err != nil {
		return nil, err
	}
	relPath := p.Path
	if o.core.inEmpty {
		relPath = o.core.path
	}
	cfg := connectOptions{
		dialer: defaultDialer{cr: cr}, headers: make(http.Header, len(cr.BaseHeaders)+len(p.Headers)),
		subprotocols: slices.Clone(o.core.subprotocols), retry: cr.Retry, budget: cr.RetryBudget,
	}
	wire.MergeHeaders(cfg.headers, cr.BaseHeaders)
	wire.MergeHeaders(cfg.headers, p.Headers)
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
	switch {
	case cfg.incoming < 0 || cfg.outgoing < 0:
		return nil, errors.New("ws: negative websocket queue size")
	case cfg.pingInterval < 0 || cfg.pingTimeout < 0:
		return nil, errors.New("ws: negative websocket ping keepalive duration")
	}
	cfg.incoming = cmp.Or(cfg.incoming, 1024)
	var heartbeat *HeartbeatConfig[InMsg, OutMsg]
	if h, ok := cfg.heartbeat.(HeartbeatConfig[InMsg, OutMsg]); cfg.heartbeat != nil {
		if !ok {
			return nil, errors.New("ws: websocket heartbeat type mismatch")
		}
		if err = h.normalize(); err != nil {
			return nil, err
		}
		heartbeat = &h
	}
	meta, corr := o.Meta(), wire.NewCorrelationID()
	logicalURL := wire.LogicalBaseURL(cr.Endpoints, cr.ResolveEndpointURL, relPath, nil, true)
	logicalURL.RawQuery = p.Query
	logicalReq := (&http.Request{Method: http.MethodGet, URL: logicalURL, Header: cfg.headers.Clone()}).
		WithContext(defgo.WithCallInfo(ctx, defgo.CallInfo{Kind: "ws", Method: http.MethodGet, Path: o.core.path, CorrelationID: corr, Meta: meta}))
	cfg.subprotocols = slices.Clone(cfg.subprotocols)
	var parentCtx context.Context
	if ctx.Done() != nil && reflect.TypeOf(ctx).Comparable() {
		parentCtx = ctx
	}
	sCtx, cancel := context.WithCancel(ctx)
	s := &Session[InMsg, OutMsg]{
		ctx: sCtx, parentCtx: parentCtx, cancel: cancel, cr: cr, jsonOpts: cr.JSONOptions, options: cfg, heartbeat: heartbeat,
		pingInterval: cfg.pingInterval, pingTimeout: cfg.pingTimeout, opPath: o.core.path, relPath: relPath, query: p.Query,
		meta: meta, correlationID: corr, policy: cfg.retry, inKind: o.core.inKind, outKind: o.core.outKind,
		noInValidate: !o.core.inVal, noOutValidate: !o.core.outVal, incoming: make(chan incomingMessage[InMsg], cfg.incoming), done: make(chan struct{}),
	}
	if wire.EligibleForRetry(s.policy, "") {
		s.options.budget.RecordRequest()
	}
	conn, finalErr := s.runMiddlewareDial(logicalReq, func(c context.Context) (*activeConn, error) {
		return s.open(c, nil)
	}, nil)
	if finalErr = cmp.Or(finalErr, context.Cause(ctx)); finalErr != nil {
		if s.cancel(); conn != nil {
			_ = conn.conn.CloseNow()
			conn.finish(finalErr)
		}
		return nil, finalErr
	}
	s.mu.Lock()
	s.active, s.ready, s.info = conn, true, conn.info
	s.activeReady.Store(conn)
	s.mu.Unlock()
	go s.loop(conn)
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
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return rv.IsNil()
	}
	return false
}
func validate(v any) (err error) {
	defer recoverError(&err)
	return wire.ValidateValue(v)
}

var errCleanClose = errors.New("ws: websocket closed normally")

func isPermanentCloseCode(code StatusCode) bool {
	return code == StatusProtocolError || code == StatusUnsupportedData || (code >= StatusInvalidFramePayloadData && code <= StatusMandatoryExtension)
}

func connectionErr(err error) error {
	if code := CloseStatus(err); code == StatusNormalClosure || code == StatusNoStatusRcvd || errors.Is(err, errCleanClose) {
		return errCleanClose
	}
	return err
}
func pickCode(err error, policy *wire.RetryPolicy, status int) balancer.PickFaultCode {
	if _, term := errors.AsType[terminalError](err); err == nil || term || errors.Is(err, context.Canceled) || errors.Is(err, defgo.ErrBodyTooLarge) || isPermanentCloseCode(CloseStatus(err)) {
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
	if wire.IsTimeoutErr(err) {
		return balancer.PickFaultTimeout
	}
	if code := CloseStatus(err); code == StatusServiceRestart || code == StatusTryAgainLater {
		return balancer.PickFaultUnavailable
	}
	return balancer.PickFaultUnreachable
}

type activeConn struct {
	conn         Conn
	info         ConnectionInfo
	ctx          context.Context
	cancel       context.CancelCauseFunc
	writeMu      sync.Mutex
	doneOnce     sync.Once
	done         func(balancer.DoneInfo)
	started      time.Time
	status       int
	policy       *wire.RetryPolicy
	graceful     atomic.Bool
	gracefulDone chan struct{}
}

func (p *activeConn) write(ctx context.Context, f frame) (err error) {
	defer recoverError(&err)
	return p.conn.Write(ctx, f.typ, f.data)
}
func (p *activeConn) ping(ctx context.Context, payload []byte) (err error) {
	defer recoverError(&err)
	if rc, ok := p.conn.(*rfc6455Conn); ok {
		return rc.pingNoWatch(payload)
	}
	if pg, ok := p.conn.(interface {
		Ping(context.Context, []byte) error
	}); ok {
		return pg.Ping(ctx, payload)
	}
	return terminalError{cause: errors.New("ws: connection does not support RFC 6455 ping")}
}
func (p *activeConn) finish(err error) {
	p.doneOnce.Do(func() {
		if p.done != nil {
			p.done(balancer.DoneInfo{Attempted: true, Code: pickCode(err, p.policy, p.status), Status: p.status, Duration: time.Since(p.started), Err: err})
		}
	})
}
func (s *Session[InMsg, OutMsg]) attempt(parentCtx context.Context) (physical *activeConn, err error) {
	if err = cmp.Or(context.Cause(s.ctx), context.Cause(parentCtx)); err != nil {
		return nil, err
	}
	s.totalAttempt++
	n := s.totalAttempt
	pick, baseURL, err := s.cr.PickEndpoint(s.meta, http.MethodGet, s.relPath, n)
	if err != nil {
		return nil, err
	}
	u, err := s.cr.ResolveEndpointURL(baseURL.String(), s.relPath, nil, true)
	if err != nil {
		wire.FinishPick(pick, balancer.DoneInfo{Attempted: false, Code: balancer.PickFaultOK, Err: err})
		return nil, err
	}
	u.RawQuery = s.query
	targetURL, started := u.String(), time.Now()
	dialCtx, cancelDial := parentCtx, func() {}
	if s.policy != nil && s.policy.AttemptTimeout > 0 {
		dialCtx, cancelDial = context.WithTimeoutCause(parentCtx, s.policy.AttemptTimeout, context.DeadlineExceeded)
	}
	dialCtx = defgo.WithCallInfo(dialCtx, defgo.CallInfo{Kind: "ws", Method: http.MethodGet, Path: s.opPath, Endpoint: pick.Endpoint, Attempt: n, CorrelationID: s.correlationID, Meta: s.meta})
	status, opened := 0, Conn(nil)
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("ws: dial panic: %v", p)
		}
		err = cmp.Or(context.Cause(s.ctx), context.Cause(parentCtx), context.Cause(dialCtx), err)
		d := balancer.DoneInfo{Attempted: true, Code: pickCode(err, s.policy, status), Status: status, Duration: time.Since(started), Err: err}
		if err == nil || s.ctx.Err() != nil || parentCtx.Err() != nil {
			d.Code = balancer.PickFaultOK
		}
		if pick.End != nil {
			pick.End(d)
		}
		cancelDial()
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
	var hc *http.Client
	if s.cr.Transport != nil {
		hc = &http.Client{Transport: s.cr.Transport}
	}
	resp, dialErr := wire.ApplyMiddlewares(s.options.dialer, s.options.middleware).Dial(dialCtx, targetURL, DialOptions{
		Headers: s.headers.Clone(), Subprotocols: slices.Clone(s.options.subprotocols), HTTPClient: hc,
	})
	if opened, status = resp.Conn, resp.Status; dialErr != nil {
		if status < 400 {
			return nil, dialErr
		}
		if httpErr, ok := errors.AsType[*defgo.HTTPError](dialErr); ok {
			cp := *httpErr
			cp.Method, cp.URL, cp.Endpoint, cp.CorrelationID, cp.Attempt = cmp.Or(cp.Method, http.MethodGet), cmp.Or(cp.URL, targetURL), cmp.Or(cp.Endpoint, pick.Endpoint), cmp.Or(cp.CorrelationID, s.correlationID), cmp.Or(cp.Attempt, n)
			return nil, &cp
		}
		return nil, &defgo.HTTPError{StatusCode: status, Header: resp.Headers.Clone(), Method: http.MethodGet, URL: targetURL, Endpoint: pick.Endpoint, CorrelationID: s.correlationID, Attempt: n}
	}
	if isNil(resp.Conn) {
		return nil, errors.New("ws: dialer returned nil connection")
	}
	connCtx, connCancel := context.WithCancelCause(s.ctx)
	return &activeConn{
		conn: resp.Conn, ctx: connCtx, cancel: connCancel, done: pick.Done, started: started, status: status, policy: s.policy, gracefulDone: make(chan struct{}),
		info: ConnectionInfo{URL: targetURL, Endpoint: pick.Endpoint, Headers: resp.Headers.Clone(), Subprotocol: resp.Subprotocol, Attempt: n, CorrelationID: s.correlationID},
	}, nil
}
func (s *Session[InMsg, OutMsg]) open(parentCtx context.Context, cause error) (*activeConn, error) {
	inReconnect, refreshed := cause != nil, false
	for retries := 0; ; {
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
		if inReconnect && !refreshed && len(s.cr.Middleware) > 0 {
			if he, ok := errors.AsType[*defgo.HTTPError](err); ok && (he.StatusCode == http.StatusUnauthorized || he.StatusCode == http.StatusForbidden) {
				refreshed = true
				replayURL := wire.LogicalBaseURL(s.cr.Endpoints, s.cr.ResolveEndpointURL, s.relPath, nil, true)
				replayURL.RawQuery = s.query
				replayReq := (&http.Request{Method: http.MethodGet, URL: replayURL, Header: s.headers.Clone()}).
					WithContext(defgo.WithCallInfo(parentCtx, defgo.CallInfo{Kind: "ws", Method: http.MethodGet, Path: s.opPath, CorrelationID: s.correlationID, Meta: s.meta}))
				if conn, err = s.runMiddlewareDial(replayReq, s.attempt, he); err == nil {
					return conn, nil
				}
			}
		}
		cause = err
	}
}
func (s *Session[InMsg, OutMsg]) runMiddlewareDial(req *http.Request, dial func(context.Context) (*activeConn, error), cached *defgo.HTTPError) (*activeConn, error) {
	var (
		cachedUsed atomic.Bool
		outConn    atomic.Pointer[activeConn]
		lastHTTP   atomic.Pointer[defgo.HTTPError]
		lastErr    error
	)
	rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r == nil || outConn.Load() != nil {
			return nil, errors.New("ws: middleware called continuation invalidly")
		}
		if cached != nil && !cachedUsed.Swap(true) {
			return wire.HTTPErrorResponse(cached.StatusCode, cached.Header, cached.Body, r), nil
		}
		s.headers = r.Header.Clone()
		c, err := dial(r.Context())
		if err != nil {
			lastErr = err
			if he, ok := errors.AsType[*defgo.HTTPError](err); ok {
				lastHTTP.Store(he)
				return wire.HTTPErrorResponse(he.StatusCode, he.Header, he.Body, r), nil
			}
			return nil, err
		}
		outConn.Store(c)
		return &http.Response{StatusCode: http.StatusSwitchingProtocols, Header: c.info.Headers.Clone(), Body: http.NoBody, Request: r}, nil
	})
	resp, finalErr := wire.ApplyMiddlewares[http.RoundTripper](rt, s.cr.Middleware).RoundTrip(req)
	if resp != nil {
		_ = wire.DrainAndClose(resp.Body, 0)
	}
	c := outConn.Load()
	if finalErr == nil && c == nil {
		if he := lastHTTP.Load(); he != nil {
			finalErr = he
		} else if cached != nil {
			finalErr = cmp.Or(lastErr, error(cached))
		} else {
			finalErr = errors.New("ws: middleware returned without connecting")
		}
	}
	if finalErr != nil {
		if c != nil {
			_ = c.conn.CloseNow()
			c.finish(finalErr)
		}
		if cached != nil && (c != nil || lastErr == nil) {
			return nil, terminalError{cause: finalErr}
		}
		return nil, finalErr
	}
	return c, nil
}
func (s *Session[InMsg, OutMsg]) retry(parentCtx context.Context, cause error, retries int) error {
	if err := cmp.Or(context.Cause(s.ctx), context.Cause(parentCtx)); err != nil {
		return err
	}
	p := s.policy
	if !wire.EligibleForRetry(p, "") || retries >= p.MaxRetries || isTerminalSessionError(cause) {
		return cause
	}
	rc := wire.RetryDecisionInput{Kind: "ws", Method: http.MethodGet, Attempt: retries + 1, Cause: cause, Retryable: true}
	if httpErr, ok := errors.AsType[*defgo.HTTPError](cause); ok {
		rc.Endpoint, rc.Status, rc.Headers, rc.Retryable = httpErr.Endpoint, httpErr.StatusCode, httpErr.Header.Clone(), slices.Contains(p.StatusCodes, httpErr.StatusCode)
	}
	delay, ra, hasRA, exceeds := wire.EvalRetryDelay(p, retries, rc.Status, rc.Headers)
	if exceeds {
		return cause
	}
	if rc.RetryAfter, rc.HasRetryAfter = ra, hasRA; p.ShouldRetry != nil {
		yes, hookErr := p.ShouldRetry(rc)
		if hookErr != nil {
			return terminalError{cause: fmt.Errorf("ws: retry hook failed: %w", hookErr)}
		}
		rc.Retryable = yes
	}
	if !rc.Retryable || !s.options.budget.AllowRetry() {
		return cause
	}
	if delay <= 0 {
		return nil
	}
	if parentCtx == s.ctx {
		return wire.SleepContext(s.ctx, delay)
	}
	sleepCtx, cancel := context.WithCancelCause(parentCtx)
	defer cancel(nil)
	stop := context.AfterFunc(s.ctx, func() { cancel(context.Cause(s.ctx)) })
	defer stop()
	return wire.SleepContext(sleepCtx, delay)
}
