// Package ws provides typed, reconnecting WebSocket sessions for defgo clients.
package ws

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/coder/websocket"
	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
)

type MessageType int

const (
	MessageText MessageType = iota + 1
	MessageBinary
)

type WSConn interface {
	Read(context.Context) (MessageType, []byte, error)
	Write(context.Context, MessageType, []byte) error
	Close(code int, reason string) error
	CloseNow() error
}
type DialOptions struct {
	Headers      http.Header
	Subprotocols []string
	HTTPClient   *http.Client
}
type DialResponse struct {
	Conn        WSConn
	Headers     http.Header
	Subprotocol string
	Status      int
}
type WSDialer interface {
	Dial(context.Context, string, DialOptions) (DialResponse, error)
}
type WSDialerFunc func(context.Context, string, DialOptions) (DialResponse, error)

func (f WSDialerFunc) Dial(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
	return f(ctx, u, o)
}

type coderConn struct{ *websocket.Conn }

func (c coderConn) Read(ctx context.Context) (MessageType, []byte, error) {
	typ, data, err := c.Conn.Read(ctx)
	return MessageType(typ), data, err
}
func (c coderConn) Write(ctx context.Context, typ MessageType, data []byte) error {
	return c.Conn.Write(ctx, websocket.MessageType(typ), data)
}
func (c coderConn) Close(code int, reason string) error {
	return c.Conn.Close(websocket.StatusCode(code), reason)
}

type defaultDialer struct{ client *defgo.Client }

func (d defaultDialer) Dial(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
	conn, resp, err := websocket.Dial(ctx, u, &websocket.DialOptions{HTTPHeader: o.Headers, Subprotocols: o.Subprotocols, HTTPClient: o.HTTPClient})
	result := DialResponse{}
	if resp != nil {
		result.Status, result.Headers = resp.StatusCode, resp.Header.Clone()
	}
	if err != nil {
		if resp != nil {
			if resp.Body != nil {
				_ = defgo.DrainAndClose(resp.Body, d.client.MaxDrainBytes())
			}
			return result, defgo.NewFault(defgo.FaultHTTPStatus, "websocket upgrade rejected", err).WithMeta(defgo.ResponseMeta{Status: result.Status, Headers: result.Headers})
		}
		return result, networkFault(ctx, err)
	}
	if limit := d.client.MaxResponseBytes(); limit > 0 {
		conn.SetReadLimit(limit)
	}
	result.Conn, result.Subprotocol = coderConn{conn}, conn.Subprotocol()
	return result, nil
}

type Spec[In, InMsg, OutMsg any] struct {
	Path                 string
	Meta                 map[string]any
	Subprotocols         []string
	Builder              func(In) (defgo.WSPlacement, error)
	Heartbeat            *HeartbeatConfig[InMsg, OutMsg]
	MaxIncomingQueueSize int
	MaxOutgoingQueueSize int
	Reconnect            *defgo.RetryOptions
	OnReconnect          func(ReconnectInfo)
}
type Spec0[InMsg, OutMsg any] struct {
	Path                 string
	Meta                 map[string]any
	Subprotocols         []string
	Builder              func() (defgo.WSPlacement, error)
	Heartbeat            *HeartbeatConfig[InMsg, OutMsg]
	MaxIncomingQueueSize int
	MaxOutgoingQueueSize int
	Reconnect            *defgo.RetryOptions
	OnReconnect          func(ReconnectInfo)
}
type ReconnectInfo struct {
	Attempt       int
	Endpoint      string
	URL           string
	CorrelationID string
	Err           error
}
type WebSocketOp[In, InMsg, OutMsg any] struct {
	name       string
	spec       Spec[In, InMsg, OutMsg]
	template   *defgo.PathTemplate
	compileErr error
}
type WebSocketOp0[InMsg, OutMsg any] struct {
	op *WebSocketOp[defgo.NoBody, InMsg, OutMsg]
}

func DefineWebSocket[In, InMsg, OutMsg any](name string, spec Spec[In, InMsg, OutMsg]) *WebSocketOp[In, InMsg, OutMsg] {
	spec.Meta, spec.Subprotocols = maps.Clone(spec.Meta), slices.Clone(spec.Subprotocols)
	if spec.Heartbeat != nil {
		spec.Heartbeat = new(*spec.Heartbeat)
	}
	if spec.Reconnect != nil {
		spec.Reconnect = normalizeRetry(*spec.Reconnect)
	}
	pt, err := defgo.CompilePathTemplate(spec.Path)
	return &WebSocketOp[In, InMsg, OutMsg]{name: name, spec: spec, template: pt, compileErr: err}
}
func DefineWebSocket0[InMsg, OutMsg any](name string, s Spec0[InMsg, OutMsg]) *WebSocketOp0[InMsg, OutMsg] {
	return &WebSocketOp0[InMsg, OutMsg]{op: DefineWebSocket(name, Spec[defgo.NoBody, InMsg, OutMsg]{
		Path: s.Path, Meta: s.Meta, Subprotocols: s.Subprotocols, Heartbeat: s.Heartbeat, MaxIncomingQueueSize: s.MaxIncomingQueueSize, MaxOutgoingQueueSize: s.MaxOutgoingQueueSize, Reconnect: s.Reconnect, OnReconnect: s.OnReconnect,
		Builder: func(defgo.NoBody) (defgo.WSPlacement, error) {
			if s.Builder == nil {
				return defgo.WSPlacement{}, nil
			}
			return s.Builder()
		},
	})}
}
func (o *WebSocketOp[In, InMsg, OutMsg]) Name() string         { return o.name }
func (o *WebSocketOp[In, InMsg, OutMsg]) Path() string         { return o.spec.Path }
func (o *WebSocketOp[In, InMsg, OutMsg]) Meta() map[string]any { return maps.Clone(o.spec.Meta) }
func (o *WebSocketOp0[InMsg, OutMsg]) Name() string            { return o.op.Name() }
func (o *WebSocketOp0[InMsg, OutMsg]) Path() string            { return o.op.Path() }
func (o *WebSocketOp0[InMsg, OutMsg]) Meta() map[string]any    { return o.op.Meta() }
func (o *WebSocketOp0[InMsg, OutMsg]) Connect(ctx context.Context, c *defgo.Client, opts ...ConnectOption) (*Session[InMsg, OutMsg], error) {
	if o == nil {
		return nil, buildFault("nil websocket operation", nil)
	}
	return o.op.Connect(ctx, c, defgo.NoBody{}, opts...)
}

type connectOptions struct {
	dialer             WSDialer
	headers            http.Header
	subprotocols       []string
	heartbeat          any
	retry              *defgo.RetryOptions
	incoming, outgoing int
	onReconnect        func(ReconnectInfo)
}
type ConnectOption func(*connectOptions)

func WithDialer(d WSDialer) ConnectOption { return func(o *connectOptions) { o.dialer = d } }
func WithSubprotocols(p ...string) ConnectOption {
	p = slices.Clone(p)
	return func(o *connectOptions) { o.subprotocols = slices.Clone(p) }
}
func WithHeaders(h http.Header) ConnectOption {
	h = h.Clone()
	return func(o *connectOptions) { mergeHeaders(o.headers, h) }
}
func WithRetry(r defgo.RetryOptions) ConnectOption {
	policy := normalizeRetry(r)
	return func(o *connectOptions) { o.retry = policy }
}
func WithHeartbeat[InMsg, OutMsg any](h HeartbeatConfig[InMsg, OutMsg]) ConnectOption {
	return func(o *connectOptions) { o.heartbeat = h }
}
func WithMaxIncomingQueueSize(n int) ConnectOption { return func(o *connectOptions) { o.incoming = n } }
func WithMaxOutgoingQueueSize(n int) ConnectOption { return func(o *connectOptions) { o.outgoing = n } }
func WithOnReconnect(fn func(ReconnectInfo)) ConnectOption {
	return func(o *connectOptions) { o.onReconnect = fn }
}

// Reuse the client's normalization so defaults cannot diverge between modules.
func normalizeRetry(r defgo.RetryOptions) *defgo.RetryOptions {
	return defgo.NewClient(defgo.WithRetry(r)).RetryConfig()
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
			return buildFault("empty or duplicate websocket subprotocol", nil)
		}
		for _, r := range p {
			if unicode.IsSpace(r) || unicode.IsControl(r) {
				return buildFault("invalid websocket subprotocol", nil)
			}
		}
		seen[p] = true
	}
	return nil
}
func (o *WebSocketOp[In, InMsg, OutMsg]) Connect(ctx context.Context, c *defgo.Client, in In, opts ...ConnectOption) (result *Session[InMsg, OutMsg], err error) {
	defer recoverFault(&err, defgo.FaultReqBuildFailed)
	if o == nil || c == nil || ctx == nil {
		return nil, buildFault("nil operation, client or context", nil)
	}
	if err = contextFault(ctx); err != nil {
		return nil, err
	}
	if o.compileErr != nil {
		return nil, o.compileErr
	}
	if err = validate(in, defgo.FaultReqInputInvalid); err != nil {
		return nil, err
	}
	p := defgo.WSPlacement{}
	if o.spec.Builder != nil {
		p, err = o.spec.Builder(in)
		if err != nil {
			return nil, buildFault("websocket builder failed", err)
		}
	}
	path, err := o.template.Expand(p.Path)
	if err != nil {
		return nil, err
	}
	cfg := connectOptions{dialer: defaultDialer{c}, headers: c.BaseHeaders(), subprotocols: slices.Clone(o.spec.Subprotocols), retry: c.RetryConfig(), incoming: o.spec.MaxIncomingQueueSize, outgoing: o.spec.MaxOutgoingQueueSize, onReconnect: o.spec.OnReconnect}
	mergeHeaders(cfg.headers, p.Headers)
	if o.spec.Reconnect != nil {
		cfg.retry = o.spec.Reconnect
	}
	if o.spec.Heartbeat != nil {
		cfg.heartbeat = *o.spec.Heartbeat
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if isNil(cfg.dialer) {
		return nil, buildFault("nil websocket dialer", nil)
	}
	if err = validateProtocols(cfg.subprotocols); err != nil {
		return nil, err
	}
	if cfg.incoming < 0 || cfg.outgoing < 0 {
		return nil, buildFault("negative websocket queue size", nil)
	}
	if cfg.incoming == 0 {
		cfg.incoming = 1024
	}
	var heartbeat *HeartbeatConfig[InMsg, OutMsg]
	if cfg.heartbeat != nil {
		h, ok := cfg.heartbeat.(HeartbeatConfig[InMsg, OutMsg])
		if !ok {
			return nil, buildFault("websocket heartbeat type mismatch", nil)
		}
		if err = h.normalize(); err != nil {
			return nil, err
		}
		heartbeat = &h
	}
	correlationID := defgo.NewCorrelationID()
	var s *Session[InMsg, OutMsg]
	var first *activeConn
	err = c.RunOperationChain(ctx, defgo.OperationInfo{Kind: defgo.OperationWS, Name: o.name, Method: "GET", Path: o.spec.Path, Meta: o.Meta(), CorrelationID: correlationID}, func(opCtx context.Context) error {
		if opCtx == nil || s != nil {
			return defgo.NewFault(defgo.FaultExtInterceptorFailed, "invalid operation interceptor continuation", nil)
		}
		sessionCtx, cancel := context.WithCancel(opCtx)
		s = &Session[InMsg, OutMsg]{ctx: sessionCtx, cancel: cancel, client: c, options: cfg, heartbeat: heartbeat, incoming: make(chan incomingMessage[InMsg], cfg.incoming), notify: make(chan struct{}, 1), done: make(chan struct{}), request: &defgo.WSRequest{Path: path, Query: p.Query.Clone(), Headers: cfg.headers.Clone(), Subprotocols: slices.Clone(cfg.subprotocols), CorrelationID: correlationID, Meta: o.Meta()}}
		var e error
		first, e = s.open(nil)
		return e
	})
	if err == nil && (s == nil || first == nil) {
		err = defgo.NewFault(defgo.FaultExtInterceptorFailed, "operation interceptor returned without connecting", nil)
	}
	if err == nil {
		err = contextFault(s.ctx)
	}
	if err != nil {
		if s != nil {
			s.cancel()
		}
		if first != nil {
			_ = first.conn.CloseNow()
			first.finish(nil)
		}
		return nil, err
	}
	s.active, s.ready, s.info = first, true, first.info
	go s.loop(first)
	return s, nil
}

func buildFault(message string, err error) *defgo.Fault {
	return defgo.NewFault(defgo.FaultReqBuildFailed, message, err)
}
func recoverFault(err *error, code defgo.FaultCode) {
	if p := recover(); p != nil {
		*err = defgo.NewFault(code, fmt.Sprint(p), nil)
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
func validate(v any, code defgo.FaultCode) (err error) {
	defer recoverFault(&err, code)
	if validator, ok := v.(defgo.Validator); ok {
		if err = validator.Validate(); err != nil {
			return defgo.NewFault(code, "websocket validation failed", err)
		}
	}
	return nil
}
func contextFault(ctx context.Context) error {
	if ctx == nil {
		return buildFault("nil context", nil)
	}
	if ctx.Err() == nil {
		return nil
	}
	code := defgo.FaultNetAborted
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		code = defgo.FaultNetTimeout
	}
	return defgo.NewFault(code, "websocket context ended", ctx.Err())
}
func networkFault(ctx context.Context, err error) error {
	if e := contextFault(ctx); e != nil {
		return e
	}
	if defgo.CodeOf(err) != "" {
		return err
	}
	code := defgo.FaultNetUnreachable
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
		code = defgo.FaultNetTimeout
	}
	return defgo.NewFault(code, "websocket transport failed", err)
}

var errCleanClose = errors.New("websocket closed normally")

func connectionFault(err error) error {
	if websocket.CloseStatus(err) == websocket.StatusNormalClosure || errors.Is(err, errCleanClose) {
		return errCleanClose
	}
	if defgo.CodeOf(err) != "" {
		return err
	}
	return defgo.NewFault(defgo.FaultNetUnreachable, "websocket connection lost", err)
}
func pickCode(err error, policy *defgo.RetryOptions, status int) balancer.PickFaultCode {
	switch defgo.CodeOf(err) {
	case defgo.FaultNetUnreachable:
		if code := websocket.CloseStatus(err); code == websocket.StatusServiceRestart || code == websocket.StatusTryAgainLater {
			return balancer.PickFaultUnavailable
		}
		return balancer.PickFaultUnreachable
	case defgo.FaultNetTimeout:
		return balancer.PickFaultTimeout
	case defgo.FaultHTTPStatus:
		if policy != nil && slices.Contains(policy.StatusCodes, status) {
			return balancer.PickFaultUnavailable
		}
		if status >= 500 {
			return balancer.PickFaultHTTP
		}
	}
	return balancer.PickFaultOK
}

type activeConn struct {
	conn     WSConn
	info     defgo.WSConnectionInfo
	ctx      context.Context
	cancel   context.CancelCauseFunc
	writeMu  sync.Mutex
	doneOnce sync.Once
	done     func(balancer.DoneInfo)
	started  time.Time
	status   int
	policy   *defgo.RetryOptions
}

func (p *activeConn) write(ctx context.Context, f frame) (err error) {
	defer recoverFault(&err, defgo.FaultNetUnreachable)
	return p.conn.Write(ctx, f.typ, f.data)
}
func (p *activeConn) finish(err error) {
	p.doneOnce.Do(func() {
		if p.done != nil {
			p.done(balancer.DoneInfo{Attempted: true, Code: pickCode(err, p.policy, p.status), Status: p.status, Duration: time.Since(p.started), Err: err})
		}
	})
}
func (s *Session[InMsg, OutMsg]) attempt() (physical *activeConn, err error) {
	if err = contextFault(s.ctx); err != nil {
		return nil, err
	}
	s.totalAttempt++
	req := s.request.Clone()
	req.Attempt = s.totalAttempt
	pick, _, err := s.client.PickEndpoint(req.Meta, "GET", req.Path, req.Attempt)
	if err != nil {
		return nil, err
	}
	req.BaseEndpoint = pick.Endpoint
	started := time.Now()
	dialCtx := s.ctx
	cancel := func() {}
	if s.options.retry != nil && s.options.retry.AttemptTimeout > 0 {
		dialCtx, cancel = context.WithTimeout(s.ctx, s.options.retry.AttemptTimeout)
	}
	defer cancel()
	status := 0
	attempted := false
	var opened WSConn
	var info *defgo.WSConnectionInfo
	meta := defgo.ResponseMeta{Endpoint: pick.Endpoint, Attempt: req.Attempt, CorrelationID: req.CorrelationID}
	defer func() {
		if p := recover(); p != nil {
			err = defgo.NewFault(defgo.FaultExtInterceptorFailed, fmt.Sprint(p), nil)
		}
		if e := contextFault(dialCtx); e != nil {
			err = e
		}
		if err != nil && defgo.CodeOf(err) == "" {
			err = defgo.NewFault(defgo.FaultExtInterceptorFailed, "websocket interceptor failed", err)
		}
		if f, ok := defgo.AsFault(err); ok {
			if f.Status != 0 {
				status, meta.Status, meta.Headers = f.Status, f.Status, f.Headers.Clone()
			}
			f.WithMeta(meta)
		}
		d := balancer.DoneInfo{Attempted: attempted, Code: pickCode(err, s.options.retry, status), Status: status, Duration: time.Since(started), Err: err}
		if s.ctx.Err() != nil {
			d.Code = balancer.PickFaultOK
		}
		if err == nil {
			d.Code = balancer.PickFaultOK
		}
		if pick.End != nil {
			pick.End(d)
		}
		if err != nil {
			if !isNil(opened) {
				_ = opened.CloseNow()
			}
			if info != nil {
				if conn, ok := info.Conn.(WSConn); ok && !isNil(conn) {
					_ = conn.CloseNow()
				}
			}
			if pick.Done != nil {
				pick.Done(d)
			}
			if physical != nil {
				physical.cancel(err)
			}
			physical = nil
		}
	}()
	if pick.Start != nil {
		pick.Start()
	}
	var called atomic.Bool
	next := defgo.WSNext(func(ctx context.Context, r *defgo.WSRequest) (*defgo.WSConnectionInfo, error) {
		if ctx == nil || r == nil || !called.CompareAndSwap(false, true) {
			return nil, defgo.NewFault(defgo.FaultExtInterceptorFailed, "invalid websocket interceptor continuation", nil)
		}
		if err := validateProtocols(r.Subprotocols); err != nil {
			return nil, err
		}
		u, err := s.client.ResolveEndpointURL(r.BaseEndpoint, r.Path, r.Query, true)
		if err != nil {
			return nil, err
		}
		meta.URL, meta.Endpoint = u.String(), r.BaseEndpoint
		opts := DialOptions{Headers: r.Headers.Clone(), Subprotocols: slices.Clone(r.Subprotocols)}
		if rt := s.client.HTTPTransport(); rt != nil {
			opts.HTTPClient = &http.Client{Transport: rt}
		}
		attempted = true
		resp, err := s.options.dialer.Dial(ctx, u.String(), opts)
		opened, status = resp.Conn, resp.Status
		meta.Status, meta.Headers = status, resp.Headers.Clone()
		if err != nil {
			if status >= 400 {
				return nil, defgo.NewFault(defgo.FaultHTTPStatus, "websocket upgrade rejected", err).WithMeta(meta)
			}
			return nil, networkFault(ctx, err)
		}
		return &defgo.WSConnectionInfo{URL: u.String(), Endpoint: r.BaseEndpoint, Headers: resp.Headers.Clone(), Subprotocol: resp.Subprotocol, Attempt: req.Attempt, CorrelationID: req.CorrelationID, Conn: resp.Conn}, nil
	})
	for _, interceptor := range slices.Backward(s.client.WSInterceptors()) {
		inner := next
		next = func(ctx context.Context, r *defgo.WSRequest) (*defgo.WSConnectionInfo, error) {
			return interceptor(ctx, r, inner)
		}
	}
	info, err = next(dialCtx, req)
	if err != nil {
		return nil, err
	}
	if info == nil || isNil(info.Conn) {
		return nil, defgo.NewFault(defgo.FaultExtInterceptorFailed, "websocket interceptor returned nil connection", nil)
	}
	conn, ok := info.Conn.(WSConn)
	if !ok || isNil(conn) {
		return nil, defgo.NewFault(defgo.FaultExtInterceptorFailed, "websocket interceptor returned invalid connection", nil)
	}
	connCtx, connCancel := context.WithCancelCause(s.ctx)
	snapshot := *info
	snapshot.Headers = info.Headers.Clone()
	return &activeConn{conn: conn, info: snapshot, ctx: connCtx, cancel: connCancel, done: pick.Done, started: started, status: status, policy: s.options.retry}, nil
}
func (s *Session[InMsg, OutMsg]) open(cause error) (*activeConn, error) {
	retries := 0
	for {
		if cause != nil {
			if err := s.retry(cause, retries); err != nil {
				return nil, err
			}
			retries++
		}
		conn, err := s.attempt()
		if err == nil {
			return conn, nil
		}
		cause = err
	}
}
func (s *Session[InMsg, OutMsg]) retry(cause error, retries int) (err error) {
	if err = contextFault(s.ctx); err != nil {
		return err
	}
	policy := s.options.retry
	if policy == nil || policy.NoRetries || retries >= policy.MaxRetries {
		return cause
	}
	code := defgo.CodeOf(cause)
	rc := defgo.RetryContext{Kind: defgo.OperationWS, Method: "GET", Attempt: retries + 1, Cause: cause, Retryable: code == defgo.FaultNetUnreachable || code == defgo.FaultNetTimeout}
	if f, ok := defgo.AsFault(cause); ok {
		rc.Endpoint, rc.Status, rc.Headers = f.Endpoint, f.Status, f.Headers.Clone()
	}
	if code == defgo.FaultHTTPStatus {
		rc.Retryable = slices.Contains(policy.StatusCodes, rc.Status)
	}
	delay := defgo.BackoffDelay(retries, policy.BaseDelay, policy.MaxDelay, policy.Factor, policy.Jitter, nil)
	if !policy.IgnoreRetryAfter && (rc.Status == 429 || rc.Status == 503) {
		var exceeds bool
		rc.RetryAfter, rc.HasRetryAfter, exceeds = defgo.ParseRetryAfter(rc.Headers.Get("Retry-After"), time.Now(), policy.MaxRetryAfter, policy.Jitter, nil)
		if exceeds {
			return cause
		}
		if rc.HasRetryAfter {
			delay = rc.RetryAfter
		}
	}
	if policy.ShouldRetry != nil {
		defer recoverFault(&err, defgo.FaultExtHookFailed)
		rc.Retryable, err = policy.ShouldRetry(rc)
		if err != nil {
			return defgo.NewFault(defgo.FaultExtHookFailed, "websocket retry hook failed", err)
		}
	}
	if !rc.Retryable {
		return cause
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-s.ctx.Done():
		return contextFault(s.ctx)
	case <-timer.C:
		return nil
	}
}
