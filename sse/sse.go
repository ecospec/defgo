// Package sse provides typed, dependency-free Server-Sent Event streams.
package sse

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
)

type InvalidEvent struct {
	Reason          string
	ID, Event, Data string
	Cause           error
}

type EventMux[Event any] struct {
	handlers map[string]func(RawEvent, jsonv2.Options) (Event, string, error)
	fallback func(RawEvent) (Event, error)
}

func NewEventMux[Event any]() *EventMux[Event] { return &EventMux[Event]{} }
func eventName(name string) string {
	if name == "" {
		return "message"
	}
	return name
}
func (m *EventMux[Event]) OnJSON[Payload any](name string, mapFn func(Payload) Event) *EventMux[Event] {
	if m.handlers == nil {
		m.handlers = make(map[string]func(RawEvent, jsonv2.Options) (Event, string, error))
	}
	m.handlers[eventName(name)] = func(raw RawEvent, opts jsonv2.Options) (out Event, reason string, err error) {
		var payload Payload
		if err = jsonv2.Unmarshal([]byte(raw.Data), &payload, opts); err != nil {
			return out, "decode-failed", err
		}
		if err = validate(&payload, payload); err != nil {
			return out, "validation-failed", err
		}
		return mapFn(payload), "", nil
	}
	return m
}
func (m *EventMux[Event]) OnText(name string, mapFn func(string) Event) *EventMux[Event] {
	if m.handlers == nil {
		m.handlers = make(map[string]func(RawEvent, jsonv2.Options) (Event, string, error))
	}
	m.handlers[eventName(name)] = func(raw RawEvent, _ jsonv2.Options) (Event, string, error) { return mapFn(raw.Data), "", nil }
	return m
}
func (m *EventMux[Event]) OnDefault(fn func(RawEvent) (Event, error)) *EventMux[Event] {
	m.fallback = fn
	return m
}
func (m *EventMux[Event]) decode(raw RawEvent, opts jsonv2.Options) (out Event, reason string, err error) {
	if fn := m.handlers[raw.Event]; fn != nil {
		return fn(raw, opts)
	}
	if m.fallback != nil {
		out, err = m.fallback(raw)
		if err != nil {
			reason = "decode-failed"
		}
		return
	}
	return out, "unhandled-event", nil
}
func validate(pointer, value any) error {
	if v, ok := pointer.(defgo.Validator); ok {
		return v.Validate()
	}
	if v, ok := value.(defgo.Validator); ok {
		return v.Validate()
	}
	return nil
}

type QuerySpec[In, Event, Err any] struct {
	Path          string
	Meta          map[string]any
	MaxBufferSize int
	Builder       func(In) (defgo.QueryPlacement, error)
	Events        *EventMux[Event]
}
type BodySpec[In, Event, Err any] struct {
	Path          string
	Meta          map[string]any
	MaxBufferSize int
	Builder       func(In) (defgo.BodyPlacement, error)
	Events        *EventMux[Event]
}
type Spec[In, Event, Err any] struct {
	Method, Path  string
	Meta          map[string]any
	MaxBufferSize int
	Builder       func(In) (defgo.BodyPlacement, error)
	Events        *EventMux[Event]
}
type QuerySpec0[Event, Err any] struct {
	Path          string
	Meta          map[string]any
	MaxBufferSize int
	Builder       func() (defgo.QueryPlacement, error)
	Events        *EventMux[Event]
}
type BodySpec0[Event, Err any] struct {
	Path          string
	Meta          map[string]any
	MaxBufferSize int
	Builder       func() (defgo.BodyPlacement, error)
	Events        *EventMux[Event]
}
type Spec0[Event, Err any] struct {
	Method, Path  string
	Meta          map[string]any
	MaxBufferSize int
	Builder       func() (defgo.BodyPlacement, error)
	Events        *EventMux[Event]
}
type EventStreamOp[In, Event, Err any] struct {
	_                  [0]func()
	_                  [0]*In
	_                  [0]*Event
	_                  [0]*Err
	_                  struct{}
	name, method, path string
	meta               map[string]any
	maxBufferSize      int
	template           *defgo.PathTemplate
	compileErr         error
	builder            func(In) (defgo.BodyPlacement, error)
	events             *EventMux[Event]
}
type EventStreamOp0[Event, Err any] struct {
	_  [0]func()
	_  [0]*Event
	_  [0]*Err
	_  struct{}
	op *EventStreamOp[defgo.NoBody, Event, Err]
}

func DefineEventStream[In, Event, Err any](name string, spec Spec[In, Event, Err]) *EventStreamOp[In, Event, Err] {
	pt, err := defgo.CompilePathTemplate(spec.Path)
	return &EventStreamOp[In, Event, Err]{name: name, method: strings.ToUpper(spec.Method), path: spec.Path, meta: maps.Clone(spec.Meta), maxBufferSize: spec.MaxBufferSize, template: pt, compileErr: err, builder: spec.Builder, events: spec.Events}
}
func GET[In, Event, Err any](name string, spec QuerySpec[In, Event, Err]) *EventStreamOp[In, Event, Err] {
	return DefineEventStream(name, Spec[In, Event, Err]{Method: "GET", Path: spec.Path, Meta: spec.Meta, MaxBufferSize: spec.MaxBufferSize, Events: spec.Events, Builder: func(in In) (defgo.BodyPlacement, error) {
		if spec.Builder == nil {
			return defgo.BodyPlacement{}, nil
		}
		p, err := spec.Builder(in)
		return defgo.BodyPlacement{Path: p.Path, Query: p.Query, Headers: p.Headers}, err
	}})
}
func POST[In, Event, Err any](name string, spec BodySpec[In, Event, Err]) *EventStreamOp[In, Event, Err] {
	return DefineEventStream(name, Spec[In, Event, Err]{Method: "POST", Path: spec.Path, Meta: spec.Meta, MaxBufferSize: spec.MaxBufferSize, Events: spec.Events, Builder: spec.Builder})
}
func GET0[Event, Err any](name string, spec QuerySpec0[Event, Err]) *EventStreamOp0[Event, Err] {
	return &EventStreamOp0[Event, Err]{op: GET(name, QuerySpec[defgo.NoBody, Event, Err]{Path: spec.Path, Meta: spec.Meta, MaxBufferSize: spec.MaxBufferSize, Events: spec.Events, Builder: func(defgo.NoBody) (defgo.QueryPlacement, error) {
		if spec.Builder == nil {
			return defgo.QueryPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func POST0[Event, Err any](name string, spec BodySpec0[Event, Err]) *EventStreamOp0[Event, Err] {
	return DefineEventStream0(name, Spec0[Event, Err]{Method: "POST", Path: spec.Path, Meta: spec.Meta, MaxBufferSize: spec.MaxBufferSize, Events: spec.Events, Builder: spec.Builder})
}
func DefineEventStream0[Event, Err any](name string, spec Spec0[Event, Err]) *EventStreamOp0[Event, Err] {
	return &EventStreamOp0[Event, Err]{op: DefineEventStream(name, Spec[defgo.NoBody, Event, Err]{Method: spec.Method, Path: spec.Path, Meta: spec.Meta, MaxBufferSize: spec.MaxBufferSize, Events: spec.Events, Builder: func(defgo.NoBody) (defgo.BodyPlacement, error) {
		if spec.Builder == nil {
			return defgo.BodyPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func (op *EventStreamOp[In, Event, Err]) Name() string         { return op.name }
func (op *EventStreamOp[In, Event, Err]) Method() string       { return op.method }
func (op *EventStreamOp[In, Event, Err]) Path() string         { return op.path }
func (op *EventStreamOp[In, Event, Err]) Meta() map[string]any { return maps.Clone(op.meta) }
func (op *EventStreamOp[In, Event, Err]) AsStatusError(err error) (*defgo.StatusFault[Err], bool) {
	return defgo.AsStatus[Err](err)
}
func (op *EventStreamOp0[Event, Err]) Name() string         { return op.op.Name() }
func (op *EventStreamOp0[Event, Err]) Method() string       { return op.op.Method() }
func (op *EventStreamOp0[Event, Err]) Path() string         { return op.op.Path() }
func (op *EventStreamOp0[Event, Err]) Meta() map[string]any { return op.op.Meta() }
func (op *EventStreamOp0[Event, Err]) AsStatusError(err error) (*defgo.StatusFault[Err], bool) {
	return defgo.AsStatus[Err](err)
}

type openOptions struct {
	transport     http.RoundTripper
	meta          *defgo.ResponseMeta
	invalid       func(InvalidEvent)
	lastID        string
	maxBufferSize int
	retry         *defgo.RetryOptions
	headers       http.Header
}
type OpenOption func(*openOptions)

type clientTransportAdapter struct{ rt http.RoundTripper }

// WithClientTransport overrides the transport for SSE operations on this client.
func WithClientTransport(rt http.RoundTripper) defgo.ClientOption {
	if rt == nil {
		return func(*defgo.Client) {}
	}
	return defgo.WithAdapter(clientTransportAdapter{rt: rt})
}

// WithTransport overrides the transport for a stream, including its reconnects.
func WithTransport(rt http.RoundTripper) OpenOption {
	return func(o *openOptions) {
		if rt != nil {
			o.transport = rt
		}
	}
}

func WithResponseMeta(dst *defgo.ResponseMeta) OpenOption {
	return func(o *openOptions) { o.meta = dst }
}
func WithOnInvalidEvent(fn func(InvalidEvent)) OpenOption {
	return func(o *openOptions) { o.invalid = fn }
}
func WithLastEventID(id string) OpenOption  { return func(o *openOptions) { o.lastID = id } }
func WithMaxBufferSize(size int) OpenOption { return func(o *openOptions) { o.maxBufferSize = size } }
func WithRetry(opts defgo.RetryOptions) OpenOption {
	// Reuse the root policy normalization, including method defaults and defensive copies.
	policy := defgo.NewClient(defgo.WithRetry(opts)).RetryConfig()
	return func(o *openOptions) { o.retry = policy }
}
func WithHeaders(h http.Header) OpenOption {
	h = h.Clone()
	return func(o *openOptions) { mergeHeaders(o.headers, h) }
}
func mergeHeaders(dst, src http.Header) {
	for k, v := range src {
		dst[http.CanonicalHeaderKey(k)] = slices.Clone(v)
	}
}
func buildFault(message string, cause error) error {
	return defgo.NewFault(defgo.FaultReqBuildFailed, message, cause)
}
func contextFault(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	code := defgo.FaultNetAborted
	if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		code = defgo.FaultNetTimeout
	}
	return defgo.NewFault(code, "SSE context ended", context.Cause(ctx))
}

func Open[In, Event, Err any](ctx context.Context, client *defgo.Client, op *EventStreamOp[In, Event, Err], in In, opts ...OpenOption) (*Stream[Event], error) {
	return op.Open(ctx, client, in, opts...)
}
func Open0[Event, Err any](ctx context.Context, client *defgo.Client, op *EventStreamOp0[Event, Err], opts ...OpenOption) (*Stream[Event], error) {
	return op.Open(ctx, client, opts...)
}

// Bind captures a client and defaults; per-call options take precedence.
func Bind[In, Event, Err any](client *defgo.Client, op *EventStreamOp[In, Event, Err], defaults ...OpenOption) func(context.Context, In, ...OpenOption) (*Stream[Event], error) {
	defaults = slices.Clone(defaults)
	return func(ctx context.Context, in In, opts ...OpenOption) (*Stream[Event], error) {
		return op.Open(ctx, client, in, slices.Concat(defaults, opts)...)
	}
}

// Bind0 captures a client and defaults for an operation without input.
func Bind0[Event, Err any](client *defgo.Client, op *EventStreamOp0[Event, Err], defaults ...OpenOption) func(context.Context, ...OpenOption) (*Stream[Event], error) {
	defaults = slices.Clone(defaults)
	return func(ctx context.Context, opts ...OpenOption) (*Stream[Event], error) {
		return op.Open(ctx, client, slices.Concat(defaults, opts)...)
	}
}

func (op *EventStreamOp[In, Event, Err]) Open(ctx context.Context, client *defgo.Client, in In, opts ...OpenOption) (*Stream[Event], error) {
	s, _, err := op.OpenMeta(ctx, client, in, opts...)
	return s, err
}
func (op *EventStreamOp0[Event, Err]) Open(ctx context.Context, client *defgo.Client, opts ...OpenOption) (*Stream[Event], error) {
	s, _, err := op.OpenMeta(ctx, client, opts...)
	return s, err
}
func (op *EventStreamOp0[Event, Err]) OpenMeta(ctx context.Context, client *defgo.Client, opts ...OpenOption) (*Stream[Event], defgo.ResponseMeta, error) {
	if op == nil {
		return nil, defgo.ResponseMeta{}, buildFault("nil operation", nil)
	}
	return op.op.OpenMeta(ctx, client, defgo.NoBody{}, opts...)
}

func (op *EventStreamOp[In, Event, Err]) OpenMeta(ctx context.Context, client *defgo.Client, in In, opts ...OpenOption) (stream *Stream[Event], meta defgo.ResponseMeta, err error) {
	if op == nil || client == nil || ctx == nil {
		return nil, meta, buildFault("nil operation, client or context", nil)
	}
	if op.events == nil {
		return nil, meta, buildFault("nil event mux", nil)
	}
	if op.compileErr != nil {
		return nil, meta, op.compileErr
	}
	o := openOptions{headers: make(http.Header), maxBufferSize: op.maxBufferSize}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.transport == nil {
		if adapter, ok := defgo.AdapterOf[clientTransportAdapter](client); ok {
			o.transport = adapter.rt
		}
	}
	if o.transport == nil {
		o.transport = client.HTTPTransport()
	}
	if o.transport == nil {
		o.transport = http.DefaultTransport
	}
	info := defgo.OperationInfo{Kind: defgo.OperationSSE, Name: op.name, Method: op.method, Path: op.path, Meta: op.Meta(), CorrelationID: defgo.NewCorrelationID()}
	meta.CorrelationID = info.CorrelationID
	defer func() {
		if ctx.Err() != nil {
			err = contextFault(ctx)
		}
		if err != nil && stream != nil {
			stream.Close()
			stream = nil
		}
		if o.meta != nil {
			*o.meta = meta
		}
		if f, ok := defgo.AsFault(err); ok {
			f.WithMeta(meta)
		}
	}()
	called := false
	err = client.RunOperationChain(ctx, info, func(parent context.Context) error {
		if called {
			return buildFault("operation continuation called more than once", nil)
		}
		called = true
		if parent == nil {
			return buildFault("nil operation context", nil)
		}
		if err := contextFault(parent); err != nil {
			return err
		}
		if err := validate(&in, in); err != nil {
			return defgo.NewFault(defgo.FaultReqInputInvalid, "input validation failed", err)
		}
		p := defgo.BodyPlacement{}
		if op.builder != nil {
			var err error
			p, err = op.builder(in)
			if err != nil {
				return buildFault("SSE builder failed", err)
			}
		}
		if (op.method == "GET" || op.method == "HEAD") && p.Body != nil {
			return buildFault("GET and HEAD cannot have a body", nil)
		}
		path, err := op.template.Expand(p.Path)
		if err != nil {
			return err
		}
		prepared, err := prepareBody(p.Body, client.JSONOptions())
		if err != nil {
			return err
		}
		headers := client.BaseHeaders()
		mergeHeaders(headers, p.Headers)
		mergeHeaders(headers, o.headers)
		if headers.Get("Content-Type") == "" && prepared.contentType != "" {
			headers.Set("Content-Type", prepared.contentType)
		}
		body := p.Body
		if _, ok := body.(defgo.MultipartBody); ok {
			body = defgo.Bytes(prepared.data)
		}
		policy := client.RetryConfig()
		if o.retry != nil {
			policy = o.retry
		}
		engine := &dialer[Err]{client: client, transport: o.transport, policy: policy, replayable: prepared.stream == nil, max: o.maxBufferSize, request: &defgo.SSERequest{Method: op.method, Path: path, Query: p.Query.Clone(), Headers: headers, Body: body, CorrelationID: info.CorrelationID, Meta: op.Meta()}}
		if engine.eligible() {
			client.RetryBudget().RecordRequest()
		}
		streamCtx, cancel := context.WithCancel(parent)
		stream = &Stream[Event]{ctx: streamCtx, cancel: cancel, lastID: o.lastID, mux: op.events, jsonOpts: client.JSONOptions(), invalid: o.invalid}
		stream.reconnect = engine.dialWithRetry
		stream.retry = engine.waitRetry
		conn, openedMeta, err := engine.dialWithRetry(streamCtx, o.lastID, 0)
		meta = openedMeta
		if err != nil {
			return err
		}
		if !stream.install(conn, meta) {
			return contextFault(streamCtx)
		}
		opened := stream
		stop := context.AfterFunc(streamCtx, func() { opened.Close() })
		stream.mu.Lock()
		stream.stop = stop
		closed := stream.closed
		stream.mu.Unlock()
		if closed {
			stop()
		}
		return nil
	})
	if err == nil && stream == nil {
		err = buildFault("operation interceptor did not open a stream", nil)
	}
	return
}

type preparedBody struct {
	data        []byte
	stream      io.ReadCloser
	contentType string
	length      int64
}

func prepareBody(body any, opts jsonv2.Options) (p preparedBody, err error) {
	switch v := body.(type) {
	case nil, defgo.NoBody:
	case defgo.Text:
		p.data, p.contentType = []byte(v), "text/plain; charset=utf-8"
	case string:
		p.data, p.contentType = []byte(v), "text/plain; charset=utf-8"
	case defgo.Bytes:
		p.data, p.contentType = []byte(v), "application/octet-stream"
	case []byte:
		p.data, p.contentType = v, "application/octet-stream"
	case url.Values:
		p.data, p.contentType = []byte(v.Encode()), "application/x-www-form-urlencoded"
	case defgo.StreamBody:
		if v.Reader == nil {
			return p, buildFault("nil stream reader", nil)
		}
		p.stream, p.contentType, p.length = v.Reader, v.ContentType, v.ContentLength
		return p, nil
	case defgo.MultipartBody:
		if v.Build == nil {
			return p, buildFault("nil multipart builder", nil)
		}
		var buf bytes.Buffer
		w := multipart.NewWriter(&buf)
		if err = v.Build(w); err != nil {
			return p, buildFault("multipart build failed", err)
		}
		if err = w.Close(); err != nil {
			return p, buildFault("multipart close failed", err)
		}
		p.data, p.contentType = buf.Bytes(), w.FormDataContentType()
	default:
		if err = validate(nil, body); err != nil {
			return p, defgo.NewFault(defgo.FaultReqInputInvalid, "body validation failed", err)
		}
		if p.data, err = jsonv2.Marshal(body, opts); err != nil {
			return p, buildFault("JSON encoding failed", err)
		}
		p.contentType = "application/json"
	}
	p.length = int64(len(p.data))
	return p, nil
}

type connection struct {
	body      io.ReadCloser
	reader    *Reader
	finish    func(balancer.DoneInfo)
	cancel    context.CancelCauseFunc
	once      sync.Once
	err       error
	status    int
	attempted bool
}

func (c *connection) close(code balancer.PickFaultCode, cause error) error {
	c.once.Do(func() {
		c.cancel(context.Canceled)
		c.err = c.body.Close()
		if c.finish != nil {
			c.finish(balancer.DoneInfo{Attempted: c.attempted, Status: c.status, Code: code, Err: cause})
		}
	})
	return c.err
}

type dialer[Err any] struct {
	client       *defgo.Client
	transport    http.RoundTripper
	request      *defgo.SSERequest
	policy       *defgo.RetryOptions
	replayable   bool
	max, attempt int
}

func (d *dialer[Err]) eligible() bool {
	return d.policy != nil && !d.policy.NoRetries && d.policy.MaxRetries > 0 && d.replayable && slices.Contains(d.policy.Methods, d.request.Method)
}
func (d *dialer[Err]) dialWithRetry(ctx context.Context, id string, retries int) (*connection, defgo.ResponseMeta, error) {
	for {
		conn, meta, err := d.dialOnce(ctx, id)
		if err == nil {
			return conn, meta, nil
		}
		yes, retryErr := d.waitRetry(ctx, meta, err, retries, 0, false)
		if retryErr != nil {
			return nil, meta, retryErr
		}
		if !yes {
			return nil, meta, err
		}
		retries++
	}
}
func (d *dialer[Err]) waitRetry(ctx context.Context, meta defgo.ResponseMeta, cause error, retries int, serverDelay time.Duration, hasDelay bool) (yes bool, err error) {
	defer func() {
		if p := recover(); p != nil {
			yes = false
			err = defgo.NewFault(defgo.FaultExtHookFailed, fmt.Sprint(p), nil)
		}
	}()
	if ctx.Err() != nil {
		return false, contextFault(ctx)
	}
	if !d.eligible() || retries >= d.policy.MaxRetries {
		return false, nil
	}
	p := d.policy
	code := defgo.CodeOf(cause)
	retryable := code == defgo.FaultNetUnreachable || code == defgo.FaultNetTimeout || code == defgo.FaultNetBodyIncomplete || ((code == defgo.FaultHTTPStatus || code == defgo.FaultResMediaTypeInvalid) && slices.Contains(p.StatusCodes, meta.Status))
	rc := defgo.RetryContext{Kind: defgo.OperationSSE, Attempt: retries + 1, Cause: cause, Retryable: retryable, Method: d.request.Method, Endpoint: meta.Endpoint, Status: meta.Status, Headers: meta.Headers.Clone()}
	delay := defgo.BackoffDelay(retries, p.BaseDelay, p.MaxDelay, p.Factor, p.Jitter, nil)
	if hasDelay {
		delay = serverDelay
	}
	if !hasDelay && !p.IgnoreRetryAfter && (meta.Status == 429 || meta.Status == 503) {
		var exceeds bool
		rc.RetryAfter, rc.HasRetryAfter, exceeds = defgo.ParseRetryAfter(meta.Headers.Get("Retry-After"), time.Now(), p.MaxRetryAfter, p.Jitter, nil)
		if exceeds {
			return false, nil
		}
		if rc.HasRetryAfter {
			delay = rc.RetryAfter
		}
	}
	if p.ShouldRetry != nil {
		retryable, err = p.ShouldRetry(rc)
		if err != nil {
			return false, defgo.NewFault(defgo.FaultExtHookFailed, "retry hook failed", err)
		}
	}
	if !retryable {
		return false, nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, contextFault(ctx)
	case <-timer.C:
	}
	return d.client.RetryBudget().AllowRetry(), nil
}

func (d *dialer[Err]) dialOnce(parent context.Context, id string) (conn *connection, meta defgo.ResponseMeta, err error) {
	d.attempt++
	meta = defgo.ResponseMeta{Attempt: d.attempt, CorrelationID: d.request.CorrelationID}
	if err = contextFault(parent); err != nil {
		return
	}
	pick, _, err := d.client.PickEndpoint(d.request.Meta, d.request.Method, d.request.Path, d.attempt)
	if err != nil {
		return nil, meta, err
	}
	meta.Endpoint = pick.Endpoint
	ctx, cancel := context.WithCancelCause(parent)
	var timer *time.Timer
	var timeoutDone chan struct{}
	if d.policy != nil && d.policy.AttemptTimeout > 0 {
		timeoutDone = make(chan struct{})
		timer = time.AfterFunc(d.policy.AttemptTimeout, func() { cancel(context.DeadlineExceeded); close(timeoutDone) })
	}
	started := time.Now()
	attempted := false
	var received *defgo.SSEOpenInfo
	var transportBody io.ReadCloser
	defer func() {
		if timer != nil && !timer.Stop() {
			<-timeoutDone
		}
		if p := recover(); p != nil {
			err = defgo.NewFault(defgo.FaultExtInterceptorFailed, fmt.Sprint(p), nil)
		}
		if ctx.Err() != nil {
			err = contextFault(ctx)
		}
		report := balancer.DoneInfo{Attempted: attempted, Status: meta.Status, Code: balancer.ClassifyHTTPStatus(meta.Status), Duration: time.Since(started), Err: err}
		switch defgo.CodeOf(err) {
		case defgo.FaultNetUnreachable, defgo.FaultNetBodyIncomplete:
			report.Code = balancer.PickFaultUnreachable
		case defgo.FaultNetTimeout:
			report.Code = balancer.PickFaultTimeout
		case defgo.FaultExtInterceptorFailed, defgo.FaultReqBuildFailed, defgo.FaultReqInputInvalid:
			report.Attempted = false
			report.Code = balancer.PickFaultOK
		}
		if parent.Err() != nil {
			report.Code = balancer.PickFaultOK
		}
		if pick.End != nil {
			pick.End(report)
		}
		if err != nil {
			cancel(context.Canceled)
			if received != nil && received.Body != nil {
				received.Body.Close()
			} else if transportBody != nil {
				transportBody.Close()
			}
			if pick.Done != nil {
				pick.Done(report)
			}
			conn = nil
			if f, ok := defgo.AsFault(err); ok {
				f.WithMeta(meta)
			}
		}
	}()
	req := d.request.Clone()
	req.BaseEndpoint, req.Attempt, req.LastEventID = pick.Endpoint, d.attempt, id
	req.Headers.Set("Accept", "text/event-stream")
	req.Headers.Del("Last-Event-ID")
	if id != "" {
		req.Headers.Set("Last-Event-ID", id)
	}
	next := defgo.SSENext(func(ctx context.Context, req *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
		if ctx == nil || req == nil {
			return nil, buildFault("nil SSE interceptor request or context", nil)
		}
		if attempted {
			return nil, buildFault("SSE continuation called more than once", nil)
		}
		if (req.Method == "GET" || req.Method == "HEAD") && req.Body != nil {
			return nil, buildFault("GET and HEAD cannot have a body", nil)
		}
		u, err := d.client.ResolveEndpointURL(req.BaseEndpoint, req.Path, req.Query, false)
		if err != nil {
			return nil, err
		}
		p, err := prepareBody(req.Body, d.client.JSONOptions())
		if err != nil {
			return nil, err
		}
		var body io.Reader
		if p.stream != nil {
			body = p.stream
			d.replayable = false
		} else if len(p.data) != 0 {
			body = bytes.NewReader(p.data)
		}
		raw, err := http.NewRequestWithContext(ctx, req.Method, u.String(), body)
		if err != nil {
			if p.stream != nil {
				p.stream.Close()
			}
			return nil, buildFault("SSE request build failed", err)
		}
		raw.Header = req.Headers.Clone()
		if raw.Header == nil {
			raw.Header = make(http.Header)
		}
		if raw.Header.Get("Content-Type") == "" && p.contentType != "" {
			raw.Header.Set("Content-Type", p.contentType)
		}
		raw.ContentLength = p.length
		if pick.Start != nil {
			pick.Start()
		}
		attempted = true
		response, err := d.transport.RoundTrip(raw)
		if err != nil {
			if response != nil {
				defgo.DrainAndClose(response.Body, d.client.MaxDrainBytes())
			}
			if ctx.Err() != nil {
				return nil, contextFault(ctx)
			}
			if defgo.CodeOf(err) != "" {
				return nil, err
			}
			code := defgo.FaultNetUnreachable
			if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
				code = defgo.FaultNetTimeout
			}
			return nil, defgo.NewFault(code, "SSE transport failed", err)
		}
		if response == nil {
			return nil, defgo.NewFault(defgo.FaultNetUnreachable, "transport returned nil response", nil)
		}
		if response.Body == nil {
			response.Body = http.NoBody
		}
		transportBody = response.Body
		return &defgo.SSEOpenInfo{Status: response.StatusCode, Headers: response.Header.Clone(), URL: u.String(), Endpoint: req.BaseEndpoint, Attempt: req.Attempt, CorrelationID: req.CorrelationID, Body: response.Body, Raw: response}, nil
	})
	for _, interceptor := range slices.Backward(d.client.SSEInterceptors()) {
		inner := next
		next = func(ctx context.Context, req *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
			return interceptor(ctx, req, inner)
		}
	}
	received, err = next(ctx, req)
	if received != nil {
		meta.Status, meta.Headers, meta.URL = received.Status, received.Headers.Clone(), received.URL
		if received.Endpoint != "" {
			meta.Endpoint = received.Endpoint
		}
	}
	if err != nil {
		if defgo.CodeOf(err) == "" {
			err = defgo.NewFault(defgo.FaultExtInterceptorFailed, "SSE interceptor failed", err)
		}
		return nil, meta, err
	}
	if received == nil {
		return nil, meta, defgo.NewFault(defgo.FaultExtInterceptorFailed, "SSE interceptor returned nil response", nil)
	}
	if received.Body == nil {
		received.Body = http.NoBody
	}
	if received.Status < 200 || received.Status >= 300 {
		var data Err
		err = decodeError(d.client, received, &data)
		if err == nil {
			err = defgo.NewStatusFault(meta, data, nil)
		}
		return nil, meta, err
	}
	media, _, parseErr := mime.ParseMediaType(received.Headers.Get("Content-Type"))
	if parseErr != nil || media != "text/event-stream" {
		defgo.DrainAndClose(received.Body, d.client.MaxDrainBytes())
		received.Body = http.NoBody
		return nil, meta, defgo.NewFault(defgo.FaultResMediaTypeInvalid, "expected text/event-stream", parseErr)
	}
	reader := NewReader(received.Body, d.max)
	reader.lastID, reader.pendingID = id, id
	conn = &connection{body: received.Body, reader: reader, finish: pick.Done, cancel: cancel, status: meta.Status, attempted: attempted}
	return conn, meta, nil
}

func decodeError[Err any](client *defgo.Client, info *defgo.SSEOpenInfo, dst *Err) error {
	body := info.Body
	defer func() { info.Body = http.NoBody }()
	if _, ok := any(dst).(*defgo.NoBody); ok {
		return defgo.DrainAndClose(body, client.MaxDrainBytes())
	}
	_, text := any(dst).(*string)
	_, defText := any(dst).(*defgo.Text)
	_, raw := any(dst).(*[]byte)
	_, defBytes := any(dst).(*defgo.Bytes)
	if !text && !defText && !raw && !defBytes {
		media, _, err := mime.ParseMediaType(info.Headers.Get("Content-Type"))
		if err != nil || (media != "application/json" && !strings.HasSuffix(media, "+json")) {
			defgo.DrainAndClose(body, client.MaxDrainBytes())
			return defgo.NewFault(defgo.FaultResMediaTypeInvalid, "expected a JSON error response", err)
		}
	}
	defer body.Close()
	limited := defgo.NewByteCountReader(body, client.MaxResponseBytes())
	var buf bytes.Buffer
	var chunk [32 * 1024]byte
	for {
		n, err := limited.Read(chunk[:])
		buf.Write(chunk[:n])
		if err != nil {
			if errors.Is(err, defgo.ErrBufferExceeded) {
				return bufferFault()
			}
			if errors.Is(err, io.EOF) {
				break
			}
			return defgo.NewFault(defgo.FaultNetBodyIncomplete, "error response read failed", err)
		}
		if n == 0 {
			return defgo.NewFault(defgo.FaultNetBodyIncomplete, "error response made no progress", io.ErrNoProgress)
		}
	}
	if info.Raw != nil && info.Raw.ContentLength > 0 && int64(buf.Len()) < info.Raw.ContentLength {
		return defgo.NewFault(defgo.FaultNetBodyIncomplete, "truncated error response", io.ErrUnexpectedEOF)
	}
	switch v := any(dst).(type) {
	case *string:
		*v = buf.String()
	case *defgo.Text:
		*v = defgo.Text(buf.String())
	case *[]byte:
		*v = buf.Bytes()
	case *defgo.Bytes:
		*v = defgo.Bytes(buf.Bytes())
	default:
		if err := jsonv2.Unmarshal(buf.Bytes(), dst, client.JSONOptions()); err != nil {
			code := defgo.ClassifyJSONError(err)
			if code == "" {
				code = defgo.FaultResDecodeFailed
			}
			return defgo.NewFault(code, "error response decoding failed", err)
		}
		if err := validate(dst, *dst); err != nil {
			return defgo.NewFault(defgo.FaultResStructMismatch, "error response validation failed", err)
		}
	}
	return nil
}

// Stream has a single event consumer; Close, Meta and LastEventID may be called concurrently.
type Stream[Event any] struct {
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	conn      *connection
	meta      defgo.ResponseMeta
	lastID    string
	closed    bool
	stop      func() bool
	once      sync.Once
	closeErr  error
	consumed  atomic.Bool
	mux       *EventMux[Event]
	jsonOpts  jsonv2.Options
	invalid   func(InvalidEvent)
	reconnect func(context.Context, string, int) (*connection, defgo.ResponseMeta, error)
	retry     func(context.Context, defgo.ResponseMeta, error, int, time.Duration, bool) (bool, error)
}

func (s *Stream[Event]) LastEventID() string { s.mu.Lock(); defer s.mu.Unlock(); return s.lastID }
func (s *Stream[Event]) Meta() defgo.ResponseMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.meta
	m.Headers = m.Headers.Clone()
	return m
}
func (s *Stream[Event]) install(conn *connection, meta defgo.ResponseMeta) bool {
	s.mu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.mu.Unlock()
		conn.close(balancer.PickFaultOK, nil)
		return false
	}
	conn.reader.onID = func(id string) { s.mu.Lock(); s.lastID = id; s.mu.Unlock() }
	s.conn, s.meta = conn, meta
	s.mu.Unlock()
	return true
}
func (s *Stream[Event]) Close() error {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		conn, stop := s.conn, s.stop
		s.mu.Unlock()
		if stop != nil {
			stop()
		}
		s.cancel()
		if conn != nil {
			s.closeErr = conn.close(balancer.PickFaultOK, nil)
		}
	})
	return s.closeErr
}
func (s *Stream[Event]) Events() iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		var zero Event
		if !s.consumed.CompareAndSwap(false, true) {
			yield(zero, buildFault("SSE stream already has a consumer", nil))
			return
		}
		defer s.Close()
		var retryDelay time.Duration
		hasDelay := false
		for {
			if err := contextFault(s.ctx); err != nil {
				yield(zero, err)
				return
			}
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			raw, err := conn.reader.Next()
			s.mu.Lock()
			s.lastID = conn.reader.LastEventID()
			s.mu.Unlock()
			if conn.reader.hasRetry {
				retryDelay, hasDelay = conn.reader.retry, true
			}
			if s.ctx.Err() != nil {
				yield(zero, contextFault(s.ctx))
				return
			}
			if err == nil {
				event, reason, cause := s.mux.decode(raw, s.jsonOpts)
				if reason != "" {
					if s.invalid != nil {
						s.invalid(InvalidEvent{Reason: reason, ID: raw.ID, Event: raw.Event, Data: raw.Data, Cause: cause})
					}
					continue
				}
				if !yield(event, nil) {
					return
				}
				continue
			}
			if errors.Is(err, io.EOF) {
				return
			}
			if defgo.CodeOf(err) == defgo.FaultCapBufferExceeded {
				yield(zero, err)
				return
			}
			conn.close(balancer.PickFaultUnreachable, err)
			fault := defgo.NewFault(defgo.FaultNetBodyIncomplete, "SSE stream interrupted", err).WithMeta(s.Meta())
			yes, retryErr := s.retry(s.ctx, s.Meta(), fault, 0, retryDelay, hasDelay)
			if retryErr != nil {
				yield(zero, retryErr)
				return
			}
			if !yes {
				yield(zero, fault)
				return
			}
			next, meta, openErr := s.reconnect(s.ctx, s.LastEventID(), 1)
			if openErr != nil {
				yield(zero, openErr)
				return
			}
			if !s.install(next, meta) {
				yield(zero, contextFault(s.ctx))
				return
			}
		}
	}
}
