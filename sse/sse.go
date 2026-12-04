// Package sse provides strongly typed Server-Sent Events (SSE) clients with
// multiplexed event decoding, automatic Last-Event-ID reconnection, bounded
// event buffering, and standard defgo.Middleware composition.
package sse

import (
	"bytes"
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

var validatorType = reflect.TypeFor[defgo.Validator]()

func wireBodyTypes() wire.BodyTypes {
	return wire.BodyTypes{
		Stream: reflect.TypeFor[defgo.StreamBody](), Multipart: reflect.TypeFor[defgo.MultipartBody](),
		MakeMultipart: func(build func(*multipart.Writer) error) any { return defgo.MultipartBody{Build: build} },
	}
}

// InvalidEvent describes an SSE frame dropped due to an unhandled event type,
// decode failure, or Validator error.
type InvalidEvent struct {
	Reason, ID, Event, Data string
	Cause                   error
}

// EventMux maps incoming SSE event names to typed decoders producing Event.
type EventMux[Event any] struct {
	fastName string
	fastFn   func([]byte, jsonv2.Options, any) (Event, string, error)
	fastPool *sync.Pool
	handlers map[string]func([]byte, jsonv2.Options, any) (Event, string, error)
	fallback func(RawEvent) (Event, error)
}

// NewEventMux creates an empty EventMux for Event.
func NewEventMux[Event any]() *EventMux[Event] { return &EventMux[Event]{} }

func (m *EventMux[Event]) on(name string, fn func([]byte, jsonv2.Options, any) (Event, string, error), pool *sync.Pool) *EventMux[Event] {
	name = cmp.Or(name, "message")
	if m.handlers == nil {
		m.handlers = make(map[string]func([]byte, jsonv2.Options, any) (Event, string, error))
		m.fastName, m.fastFn, m.fastPool = name, fn, pool
	} else if name == m.fastName {
		m.fastFn, m.fastPool = fn, pool
	}
	m.handlers[name] = fn
	return m
}

// OnJSON registers a JSON decoder and Validator check for SSE event name.
// Empty name matches the default SSE "message" event type.
func (m *EventMux[Event]) OnJSON[Payload any](name string, mapFn func(Payload) Event) *EventMux[Event] {
	pt := reflect.TypeFor[Payload]()
	chkPtr := pt.Kind() != reflect.Pointer && reflect.PointerTo(pt).Implements(validatorType)
	chkVal := pt.Kind() == reflect.Interface || pt.Implements(validatorType)
	pool := &sync.Pool{New: func() any { return new(Payload) }}
	return m.on(name, func(data []byte, opts jsonv2.Options, scratch any) (out Event, reason string, err error) {
		var p *Payload
		if scratch != nil {
			p = scratch.(*Payload)
		} else {
			p = pool.Get().(*Payload)
		}
		if opts == nil {
			err = jsonv2.Unmarshal(data, p)
		} else {
			err = jsonv2.Unmarshal(data, p, opts)
		}
		if err != nil {
			reason = "decode-failed"
		} else {
			if chkPtr {
				err = wire.ValidateValue(p)
			}
			if err == nil && chkVal {
				err = wire.ValidateValue(*p)
			}
			if err != nil {
				reason = "validation-failed"
			} else {
				out = mapFn(*p)
			}
		}
		var zero Payload
		*p = zero
		if scratch == nil {
			pool.Put(p)
		}
		return out, reason, err
	}, pool)
}

// OnText registers a plain-text mapper for SSE event name.
// Empty name matches the default SSE "message" event type.
func (m *EventMux[Event]) OnText(name string, mapFn func(string) Event) *EventMux[Event] {
	return m.on(name, func(data []byte, _ jsonv2.Options, _ any) (Event, string, error) { return mapFn(string(data)), "", nil }, nil)
}

// OnDefault registers a fallback handler for event names without an explicit handler.
func (m *EventMux[Event]) OnDefault(fn func(RawEvent) (Event, error)) *EventMux[Event] {
	m.fallback = fn
	return m
}

func (m *EventMux[Event]) decode(raw RawEvent, id, data []byte, opts jsonv2.Options) (out Event, reason string, err error) {
	if h := m.handlers[raw.Event]; h != nil {
		return h(data, opts, nil)
	}
	if m.fallback == nil {
		return out, "unhandled-event", nil
	}
	raw.ID, raw.Data = string(id), string(data)
	if out, err = m.fallback(raw); err != nil {
		return out, "decode-failed", err
	}
	return out, "", nil
}

type opOptions struct {
	meta          map[string]any
	maxBufferSize int
	hasEvents     bool
	events        any
}

// Option configures an EventStreamOp descriptor.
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

// WithEvents binds the EventMux used to decode SSE frames into Event.
func WithEvents[Event any](mux *EventMux[Event]) Option {
	return func(o *opOptions) { o.hasEvents, o.events = true, mux }
}

// WithBufferSize sets the default maximum SSE frame buffer size in bytes.
func WithBufferSize(size int) Option { return func(o *opOptions) { o.maxBufferSize = size } }

type opCore[In, Event any] struct {
	method, path  string
	meta          map[string]any
	maxBufferSize int
	template      *wire.PathTemplate
	events        *EventMux[Event]
	build         func(In) (wire.Placement, error)
}

// EventStreamOp describes a typed SSE stream endpoint taking In and yielding Event.
type EventStreamOp[In, Event any] struct {
	_    [0]func()
	_    [0]*In
	_    [0]*Event
	_    struct{}
	core *opCore[In, Event]
}

// New validates and compiles an SSE operation descriptor for method and path.
func New[In, Event any](method, path string, opts ...Option) (*EventStreamOp[In, Event], error) {
	upper := strings.ToUpper(method)
	if !wire.ValidToken(upper) {
		return nil, fmt.Errorf("sse: invalid HTTP method %q", method)
	}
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
	var events *EventMux[Event]
	if o.hasEvents {
		var ok bool
		if events, ok = o.events.(*EventMux[Event]); !ok {
			return nil, fmt.Errorf("sse: WithEvents type %T does not match Event %s", o.events, reflect.TypeFor[Event]())
		}
	}
	build, err := wire.Compile[In](path, upper, wireBodyTypes())
	if err != nil {
		return nil, err
	}
	return &EventStreamOp[In, Event]{core: &opCore[In, Event]{
		method: upper, path: path, meta: o.meta, maxBufferSize: o.maxBufferSize,
		template: pt, events: events, build: build,
	}}, nil
}

// Define compiles an SSE operation descriptor and panics on invalid configuration.
func Define[In, Event any](method, path string, opts ...Option) *EventStreamOp[In, Event] {
	op, err := New[In, Event](method, path, opts...)
	if err != nil {
		panic(err)
	}
	return op
}

// GET defines a GET SSE operation descriptor and panics on invalid configuration.
func GET[In, Event any](path string, opts ...Option) *EventStreamOp[In, Event] {
	return Define[In, Event](http.MethodGet, path, opts...)
}

// POST defines a POST SSE operation descriptor and panics on invalid configuration.
func POST[In, Event any](path string, opts ...Option) *EventStreamOp[In, Event] {
	return Define[In, Event](http.MethodPost, path, opts...)
}

// Method returns the HTTP method of op.
func (op *EventStreamOp[In, Event]) Method() string {
	if op == nil || op.core == nil {
		return ""
	}
	return op.core.method
}

// Path returns the path template pattern of op.
func (op *EventStreamOp[In, Event]) Path() string {
	if op == nil || op.core == nil {
		return ""
	}
	return op.core.path
}

// Meta returns a shallow copy of the metadata map attached to op.
func (op *EventStreamOp[In, Event]) Meta() map[string]any {
	if op == nil || op.core == nil {
		return nil
	}
	return maps.Clone(op.core.meta)
}

type openOptions struct {
	transport     http.RoundTripper
	headers       http.Header
	retry         *wire.RetryPolicy
	budget        *wire.RetryBudget
	invalid       func(InvalidEvent)
	meta          *defgo.ResponseMeta
	lastID        string
	maxBufferSize int
}

// OpenOption configures an individual Stream open call.
type OpenOption func(*openOptions)

// WithTransport overrides the RoundTripper used to open and reconnect the SSE stream.
func WithTransport(rt http.RoundTripper) OpenOption {
	return func(o *openOptions) {
		if rt != nil {
			o.transport = rt
		}
	}
}

// WithResponseMeta stores handshake response metadata into dst.
func WithResponseMeta(dst *defgo.ResponseMeta) OpenOption {
	return func(o *openOptions) { o.meta = dst }
}

// WithOnInvalidEvent installs a callback invoked for dropped SSE events.
func WithOnInvalidEvent(fn func(InvalidEvent)) OpenOption {
	return func(o *openOptions) { o.invalid = fn }
}

// WithLastEventID seeds the initial Last-Event-ID request header.
func WithLastEventID(id string) OpenOption { return func(o *openOptions) { o.lastID = id } }

// WithMaxBufferSize overrides the maximum SSE frame buffer size in bytes for this call.
func WithMaxBufferSize(size int) OpenOption { return func(o *openOptions) { o.maxBufferSize = size } }

// WithHeaders merges additional headers onto the open and reconnect requests.
func WithHeaders(h http.Header) OpenOption {
	h = h.Clone()
	return func(o *openOptions) {
		if o.headers == nil {
			o.headers = make(http.Header, len(h))
		}
		wire.MergeHeaders(o.headers, h)
	}
}

// WithRetry overrides the client retry policy for opening and reconnecting this SSE stream.
func WithRetry(opts defgo.RetryOptions) OpenOption {
	var fn func(wire.RetryDecisionInput) (bool, error)
	if opts.ShouldRetry != nil {
		sr := opts.ShouldRetry
		fn = func(in wire.RetryDecisionInput) (yes bool, err error) {
			defer func() {
				if p := recover(); p != nil {
					err = fmt.Errorf("sse: retry hook panic: %v", p)
				}
			}()
			return sr(defgo.RetryContext{
				Kind: in.Kind, Attempt: in.Attempt, Cause: in.Cause, Retryable: in.Retryable,
				Method: in.Method, Endpoint: in.Endpoint, Status: in.Status,
				Headers: in.Headers, RetryAfter: in.RetryAfter, HasRetryAfter: in.HasRetryAfter,
			})
		}
	}
	var bc *wire.RetryBudgetConfig
	if opts.Budget != nil {
		bc = &wire.RetryBudgetConfig{
			Disabled: opts.Budget.Disabled, PercentCanRetry: opts.Budget.PercentCanRetry,
			MinRetriesPerSecond: opts.Budget.MinRetriesPerSecond, TTL: opts.Budget.TTL,
		}
	}
	r := wire.NormalizeRetryPolicy(wire.RetryPolicy{
		MaxRetries: opts.MaxRetries, NoRetries: opts.NoRetries, BaseDelay: opts.BaseDelay, MaxDelay: opts.MaxDelay,
		Factor: opts.Factor, Jitter: opts.Jitter, MaxRetryAfter: opts.MaxRetryAfter, AttemptTimeout: opts.AttemptTimeout,
		Methods: opts.Methods, StatusCodes: opts.StatusCodes, IgnoreRetryAfter: opts.IgnoreRetryAfter, ShouldRetry: fn, Budget: bc,
	})
	var budget *wire.RetryBudget
	if bc != nil {
		budget = wire.NewRetryBudget(r.Budget)
	}
	return func(o *openOptions) { o.retry, o.budget = wire.CloneRetryPolicy(r), budget }
}

type connection struct {
	body      io.ReadCloser
	reader    *reader
	finish    func(balancer.DoneInfo)
	cancel    context.CancelCauseFunc
	once      sync.Once
	err       error
	status    int
	retries   int
	attempted bool
}

func (c *connection) close(code balancer.PickFaultCode, cause error) error {
	return c.closeWithDrain(0, code, cause)
}

func (c *connection) closeWithDrain(drain int64, code balancer.PickFaultCode, cause error) error {
	c.once.Do(func() {
		if c.cancel != nil {
			c.cancel(context.Canceled)
		}
		if c.body != nil {
			c.err = wire.DrainAndClose(c.body, drain)
		}
		if c.finish != nil {
			c.finish(balancer.DoneInfo{Attempted: c.attempted, Status: c.status, Code: code, Err: cause})
		}
	})
	return c.err
}

type dialer struct {
	cr                     *wire.ClientRuntime
	transport              http.RoundTripper
	baseReq                *http.Request
	consumedBody           io.ReadCloser
	meta                   map[string]any
	relPath, correlationID string
	policy                 *wire.RetryPolicy
	budget                 *wire.RetryBudget
	replayable             bool
	max, attempt           int
}

func (d *dialer) eligible() bool {
	return d.replayable && wire.EligibleForRetry(d.policy, d.baseReq.Method)
}

func (d *dialer) waitRetry(ctx context.Context, meta defgo.ResponseMeta, cause error, retries int, serverDelay time.Duration, hasDelay bool) (bool, error) {
	return d.waitRetryWithCleanup(ctx, meta, cause, retries, serverDelay, hasDelay, nil)
}

func (d *dialer) waitRetryWithCleanup(ctx context.Context, meta defgo.ResponseMeta, cause error, retries int, serverDelay time.Duration, hasDelay bool, beforeSleep func()) (bool, error) {
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	if !d.eligible() || retries >= d.policy.MaxRetries {
		return false, nil
	}
	p, status, retryable := d.policy, 0, false
	if he, ok := errors.AsType[*defgo.HTTPError](cause); ok {
		status, retryable = he.StatusCode, slices.Contains(p.StatusCodes, he.StatusCode)
	} else {
		retryable, _ = wire.ClassifyAttempt(ctx, cause)
	}
	delay, ra, hasRA, exceeds := wire.EvalRetryDelay(p, retries, status, meta.Headers)
	if hasDelay && !p.IgnoreRetryAfter {
		delay = serverDelay
		exceeds = p.MaxRetryAfter > 0 && serverDelay > p.MaxRetryAfter
	}
	if exceeds {
		return false, nil
	}
	if p.ShouldRetry != nil {
		var err error
		if retryable, err = p.ShouldRetry(wire.RetryDecisionInput{
			Kind: "sse", Attempt: retries + 1, Cause: cause, Retryable: retryable, Method: d.baseReq.Method,
			Endpoint: meta.Endpoint, Status: status, Headers: meta.Headers.Clone(), RetryAfter: ra, HasRetryAfter: hasRA,
		}); err != nil {
			return false, err
		}
	}
	if !retryable || !d.budget.AllowRetry() {
		return false, nil
	}
	if beforeSleep != nil {
		beforeSleep()
	}
	if err := wire.SleepContext(ctx, delay); err != nil {
		return false, err
	}
	return true, nil
}

func normalizeResp(resp *http.Response) {
	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
}

func setLastEventID(h http.Header, id string) {
	if id != "" {
		h.Set("Last-Event-ID", id)
	} else {
		h.Del("Last-Event-ID")
	}
}

func makeHTTPError(resp *http.Response, body []byte, method string, meta defgo.ResponseMeta, cid string) *defgo.HTTPError {
	return &defgo.HTTPError{
		StatusCode: resp.StatusCode, Header: resp.Header.Clone(), Body: body,
		Method: method, URL: meta.URL, Endpoint: meta.Endpoint, CorrelationID: cid, Attempt: meta.Attempt,
	}
}

func finishPick(pick balancer.PickResult, report balancer.DoneInfo) {
	if pick.End != nil {
		pick.End(report)
	}
	if pick.Done != nil {
		pick.Done(report)
	}
}

func (d *dialer) dialOnce(parent context.Context, inReq *http.Request, id string) (*http.Response, *connection, defgo.ResponseMeta, error) {
	d.attempt++
	meta := defgo.ResponseMeta{Attempt: d.attempt, CorrelationID: d.correlationID}
	if parent.Err() != nil {
		return nil, nil, meta, context.Cause(parent)
	}
	var pick balancer.PickResult
	var targetURL *url.URL
	isRedirect := wire.IsRedirectHop(parent) && inReq.URL != nil
	if isRedirect {
		uCopy := *inReq.URL
		targetURL = &uCopy
		pick.Endpoint = uCopy.Scheme + "://" + uCopy.Host
	} else {
		pickRes, baseURL, err := d.cr.PickEndpoint(d.meta, inReq.Method, d.relPath, d.attempt)
		if err != nil {
			return nil, nil, meta, err
		}
		pick = pickRes
		var reqQuery url.Values
		if inReq.URL != nil {
			reqQuery = inReq.URL.Query()
		}
		targetURL, err = d.cr.ResolveEndpointURL(baseURL.String(), d.relPath, reqQuery, false)
		if err != nil {
			finishPick(pick, balancer.DoneInfo{Attempted: false, Code: balancer.PickFaultOK, Err: err})
			return nil, nil, meta, err
		}
	}
	meta.Endpoint = pick.Endpoint
	meta.URL = targetURL.String()

	attemptCtx, attemptCancel := context.WithCancelCause(parent)
	info, _ := defgo.CallInfoFromContext(parent)
	info.Endpoint, info.Attempt = pick.Endpoint, d.attempt
	attemptReq := inReq.Clone(defgo.WithCallInfo(attemptCtx, info))
	attemptReq.URL = targetURL
	if !isRedirect {
		attemptReq.Host = ""
	}
	attemptReq.Header.Set("Accept", "text/event-stream")
	setLastEventID(attemptReq.Header, id)
	if inReq.Body != nil && inReq.Body != d.consumedBody {
		d.consumedBody = inReq.Body
		if inReq.GetBody == nil && inReq.Body != http.NoBody {
			d.replayable = false
		}
	} else if inReq.GetBody != nil {
		bodyReader, bodyErr := inReq.GetBody()
		if bodyErr != nil {
			attemptCancel(context.Canceled)
			finishPick(pick, balancer.DoneInfo{Attempted: false, Code: balancer.PickFaultOK, Err: bodyErr})
			return nil, nil, meta, bodyErr
		}
		attemptReq.Body = bodyReader
	}

	var timer *time.Timer
	var timeoutDone chan struct{}
	if d.policy != nil && d.policy.AttemptTimeout > 0 {
		timeoutDone = make(chan struct{})
		timer = time.AfterFunc(d.policy.AttemptTimeout, func() { attemptCancel(context.DeadlineExceeded); close(timeoutDone) })
	}
	started := time.Now()
	if pick.Start != nil {
		pick.Start()
	}
	resp, rtErr := wire.ApplyMiddlewares(d.transport, d.cr.AttemptMiddleware).RoundTrip(attemptReq)
	if timer != nil && !timer.Stop() {
		<-timeoutDone
	}

	if parent.Err() != nil {
		rtErr = context.Cause(parent)
	} else if attemptCtx.Err() != nil {
		rtErr = context.Cause(attemptCtx)
	} else if rtErr == nil && resp == nil {
		rtErr = errors.New("sse: transport returned nil response")
	}
	if rtErr != nil {
		if resp != nil && resp.Body != nil {
			_ = wire.DrainAndClose(resp.Body, d.cr.MaxDrainBytes)
		}
		attemptCancel(context.Canceled)
		att, code := wire.ClassifyAttempt(parent, rtErr)
		finishPick(pick, balancer.DoneInfo{Attempted: att, Status: meta.Status, Code: code, Duration: time.Since(started), Err: rtErr})
		return nil, nil, meta, rtErr
	}

	normalizeResp(resp)
	meta.Headers, meta.Status = resp.Header.Clone(), resp.StatusCode
	if resp.Request == nil {
		resp.Request = attemptReq
	} else if resp.Request.URL != nil {
		meta.URL = resp.Request.URL.String()
	}
	report := balancer.DoneInfo{Attempted: true, Status: meta.Status, Code: wire.ClassifyHTTPStatus(meta.Status), Duration: time.Since(started)}
	if pick.End != nil {
		pick.End(report)
	}
	if parent.Err() != nil {
		_ = wire.DrainAndClose(resp.Body, d.cr.MaxDrainBytes)
		attemptCancel(context.Canceled)
		err := context.Cause(parent)
		report.Attempted, report.Code, report.Err = false, balancer.PickFaultOK, err
		if pick.Done != nil {
			pick.Done(report)
		}
		return nil, nil, meta, err
	}
	r := newReader(resp.Body, d.max)
	r.setID(id)
	return resp, &connection{body: resp.Body, reader: r, finish: pick.Done, cancel: attemptCancel, status: meta.Status, attempted: true}, meta, nil
}

func (d *dialer) dialWithRetry(ctx context.Context, inReq *http.Request, id string, retries int) (*http.Response, *connection, defgo.ResponseMeta, error) {
	for {
		resp, conn, meta, err := d.dialOnce(ctx, inReq, id)
		cand := err
		if cand == nil && d.policy != nil && slices.Contains(d.policy.StatusCodes, resp.StatusCode) {
			cand = makeHTTPError(resp, nil, inReq.Method, meta, d.correlationID)
		}
		if cand != nil {
			yes, retryErr := d.waitRetryWithCleanup(ctx, meta, cand, retries, 0, false, func() {
				if conn != nil {
					_ = conn.closeWithDrain(d.cr.MaxDrainBytes, wire.ClassifyHTTPStatus(meta.Status), nil)
					conn = nil
				}
			})
			if retryErr != nil {
				if conn != nil {
					_ = conn.close(balancer.PickFaultOK, retryErr)
				}
				return nil, nil, meta, retryErr
			}
			if yes {
				retries++
				continue
			}
			if err != nil {
				return nil, nil, meta, err
			}
		}
		if conn != nil {
			conn.retries = retries
		}
		return resp, conn, meta, nil
	}
}

func isMiddlewareReplayStatus(status int) bool {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden,
		http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	}
	return false
}

func sseHTTPErrorResponse(he *defgo.HTTPError, req *http.Request) *http.Response {
	return &http.Response{
		StatusCode: he.StatusCode, Header: he.Header.Clone(),
		Body: io.NopCloser(bytes.NewReader(he.Body)), ContentLength: int64(len(he.Body)), Request: req,
	}
}

func (d *dialer) reconnect(ctx context.Context, id string, retries int) (*connection, defgo.ResponseMeta, error) {
	resp, conn, meta, err := d.dialWithRetry(ctx, d.baseReq, id, retries)
	if err == nil {
		err = checkSSEResponse(resp, conn, meta, d.baseReq.Method, d.correlationID, d.cr)
	}
	if len(d.cr.Middleware) > 0 {
		if httpErr, ok := errors.AsType[*defgo.HTTPError](err); ok && isMiddlewareReplayStatus(httpErr.StatusCode) {
			return d.reconnectWithMiddleware(ctx, id, retries, httpErr, meta)
		}
	}
	return conn, meta, err
}

func (d *dialer) reconnectWithMiddleware(ctx context.Context, id string, retries int, httpErr *defgo.HTTPError, meta defgo.ResponseMeta) (*connection, defgo.ResponseMeta, error) {
	replayReq := d.baseReq.Clone(ctx)
	replayReq.Body, replayReq.GetBody = nil, nil
	var first atomic.Bool
	var outConn *connection
	var outMeta defgo.ResponseMeta
	var outErr error
	replayRT := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if !first.Swap(true) {
			cachedReq := req
			if parsed, uErr := url.Parse(httpErr.URL); uErr == nil && parsed.Host != "" {
				cachedReq = req.Clone(req.Context())
				cachedReq.URL = parsed
			}
			return sseHTTPErrorResponse(httpErr, cachedReq), nil
		}
		dialReq := req
		if dialReq.Method == d.baseReq.Method && dialReq.Body == nil && dialReq.GetBody == nil && d.baseReq.GetBody != nil {
			dialReq = dialReq.Clone(dialReq.Context())
			dialReq.GetBody = d.baseReq.GetBody
		}
		if !wire.IsCrossOriginRedirect(dialReq.Context()) {
			d.baseReq.Header = dialReq.Header.Clone()
		}
		r, c, m, dialErr := d.dialWithRetry(dialReq.Context(), dialReq, id, retries)
		if dialErr == nil {
			dialErr = checkSSEResponse(r, c, m, dialReq.Method, d.correlationID, d.cr)
		}
		if dialErr != nil {
			outConn, outMeta, outErr = nil, m, dialErr
			if he, ok := errors.AsType[*defgo.HTTPError](dialErr); ok {
				return sseHTTPErrorResponse(he, dialReq), nil
			}
			return nil, dialErr
		}
		outConn, outMeta, outErr = c, m, nil
		return r, nil
	})
	finalResp, finalErr := wire.ApplyMiddlewares[http.RoundTripper](replayRT, d.cr.Middleware).RoundTrip(replayReq)
	if outMeta.Attempt == 0 {
		outMeta = meta
	}
	if finalErr != nil {
		if outConn != nil {
			_ = outConn.close(wire.ClassifyHTTPStatus(outConn.status), finalErr)
		}
		if finalResp != nil && finalResp.Body != nil && (outConn == nil || finalResp.Body != outConn.body) {
			_ = finalResp.Body.Close()
		}
		return nil, outMeta, finalErr
	}
	if outConn != nil {
		return outConn, outMeta, nil
	}
	if finalResp != nil && finalResp.Body != nil {
		_ = finalResp.Body.Close()
	}
	return nil, outMeta, cmp.Or(outErr, error(httpErr))
}

func checkSSEResponse(resp *http.Response, conn *connection, meta defgo.ResponseMeta, method, cid string, cr *wire.ClientRuntime) error {
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, err := wire.ReadBoundedBytes(resp.Body, resp.ContentLength, cr.MaxResponseBytes, nil, defgo.ErrBodyTooLarge)
		if err != nil {
			_ = conn.close(balancer.PickFaultUnreachable, err)
			return err
		}
		httpErr := makeHTTPError(resp, body, method, meta, cid)
		_ = conn.close(wire.ClassifyHTTPStatus(resp.StatusCode), httpErr)
		return httpErr
	}
	if ct := resp.Header.Get("Content-Type"); !strings.EqualFold(ct, "text/event-stream") {
		if media, _, err := mime.ParseMediaType(ct); err != nil || media != "text/event-stream" {
			var snippet []byte
			if cr.MaxDrainBytes > 0 {
				snippet, _ = io.ReadAll(io.LimitReader(resp.Body, cr.MaxDrainBytes))
			}
			err := fmt.Errorf("%w: expected text/event-stream, got %q", defgo.ErrInvalidMediaType, ct)
			if len(snippet) > 0 {
				if len(snippet) > 512 {
					snippet = snippet[:512]
				}
				err = fmt.Errorf("%w: %s", err, strings.TrimSpace(string(snippet)))
			}
			_ = conn.close(balancer.PickFaultOK, err)
			return err
		}
	}
	return nil
}

// Open dials the SSE stream described by op and in using client.
// On non-2xx responses it returns *defgo.HTTPError; on wrong Content-Type it wraps defgo.ErrInvalidMediaType.
func (op *EventStreamOp[In, Event]) Open(ctx context.Context, client *defgo.Client, in In, opts ...OpenOption) (*Stream[Event], error) {
	if op == nil || op.core == nil || client == nil || ctx == nil {
		return nil, errors.New("sse: nil operation, client, or context")
	}
	cr := wire.ExtractClient(client)
	if op.core.events == nil {
		return nil, errors.New("sse: nil event mux")
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	o := openOptions{maxBufferSize: op.core.maxBufferSize}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if strings.ContainsAny(o.lastID, "\r\n\x00") {
		return nil, errors.New("sse: invalid Last-Event-ID")
	}
	if o.maxBufferSize <= 0 && cr.MaxResponseBytes > 0 && cr.MaxResponseBytes != 64<<20 {
		o.maxBufferSize = int(min(cr.MaxResponseBytes, math.MaxInt))
	}

	var reqCleanup wire.CleanupClosers
	var streamPrepared, keepReqCleanup bool
	var p wire.Placement
	defer func() {
		if !streamPrepared {
			if sb, ok := p.Body.(defgo.StreamBody); ok && sb.Reader != nil {
				_ = sb.Reader.Close()
			}
		}
		if !keepReqCleanup {
			reqCleanup.CloseAll()
		}
	}()

	p, err := op.core.build(in)
	if err != nil {
		return nil, err
	}
	if err = wire.ValidateValue(in); err != nil {
		return nil, err
	}
	path, err := op.core.template.Expand(p.Path)
	if err != nil {
		return nil, err
	}
	if err = wire.ValidateValue(p.Body); err != nil {
		return nil, err
	}
	streamPrepared = true
	prepared, err := wire.PrepareBody(p.Body, cr.JSONOptions, &reqCleanup, defgo.ErrStreamNotSeekable)
	if err != nil {
		return nil, err
	}

	headers := cr.BaseHeaders.Clone()
	if headers == nil {
		headers = make(http.Header, 3)
	}
	wire.MergeHeaders(headers, p.Headers)
	if len(o.headers) > 0 {
		wire.MergeHeaders(headers, o.headers)
	}
	if headers.Get("Content-Type") == "" && prepared.ContentType != "" {
		headers.Set("Content-Type", prepared.ContentType)
	}
	headers.Set("Accept", "text/event-stream")
	setLastEventID(headers, o.lastID)

	cid := wire.NewCorrelationID()
	info := defgo.CallInfo{Kind: "sse", Method: op.core.method, Path: path, CorrelationID: cid, Meta: op.core.meta}
	callCtx := defgo.WithCallInfo(ctx, info)
	logicalURL := wire.LogicalBaseURL(cr.Endpoints, cr.ResolveEndpointURL, path, p.Query, false)
	logicalReq := (&http.Request{
		Method: op.core.method, URL: logicalURL, Header: headers,
		Body: prepared.First, ContentLength: prepared.ContentLength, GetBody: prepared.GetBody,
	}).WithContext(callCtx)

	policy, budget, baseRT := cmp.Or(o.retry, cr.Retry), cmp.Or(o.budget, cr.RetryBudget), cmp.Or(o.transport, cr.Transport)
	d := &dialer{
		cr: cr, transport: baseRT, baseReq: logicalReq, meta: op.core.meta, relPath: path,
		correlationID: cid, policy: policy, budget: budget,
		replayable: logicalReq.Body == nil || logicalReq.GetBody != nil, max: o.maxBufferSize,
	}
	if d.eligible() {
		budget.RecordRequest()
	}

	streamCtx, cancel := context.WithCancel(callCtx)
	var mu sync.Mutex
	var conn *connection
	var meta defgo.ResponseMeta
	openAttemptRT := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		resp, c, m, dialErr := d.dialWithRetry(req.Context(), req, o.lastID, 0)
		mu.Lock()
		prev := conn
		conn, meta = c, m
		if dialErr == nil && len(cr.Middleware) > 0 && !wire.IsCrossOriginRedirect(req.Context()) {
			d.baseReq.Header = req.Header.Clone()
		}
		mu.Unlock()
		if prev != nil && prev != c {
			_ = prev.close(wire.ClassifyHTTPStatus(prev.status), nil)
		}
		if dialErr != nil {
			return nil, dialErr
		}
		return resp, nil
	})
	finalResp, finalErr := wire.ApplyMiddlewares[http.RoundTripper](openAttemptRT, cr.Middleware).RoundTrip(logicalReq)
	mu.Lock()
	c, m := conn, meta
	mu.Unlock()
	m.CorrelationID = cmp.Or(m.CorrelationID, cid)

	if finalErr != nil || finalResp == nil {
		if finalResp != nil && finalResp.Body != nil && (c == nil || finalResp.Body != c.body) {
			_ = finalResp.Body.Close()
		}
		if c != nil {
			_ = c.close(wire.ClassifyHTTPStatus(c.status), finalErr)
		}
		cancel()
		if o.meta != nil {
			*o.meta = m
		}
		return nil, cmp.Or(finalErr, errors.New("sse: middleware returned nil response"))
	}
	normalizeResp(finalResp)
	if c == nil {
		m.Status, m.Headers, m.Attempt = finalResp.StatusCode, finalResp.Header.Clone(), max(1, m.Attempt)
		m.URL = logicalURL.String()
		if finalResp.Request != nil && finalResp.Request.URL != nil {
			m.URL = finalResp.Request.URL.String()
		}
		r := newReader(finalResp.Body, o.maxBufferSize)
		r.setID(o.lastID)
		c = &connection{body: finalResp.Body, reader: r, status: m.Status}
	}
	if o.meta != nil {
		*o.meta = m
	}
	if err := checkSSEResponse(finalResp, c, m, op.core.method, cid, cr); err != nil {
		cancel()
		return nil, err
	}

	stream := &Stream[Event]{
		ctx: streamCtx, cancel: cancel, lastIDBuf: []byte(o.lastID), mux: op.core.events,
		jsonOpts: cr.JSONOptions, invalid: o.invalid, reconnect: d.reconnect, retry: d.waitRetry,
	}
	stream.install(c, m)
	stop := context.AfterFunc(streamCtx, func() { _ = stream.Close() })
	stream.mu.Lock()
	stream.stop = stop
	stream.mu.Unlock()
	if p.Body != nil {
		stream.cleanup = reqCleanup.CloseAll
		keepReqCleanup = true
	}
	return stream, nil
}

// Stream consumes events from an opened SSE connection. Close, Meta, and
// LastEventID are safe for concurrent use; Events yields sequentially.
type Stream[Event any] struct {
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	conn      *connection
	meta      defgo.ResponseMeta
	lastIDBuf []byte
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
	cleanup   func()
}

// LastEventID returns the most recently observed SSE event ID.
func (s *Stream[Event]) LastEventID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.lastIDBuf)
}

// Meta returns a snapshot of the active connection's handshake metadata.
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
		_ = conn.close(balancer.PickFaultOK, nil)
		return false
	}
	conn.reader.onID = func(id []byte) { s.mu.Lock(); s.lastIDBuf = append(s.lastIDBuf[:0], id...); s.mu.Unlock() }
	s.conn, s.meta = conn, meta
	s.mu.Unlock()
	return true
}

// Close terminates the active stream and cancels its underlying context.
func (s *Stream[Event]) Close() error {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		conn, stop, cleanup := s.conn, s.stop, s.cleanup
		s.mu.Unlock()
		if stop != nil {
			stop()
		}
		s.cancel()
		if conn != nil {
			s.closeErr = conn.close(balancer.PickFaultOK, nil)
		}
		if cleanup != nil {
			cleanup()
		}
	})
	return s.closeErr
}

// Events iterates decoded SSE events until EOF, stream closure, or fatal error.
// Events may only be consumed once per Stream.
func (s *Stream[Event]) Events() iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		var zero Event
		if !s.consumed.CompareAndSwap(false, true) {
			yield(zero, errors.New("sse: stream already has a consumer"))
			return
		}
		var fastPool *sync.Pool
		var fastScratch any
		if s.mux != nil && s.mux.fastPool != nil {
			fastPool = s.mux.fastPool
			fastScratch = fastPool.Get()
		}
		defer func() {
			if fastScratch != nil {
				fastPool.Put(fastScratch)
			}
			_ = s.Close()
		}()
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		done := s.ctx.Done()
		retries := 0
		var retryDelay time.Duration
		hasDelay := false
		for {
			select {
			case <-done:
				yield(zero, context.Cause(s.ctx))
				return
			default:
			}
			raw, err := conn.reader.nextRaw()
			if conn.reader.hasRetry {
				retryDelay, hasDelay = conn.reader.retry, true
			}
			if err == nil {
				retries = 0
				var event Event
				var reason string
				var cause error
				if s.mux.fastFn != nil && raw.Event == s.mux.fastName {
					event, reason, cause = s.mux.fastFn(conn.reader.data, s.jsonOpts, fastScratch)
				} else {
					event, reason, cause = s.mux.decode(raw, conn.reader.lastID, conn.reader.data, s.jsonOpts)
				}
				if reason != "" {
					if s.invalid != nil {
						s.invalid(InvalidEvent{Reason: reason, ID: string(conn.reader.lastID), Event: raw.Event, Data: string(conn.reader.data), Cause: cause})
					}
					continue
				}
				if !yield(event, nil) {
					return
				}
				continue
			}
			if s.ctx.Err() != nil {
				yield(zero, context.Cause(s.ctx))
				return
			}
			if errors.Is(err, io.EOF) {
				if !conn.reader.truncated() {
					return
				}
				err = io.ErrUnexpectedEOF
			}
			if errors.Is(err, defgo.ErrBodyTooLarge) {
				yield(zero, err)
				return
			}
			_ = conn.close(balancer.PickFaultUnreachable, err)
			yes, retryErr := s.retry(s.ctx, s.Meta(), err, retries, retryDelay, hasDelay)
			if retryErr != nil {
				yield(zero, retryErr)
				return
			}
			if !yes {
				yield(zero, err)
				return
			}
			retries++
			next, meta, openErr := s.reconnect(s.ctx, s.LastEventID(), retries)
			if openErr != nil {
				yield(zero, openErr)
				return
			}
			retries = max(retries, next.retries)
			if !s.install(next, meta) {
				yield(zero, context.Cause(s.ctx))
				return
			}
			conn = next
		}
	}
}
