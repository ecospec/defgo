// Package sse provides strongly typed Server-Sent Events (SSE) clients with
// multiplexed event decoding, automatic Last-Event-ID reconnection, bounded
// event buffering, and standard defgo.Middleware composition.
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
	"math/rand/v2"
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

func wireBodyTypes() wire.BodyTypes {
	return wire.BodyTypes{
		Stream:    reflect.TypeFor[defgo.StreamBody](),
		Multipart: reflect.TypeFor[defgo.MultipartBody](),
		MakeMultipart: func(build func(*multipart.Writer) error) any {
			return defgo.MultipartBody{Build: build}
		},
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
	handlers map[string]func(RawEvent, jsonv2.Options) (Event, string, error)
	fallback func(RawEvent) (Event, error)
}

// NewEventMux creates an empty EventMux for Event.
func NewEventMux[Event any]() *EventMux[Event] { return &EventMux[Event]{} }

func eventName(name string) string {
	if name == "" {
		return "message"
	}
	return name
}

// OnJSON registers a JSON decoder and Validator check for SSE event name.
// Empty name matches the default SSE "message" event type.
func (m *EventMux[Event]) OnJSON[Payload any](name string, mapFn func(Payload) Event) *EventMux[Event] {
	if m.handlers == nil {
		m.handlers = make(map[string]func(RawEvent, jsonv2.Options) (Event, string, error))
	}
	m.handlers[eventName(name)] = func(raw RawEvent, opts jsonv2.Options) (out Event, reason string, err error) {
		var payload Payload
		if err = jsonv2.Unmarshal([]byte(raw.Data), &payload, opts); err != nil {
			return out, "decode-failed", err
		}
		if err = validateValue(&payload); err != nil {
			return out, "validation-failed", err
		}
		if err = validateValue(payload); err != nil {
			return out, "validation-failed", err
		}
		return mapFn(payload), "", nil
	}
	return m
}

// OnText registers a plain-text mapper for SSE event name.
// Empty name matches the default SSE "message" event type.
func (m *EventMux[Event]) OnText(name string, mapFn func(string) Event) *EventMux[Event] {
	if m.handlers == nil {
		m.handlers = make(map[string]func(RawEvent, jsonv2.Options) (Event, string, error))
	}
	m.handlers[eventName(name)] = func(raw RawEvent, _ jsonv2.Options) (Event, string, error) {
		return mapFn(raw.Data), "", nil
	}
	return m
}

// OnDefault registers a fallback handler for event names without an explicit handler.
func (m *EventMux[Event]) OnDefault(fn func(RawEvent) (Event, error)) *EventMux[Event] {
	m.fallback = fn
	return m
}

func (m *EventMux[Event]) decode(raw RawEvent, opts jsonv2.Options) (out Event, reason string, err error) {
	if h := m.handlers[eventName(raw.Event)]; h != nil {
		return h(raw, opts)
	}
	if m.fallback != nil {
		out, err = m.fallback(raw)
		if err != nil {
			return out, "decode-failed", err
		}
		return out, "", nil
	}
	return out, "unhandled-event", nil
}

func validateValue(value any) error {
	if v, ok := value.(defgo.Validator); ok && v != nil {
		rv := reflect.ValueOf(value)
		if rv.Kind() != reflect.Pointer || !rv.IsNil() {
			if err := v.Validate(); err != nil {
				return fmt.Errorf("sse: validation failed: %w", err)
			}
		}
	}
	return nil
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
	return func(o *opOptions) {
		o.hasEvents = true
		o.events = mux
	}
}

// WithBufferSize sets the default maximum SSE frame buffer size in bytes.
func WithBufferSize(size int) Option {
	return func(o *opOptions) { o.maxBufferSize = size }
}

type opCore[In, Event any] struct {
	method        string
	path          string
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
		m, ok := o.events.(*EventMux[Event])
		if !ok {
			return nil, fmt.Errorf("sse: WithEvents type %T does not match Event %s", o.events, reflect.TypeFor[Event]())
		}
		events = m
	}
	build, err := wire.Compile[In](path, upper, wireBodyTypes())
	if err != nil {
		return nil, err
	}
	return &EventStreamOp[In, Event]{core: &opCore[In, Event]{
		method:        upper,
		path:          path,
		meta:          maps.Clone(o.meta),
		maxBufferSize: o.maxBufferSize,
		template:      pt,
		events:        events,
		build:         build,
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
func WithLastEventID(id string) OpenOption {
	return func(o *openOptions) { o.lastID = id }
}

// WithMaxBufferSize overrides the maximum SSE frame buffer size in bytes for this call.
func WithMaxBufferSize(size int) OpenOption {
	return func(o *openOptions) { o.maxBufferSize = size }
}

// WithHeaders merges additional headers onto the open and reconnect requests.
func WithHeaders(h http.Header) OpenOption {
	h = h.Clone()
	return func(o *openOptions) { mergeHeaders(o.headers, h) }
}

// WithRetry overrides the client retry policy for opening and reconnecting this SSE stream.
func WithRetry(opts defgo.RetryOptions) OpenOption {
	// Extract normalized wire retry policy using a temporary ephemeral client option.
	temp := defgo.NewClient(defgo.WithRetry(opts))
	rt := wire.ExtractClient(temp)
	var budget *wire.RetryBudget
	if opts.Budget != nil {
		budget = rt.RetryBudget
	}
	return func(o *openOptions) {
		o.retry = cloneWireRetry(rt.Retry)
		o.budget = budget
	}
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

type cleanupClosers struct {
	mu      sync.Mutex
	closers []io.Closer
}

func (c *cleanupClosers) add(cl io.Closer) {
	c.mu.Lock()
	c.closers = append(c.closers, cl)
	c.mu.Unlock()
}

func (c *cleanupClosers) closeAll() {
	c.mu.Lock()
	list := slices.Clone(c.closers)
	c.closers = nil
	c.mu.Unlock()
	for _, cl := range list {
		_ = cl.Close()
	}
}

type onceCloseTracker struct {
	mu     sync.Mutex
	rc     io.ReadCloser
	closed bool
}

func (t *onceCloseTracker) Read(p []byte) (int, error) { return t.rc.Read(p) }
func (t *onceCloseTracker) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()
	return t.rc.Close()
}

type preparedBody struct {
	contentType   string
	contentLength int64
	first         io.ReadCloser
	getBody       func() (io.ReadCloser, error)
}

func buildMultipartBytes(v defgo.MultipartBody) ([]byte, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	if err := v.Build(w); err != nil {
		return nil, "", fmt.Errorf("sse: multipart build failed: %w", err)
	}
	_ = w.Close()
	return buf.Bytes(), w.FormDataContentType(), nil
}

func prepareBody(body any, jsonOpts jsonv2.Options, cleanup *cleanupClosers) (preparedBody, error) {
	switch v := body.(type) {
	case nil:
		return preparedBody{}, nil
	case string:
		data := []byte(v)
		return preparedBody{
			contentType:   "text/plain; charset=utf-8",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	case []byte:
		data := bytes.Clone(v)
		return preparedBody{
			contentType:   "application/octet-stream",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	case url.Values:
		data := []byte(v.Encode())
		return preparedBody{
			contentType:   "application/x-www-form-urlencoded",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	case defgo.MultipartBody:
		if v.Build == nil {
			return preparedBody{}, errors.New("sse: multipart builder cannot be nil")
		}
		data, ct, err := buildMultipartBytes(v)
		if err != nil {
			return preparedBody{}, err
		}
		return preparedBody{
			contentType:   ct,
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody: func() (io.ReadCloser, error) {
				b, _, err := buildMultipartBytes(v)
				if err != nil {
					return nil, err
				}
				return io.NopCloser(bytes.NewReader(b)), nil
			},
		}, nil
	case defgo.StreamBody:
		return prepareStreamBody(v, cleanup)
	default:
		if err := validateValue(body); err != nil {
			return preparedBody{}, err
		}
		data, err := jsonv2.Marshal(body, jsonOpts)
		if err != nil {
			return preparedBody{}, fmt.Errorf("sse: marshal request JSON: %w", err)
		}
		return preparedBody{
			contentType:   "application/json",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	}
}

func prepareStreamBody(v defgo.StreamBody, cleanup *cleanupClosers) (preparedBody, error) {
	if v.Reader == nil && v.Rewind == nil {
		return preparedBody{}, errors.New("sse: StreamBody requires Reader or Rewind")
	}
	if v.Rewind != nil {
		var first io.ReadCloser
		if v.Reader != nil {
			tracked := &onceCloseTracker{rc: v.Reader}
			cleanup.add(tracked)
			first = tracked
		} else {
			r, err := v.Rewind()
			if r != nil {
				tracked := &onceCloseTracker{rc: r}
				cleanup.add(tracked)
				first = tracked
			}
			if err != nil {
				return preparedBody{}, fmt.Errorf("sse: StreamBody.Rewind failed: %w", err)
			}
			if first == nil {
				return preparedBody{}, errors.New("sse: StreamBody.Rewind returned nil reader")
			}
		}
		rewind := v.Rewind
		return preparedBody{
			contentType:   v.ContentType,
			contentLength: v.ContentLength,
			first:         first,
			getBody: func() (io.ReadCloser, error) {
				r, err := rewind()
				if r != nil {
					tracked := &onceCloseTracker{rc: r}
					cleanup.add(tracked)
					r = tracked
				}
				if err != nil {
					return nil, fmt.Errorf("sse: StreamBody.Rewind failed: %w", err)
				}
				if r == nil {
					return nil, errors.New("sse: StreamBody.Rewind returned nil reader")
				}
				return r, nil
			},
		}, nil
	}
	underlying := &onceCloseTracker{rc: v.Reader}
	cleanup.add(underlying)
	if seeker, ok := v.Reader.(io.Seeker); ok {
		offset, err := seeker.Seek(0, io.SeekCurrent)
		if err == nil {
			return preparedBody{
				contentType:   v.ContentType,
				contentLength: v.ContentLength,
				first:         io.NopCloser(v.Reader),
				getBody: func() (io.ReadCloser, error) {
					if _, err := seeker.Seek(offset, io.SeekStart); err != nil {
						return nil, fmt.Errorf("%w: %w", defgo.ErrStreamNotSeekable, err)
					}
					return io.NopCloser(v.Reader), nil
				},
			}, nil
		}
	}
	return preparedBody{
		contentType:   v.ContentType,
		contentLength: v.ContentLength,
		first:         underlying,
		getBody:       nil,
	}, nil
}

func applyMiddlewares(base http.RoundTripper, list []func(http.RoundTripper) http.RoundTripper) http.RoundTripper {
	rt := base
	for _, mw := range slices.Backward(list) {
		rt = mw(rt)
	}
	return rt
}

func logicalBaseURL(endpoints []string, resolve func(string, string, url.Values, bool) (*url.URL, error), relPath string, query url.Values) *url.URL {
	for _, ep := range endpoints {
		if u, err := resolve(ep, relPath, query, false); err == nil {
			return u
		}
	}
	resolved, _ := wire.ResolveRequestURL(&url.URL{Scheme: "https", Host: "defgo.local", Path: "/"}, relPath, query)
	return resolved
}

func isTimeoutErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var te interface{ Timeout() bool }
	return errors.As(err, &te) && te.Timeout()
}

func classifyAttempt(parentCtx context.Context, err error) (bool, balancer.PickFaultCode) {
	if parentCtx.Err() != nil {
		return false, balancer.PickFaultOK
	}
	if isTimeoutErr(err) {
		return true, balancer.PickFaultTimeout
	}
	return true, balancer.PickFaultUnreachable
}

type connection struct {
	body      io.ReadCloser
	reader    *reader
	finish    func(balancer.DoneInfo)
	cancel    context.CancelCauseFunc
	once      sync.Once
	err       error
	status    int
	attempted bool
}

func (c *connection) close(code balancer.PickFaultCode, cause error) error {
	return c.closeWithDrain(0, code, cause)
}

func (c *connection) closeWithDrain(drainLimit int64, code balancer.PickFaultCode, cause error) error {
	c.once.Do(func() {
		if c.cancel != nil {
			c.cancel(context.Canceled)
		}
		if c.body != nil {
			c.err = wire.DrainAndClose(c.body, drainLimit)
		}
		if c.finish != nil {
			c.finish(balancer.DoneInfo{Attempted: c.attempted, Status: c.status, Code: code, Err: cause})
		}
	})
	return c.err
}

type dialer struct {
	cr            *wire.ClientRuntime
	transport     http.RoundTripper
	baseReq       *http.Request
	meta          map[string]any
	relPath       string
	correlationID string
	policy        *wire.RetryPolicy
	budget        *wire.RetryBudget
	replayable    bool
	max           int
	attempt       int
	firstConsumed bool

	mu         sync.Mutex
	latestConn *connection
	latestMeta defgo.ResponseMeta
}

func (d *dialer) eligible() bool {
	return d.policy != nil && !d.policy.NoRetries && d.policy.MaxRetries > 0 && d.replayable && slices.Contains(d.policy.Methods, d.baseReq.Method)
}

func (d *dialer) waitRetry(ctx context.Context, meta defgo.ResponseMeta, cause error, retries int, serverDelay time.Duration, hasDelay bool) (yes bool, err error) {
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	if !d.eligible() || retries >= d.policy.MaxRetries {
		return false, nil
	}
	p := d.policy
	var status int
	var retryable bool
	httpErr, isHTTP := errors.AsType[*defgo.HTTPError](cause)
	if isHTTP {
		status = httpErr.StatusCode
		retryable = slices.Contains(p.StatusCodes, status)
	} else {
		attempted, _ := classifyAttempt(ctx, cause)
		retryable = attempted
	}
	delay := wire.BackoffDelay(retries, p.BaseDelay, p.MaxDelay, p.Factor, p.Jitter, rand.Float64)
	if hasDelay {
		delay = serverDelay
	}
	var ra time.Duration
	var hasRA bool
	if isHTTP && !hasDelay && !p.IgnoreRetryAfter && (status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable) {
		var exceeds bool
		ra, hasRA, exceeds = wire.ParseRetryAfter(meta.Headers.Get("Retry-After"), time.Now(), p.MaxRetryAfter, p.Jitter, rand.Float64)
		if exceeds {
			return false, nil
		}
		if hasRA {
			delay = ra
		}
	}
	if p.ShouldRetry != nil {
		retryable, err = p.ShouldRetry(wire.RetryDecisionInput{
			Kind:          "sse",
			Attempt:       retries + 1,
			Cause:         cause,
			Retryable:     retryable,
			Method:        d.baseReq.Method,
			Endpoint:      meta.Endpoint,
			Status:        status,
			Headers:       meta.Headers.Clone(),
			RetryAfter:    ra,
			HasRetryAfter: hasRA,
		})
		if err != nil {
			return false, err
		}
	}
	if !retryable {
		return false, nil
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false, context.Cause(ctx)
		case <-timer.C:
		}
	}
	return d.budget.AllowRetry(), nil
}

func (d *dialer) dialOnce(parent context.Context, inReq *http.Request, id string) (*http.Response, *connection, defgo.ResponseMeta, error) {
	d.attempt++
	meta := defgo.ResponseMeta{Attempt: d.attempt, CorrelationID: d.correlationID}
	if parent.Err() != nil {
		return nil, nil, meta, context.Cause(parent)
	}
	pick, baseURL, err := d.cr.PickEndpoint(d.meta, inReq.Method, d.relPath, d.attempt)
	if err != nil {
		return nil, nil, meta, err
	}
	meta.Endpoint = pick.Endpoint

	var reqQuery url.Values
	if inReq.URL != nil {
		reqQuery = inReq.URL.Query()
	}
	targetURL, err := d.cr.ResolveEndpointURL(baseURL.String(), d.relPath, reqQuery, false)
	if err != nil {
		return nil, nil, meta, err
	}
	meta.URL = targetURL.String()

	attemptCtx, attemptCancel := context.WithCancelCause(parent)
	var timer *time.Timer
	var timeoutDone chan struct{}
	if d.policy != nil && d.policy.AttemptTimeout > 0 {
		timeoutDone = make(chan struct{})
		timer = time.AfterFunc(d.policy.AttemptTimeout, func() {
			attemptCancel(context.DeadlineExceeded)
			close(timeoutDone)
		})
	}
	stopHandshakeTimer := func() {
		if timer != nil && !timer.Stop() {
			<-timeoutDone
		}
	}

	started := time.Now()
	attempted := false
	info, _ := defgo.CallInfoFromContext(parent)
	info.Endpoint = pick.Endpoint
	info.Attempt = d.attempt
	attemptCtx = defgo.WithCallInfo(attemptCtx, info)

	attemptReq := inReq.Clone(attemptCtx)
	attemptReq.URL = targetURL
	attemptReq.Host = ""
	attemptReq.Header.Set("Accept", "text/event-stream")
	if id != "" {
		attemptReq.Header.Set("Last-Event-ID", id)
	} else {
		attemptReq.Header.Del("Last-Event-ID")
	}

	if !d.firstConsumed && inReq.Body != nil {
		d.firstConsumed = true
		if inReq.GetBody == nil {
			d.replayable = false
		}
	} else if inReq.GetBody != nil {
		bodyReader, bodyErr := inReq.GetBody()
		if bodyErr != nil {
			stopHandshakeTimer()
			attemptCancel(context.Canceled)
			return nil, nil, meta, bodyErr
		}
		attemptReq.Body = bodyReader
	}

	if pick.Start != nil {
		pick.Start()
	}
	attempted = true

	chain := applyMiddlewares(d.transport, d.cr.AttemptMiddleware)
	resp, rtErr := chain.RoundTrip(attemptReq)
	stopHandshakeTimer()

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
		att, code := classifyAttempt(parent, rtErr)
		report := balancer.DoneInfo{Attempted: att && attempted, Status: meta.Status, Code: code, Duration: time.Since(started), Err: rtErr}
		if pick.End != nil {
			pick.End(report)
		}
		if pick.Done != nil {
			pick.Done(report)
		}
		return nil, nil, meta, rtErr
	}

	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	meta.Headers = resp.Header.Clone()
	meta.Status = resp.StatusCode
	if resp.Request != nil && resp.Request.URL != nil {
		meta.URL = resp.Request.URL.String()
	}

	report := balancer.DoneInfo{
		Attempted: attempted,
		Status:    meta.Status,
		Code:      wire.ClassifyHTTPStatus(meta.Status),
		Duration:  time.Since(started),
	}
	if pick.End != nil {
		pick.End(report)
	}
	if parent.Err() != nil {
		_ = wire.DrainAndClose(resp.Body, d.cr.MaxDrainBytes)
		attemptCancel(context.Canceled)
		err = context.Cause(parent)
		report.Attempted = false
		report.Code = balancer.PickFaultOK
		report.Err = err
		if pick.Done != nil {
			pick.Done(report)
		}
		return nil, nil, meta, err
	}

	conn := &connection{
		body:      resp.Body,
		reader:    newReader(resp.Body, d.max),
		finish:    pick.Done,
		cancel:    attemptCancel,
		status:    meta.Status,
		attempted: attempted,
	}
	conn.reader.lastID, conn.reader.pendingID = id, id
	return resp, conn, meta, nil
}

func (d *dialer) dialWithRetry(ctx context.Context, inReq *http.Request, id string, retries int) (*http.Response, *connection, defgo.ResponseMeta, error) {
	for {
		resp, conn, meta, err := d.dialOnce(ctx, inReq, id)
		var candidateErr error
		if err != nil {
			candidateErr = err
		} else if d.policy != nil && slices.Contains(d.policy.StatusCodes, resp.StatusCode) {
			candidateErr = &defgo.HTTPError{
				StatusCode:    resp.StatusCode,
				Header:        resp.Header.Clone(),
				Method:        inReq.Method,
				URL:           meta.URL,
				Endpoint:      meta.Endpoint,
				CorrelationID: d.correlationID,
				Attempt:       meta.Attempt,
			}
		}

		if candidateErr != nil {
			yes, retryErr := d.waitRetry(ctx, meta, candidateErr, retries, 0, false)
			if retryErr != nil {
				if conn != nil {
					_ = conn.close(balancer.PickFaultOK, retryErr)
				}
				return nil, nil, meta, retryErr
			}
			if yes {
				if conn != nil {
					_ = conn.closeWithDrain(d.cr.MaxDrainBytes, wire.ClassifyHTTPStatus(meta.Status), nil)
				}
				retries++
				continue
			}
			if err != nil {
				return nil, nil, meta, err
			}
		}

		return resp, conn, meta, nil
	}
}

func (d *dialer) reconnect(ctx context.Context, id string, retries int) (*connection, defgo.ResponseMeta, error) {
	resp, conn, meta, err := d.dialWithRetry(ctx, d.baseReq, id, retries)
	if err != nil {
		return nil, meta, err
	}
	if err := checkSSEResponse(resp, conn, meta, d.baseReq.Method, d.correlationID, d.cr); err != nil {
		return nil, meta, err
	}
	return conn, meta, nil
}

func checkSSEResponse(resp *http.Response, conn *connection, meta defgo.ResponseMeta, method, correlationID string, cr *wire.ClientRuntime) error {
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		httpErr, readErr := readHTTPError(resp, meta, method, correlationID, cr.MaxResponseBytes)
		if readErr != nil {
			_ = conn.close(balancer.PickFaultUnreachable, readErr)
			return readErr
		}
		_ = conn.close(wire.ClassifyHTTPStatus(resp.StatusCode), httpErr)
		return httpErr
	}
	media, _, parseErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if parseErr != nil || media != "text/event-stream" {
		err := fmt.Errorf("%w: expected text/event-stream, got %q", defgo.ErrInvalidMediaType, resp.Header.Get("Content-Type"))
		_ = conn.closeWithDrain(cr.MaxDrainBytes, balancer.PickFaultOK, err)
		return err
	}
	return nil
}

func readHTTPError(resp *http.Response, meta defgo.ResponseMeta, method, correlationID string, limit int64) (*defgo.HTTPError, error) {
	limited := wire.NewByteCountReader(resp.Body, limit)
	var buf bytes.Buffer
	var chunk [32 << 10]byte
	for {
		n, err := limited.Read(chunk[:])
		buf.Write(chunk[:n])
		if err != nil {
			if errors.Is(err, wire.ErrBufferExceeded) {
				return nil, fmt.Errorf("%w: %w", defgo.ErrBodyTooLarge, err)
			}
			if errors.Is(err, io.EOF) && (resp.ContentLength <= 0 || int64(buf.Len()) >= resp.ContentLength) {
				break
			}
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		if n == 0 {
			return nil, io.ErrNoProgress
		}
	}
	return &defgo.HTTPError{
		StatusCode:    resp.StatusCode,
		Header:        resp.Header.Clone(),
		Body:          buf.Bytes(),
		Method:        method,
		URL:           meta.URL,
		Endpoint:      meta.Endpoint,
		CorrelationID: correlationID,
		Attempt:       meta.Attempt,
	}, nil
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

	o := openOptions{headers: make(http.Header), maxBufferSize: op.core.maxBufferSize}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	var reqCleanup cleanupClosers
	var streamPrepared bool
	var p wire.Placement
	var stream *Stream[Event]
	var keepReqCleanup bool
	defer func() {
		if !streamPrepared {
			if sb, ok := p.Body.(defgo.StreamBody); ok && sb.Reader != nil {
				_ = sb.Reader.Close()
			}
		}
		if !keepReqCleanup {
			reqCleanup.closeAll()
		}
	}()

	p, err := op.core.build(in)
	if err != nil {
		return nil, err
	}
	if err := validateValue(in); err != nil {
		return nil, err
	}
	path, err := op.core.template.Expand(p.Path)
	if err != nil {
		return nil, err
	}
	streamPrepared = true
	prepared, err := prepareBody(p.Body, cr.JSONOptions, &reqCleanup)
	if err != nil {
		return nil, err
	}

	headers := cr.BaseHeaders.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	mergeHeaders(headers, p.Headers)
	mergeHeaders(headers, o.headers)
	if headers.Get("Content-Type") == "" && prepared.contentType != "" {
		headers.Set("Content-Type", prepared.contentType)
	}
	headers.Set("Accept", "text/event-stream")
	if o.lastID != "" {
		headers.Set("Last-Event-ID", o.lastID)
	} else {
		headers.Del("Last-Event-ID")
	}

	correlationID := wire.NewCorrelationID()
	info := defgo.CallInfo{
		Kind:          "sse",
		Method:        op.core.method,
		Path:          path,
		CorrelationID: correlationID,
		Meta:          op.Meta(),
	}

	logicalURL := logicalBaseURL(cr.Endpoints, cr.ResolveEndpointURL, path, p.Query)
	logicalReq := (&http.Request{
		Method:        op.core.method,
		URL:           logicalURL,
		Header:        headers,
		Body:          prepared.first,
		ContentLength: prepared.contentLength,
		GetBody:       prepared.getBody,
	}).WithContext(defgo.WithCallInfo(ctx, info))

	policy := cr.Retry
	if o.retry != nil {
		policy = o.retry
	}
	budget := cr.RetryBudget
	if o.budget != nil {
		budget = o.budget
	}

	baseRT := cr.Transport
	if o.transport != nil {
		baseRT = o.transport
	}

	d := &dialer{
		cr:            cr,
		transport:     baseRT,
		baseReq:       logicalReq,
		meta:          op.Meta(),
		relPath:       path,
		correlationID: correlationID,
		policy:        policy,
		budget:        budget,
		replayable:    logicalReq.Body == nil || logicalReq.GetBody != nil,
		max:           o.maxBufferSize,
	}
	if d.eligible() {
		budget.RecordRequest()
	}

	streamCtx, cancel := context.WithCancel(ctx)
	openAttemptRT := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		resp, conn, meta, dialErr := d.dialWithRetry(req.Context(), req, o.lastID, 0)
		d.mu.Lock()
		prevConn := d.latestConn
		d.latestConn = conn
		d.latestMeta = meta
		d.mu.Unlock()
		if prevConn != nil && prevConn != conn {
			_ = prevConn.close(balancer.PickFaultOK, nil)
		}
		if dialErr != nil {
			return nil, dialErr
		}
		return resp, nil
	})

	pipeline := applyMiddlewares(openAttemptRT, cr.Middleware)
	finalResp, finalErr := pipeline.RoundTrip(logicalReq)

	d.mu.Lock()
	conn := d.latestConn
	meta := d.latestMeta
	d.mu.Unlock()
	if meta.CorrelationID == "" {
		meta.CorrelationID = correlationID
	}

	if finalErr != nil {
		if finalResp != nil && finalResp.Body != nil {
			_ = finalResp.Body.Close()
		}
		if conn != nil {
			_ = conn.close(balancer.PickFaultUnreachable, finalErr)
		}
		cancel()
		if o.meta != nil {
			*o.meta = meta
		}
		return nil, finalErr
	}
	if finalResp == nil {
		cancel()
		if o.meta != nil {
			*o.meta = meta
		}
		return nil, errors.New("sse: middleware returned nil response")
	}
	if finalResp.Header == nil {
		finalResp.Header = make(http.Header)
	}
	if finalResp.Body == nil {
		finalResp.Body = http.NoBody
	}
	if conn == nil {
		// Response originated from a short-circuiting outer middleware.
		meta.Status = finalResp.StatusCode
		meta.Headers = finalResp.Header.Clone()
		meta.Attempt = max(1, meta.Attempt)
		if finalResp.Request != nil && finalResp.Request.URL != nil {
			meta.URL = finalResp.Request.URL.String()
		} else {
			meta.URL = logicalURL.String()
		}
		reader := newReader(finalResp.Body, o.maxBufferSize)
		reader.lastID, reader.pendingID = o.lastID, o.lastID
		conn = &connection{
			body:   finalResp.Body,
			reader: reader,
			status: meta.Status,
		}
	}

	if o.meta != nil {
		*o.meta = meta
	}

	if err := checkSSEResponse(finalResp, conn, meta, op.core.method, correlationID, cr); err != nil {
		cancel()
		return nil, err
	}

	stream = &Stream[Event]{
		ctx:       streamCtx,
		cancel:    cancel,
		lastID:    o.lastID,
		mux:       op.core.events,
		jsonOpts:  cr.JSONOptions,
		invalid:   o.invalid,
		reconnect: d.reconnect,
		retry:     d.waitRetry,
	}
	stream.install(conn, meta)
	stop := context.AfterFunc(streamCtx, func() { _ = stream.Close() })
	stream.mu.Lock()
	stream.stop = stop
	stream.mu.Unlock()
	stream.cleanup = reqCleanup.closeAll
	keepReqCleanup = true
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
	cleanup   func()
}

// LastEventID returns the most recently observed SSE event ID.
func (s *Stream[Event]) LastEventID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastID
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
	conn.reader.onID = func(id string) { s.mu.Lock(); s.lastID = id; s.mu.Unlock() }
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
		defer func() { _ = s.Close() }()
		var retryDelay time.Duration
		hasDelay := false
		for {
			if s.ctx.Err() != nil {
				yield(zero, context.Cause(s.ctx))
				return
			}
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			raw, err := conn.reader.next()
			s.mu.Lock()
			s.lastID = conn.reader.lastEventID()
			s.mu.Unlock()
			if conn.reader.hasRetry {
				retryDelay, hasDelay = conn.reader.retry, true
			}
			if s.ctx.Err() != nil {
				yield(zero, context.Cause(s.ctx))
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
			if errors.Is(err, defgo.ErrBodyTooLarge) {
				yield(zero, err)
				return
			}
			_ = conn.close(balancer.PickFaultUnreachable, err)
			yes, retryErr := s.retry(s.ctx, s.Meta(), err, 0, retryDelay, hasDelay)
			if retryErr != nil {
				yield(zero, retryErr)
				return
			}
			if !yes {
				yield(zero, err)
				return
			}
			next, meta, openErr := s.reconnect(s.ctx, s.LastEventID(), 1)
			if openErr != nil {
				yield(zero, openErr)
				return
			}
			if !s.install(next, meta) {
				yield(zero, context.Cause(s.ctx))
				return
			}
		}
	}
}
