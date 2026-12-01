package defgo

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/defjs/defgo/balancer"
)

type QuerySpec[In, Out, Err any] struct {
	Path    string
	Meta    map[string]any
	Builder func(In) (QueryPlacement, error)
}
type QuerySpec0[Out, Err any] struct {
	Path    string
	Meta    map[string]any
	Builder func() (QueryPlacement, error)
}
type BodySpec[In, Out, Err any] struct {
	Path    string
	Meta    map[string]any
	Builder func(In) (BodyPlacement, error)
}
type BodySpec0[Out, Err any] struct {
	Path    string
	Meta    map[string]any
	Builder func() (BodyPlacement, error)
}
type requestOptions struct{ meta map[string]any }
type RequestOption func(*requestOptions)

func WithRequestMeta(meta map[string]any) RequestOption {
	meta = maps.Clone(meta)
	return func(o *requestOptions) { o.meta = maps.Clone(meta) }
}

type Request[In, Out, Err any] struct {
	_                  [0]func()
	_                  [0]*In
	_                  [0]*Out
	_                  [0]*Err
	_                  struct{}
	name, method, path string
	meta               map[string]any
	template           *PathTemplate
	compileErr         error
	builder            func(In) (BodyPlacement, error)
}
type Request0[Out, Err any] struct {
	_       [0]func()
	_       [0]*Out
	_       [0]*Err
	_       struct{}
	request *Request[NoBody, Out, Err]
}

func DefineRequest[In, Out, Err any](name, method, path string, builder func(In) (BodyPlacement, error), opts ...RequestOption) *Request[In, Out, Err] {
	o := requestOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	pt, err := CompilePathTemplate(path)
	return &Request[In, Out, Err]{name: name, method: strings.ToUpper(method), path: path, meta: o.meta, template: pt, compileErr: err, builder: builder}
}
func queryRequest[In, Out, Err any](name, method string, spec QuerySpec[In, Out, Err]) *Request[In, Out, Err] {
	return DefineRequest[In, Out, Err](name, method, spec.Path, func(in In) (BodyPlacement, error) {
		if spec.Builder == nil {
			return BodyPlacement{}, nil
		}
		p, err := spec.Builder(in)
		return BodyPlacement{Path: p.Path, Query: p.Query, Headers: p.Headers}, err
	}, WithRequestMeta(spec.Meta))
}
func bodyRequest[In, Out, Err any](name, method string, spec BodySpec[In, Out, Err]) *Request[In, Out, Err] {
	return DefineRequest[In, Out, Err](name, method, spec.Path, spec.Builder, WithRequestMeta(spec.Meta))
}
func GET[In, Out, Err any](name string, spec QuerySpec[In, Out, Err]) *Request[In, Out, Err] {
	return queryRequest(name, "GET", spec)
}
func GET0[Out, Err any](name string, spec QuerySpec0[Out, Err]) *Request0[Out, Err] {
	return &Request0[Out, Err]{request: GET[NoBody, Out, Err](name, QuerySpec[NoBody, Out, Err]{Path: spec.Path, Meta: spec.Meta, Builder: func(NoBody) (QueryPlacement, error) {
		if spec.Builder == nil {
			return QueryPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func HEAD[In, Out, Err any](name string, spec QuerySpec[In, Out, Err]) *Request[In, Out, Err] {
	return queryRequest(name, "HEAD", spec)
}
func HEAD0[Out, Err any](name string, spec QuerySpec0[Out, Err]) *Request0[Out, Err] {
	return &Request0[Out, Err]{request: HEAD[NoBody, Out, Err](name, QuerySpec[NoBody, Out, Err]{Path: spec.Path, Meta: spec.Meta, Builder: func(NoBody) (QueryPlacement, error) {
		if spec.Builder == nil {
			return QueryPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func POST[In, Out, Err any](name string, spec BodySpec[In, Out, Err]) *Request[In, Out, Err] {
	return bodyRequest(name, "POST", spec)
}
func POST0[Out, Err any](name string, spec BodySpec0[Out, Err]) *Request0[Out, Err] {
	return &Request0[Out, Err]{request: POST[NoBody, Out, Err](name, BodySpec[NoBody, Out, Err]{Path: spec.Path, Meta: spec.Meta, Builder: func(NoBody) (BodyPlacement, error) {
		if spec.Builder == nil {
			return BodyPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func PUT[In, Out, Err any](name string, spec BodySpec[In, Out, Err]) *Request[In, Out, Err] {
	return bodyRequest(name, "PUT", spec)
}
func PUT0[Out, Err any](name string, spec BodySpec0[Out, Err]) *Request0[Out, Err] {
	return &Request0[Out, Err]{request: PUT[NoBody, Out, Err](name, BodySpec[NoBody, Out, Err]{Path: spec.Path, Meta: spec.Meta, Builder: func(NoBody) (BodyPlacement, error) {
		if spec.Builder == nil {
			return BodyPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func PATCH[In, Out, Err any](name string, spec BodySpec[In, Out, Err]) *Request[In, Out, Err] {
	return bodyRequest(name, "PATCH", spec)
}
func PATCH0[Out, Err any](name string, spec BodySpec0[Out, Err]) *Request0[Out, Err] {
	return &Request0[Out, Err]{request: PATCH[NoBody, Out, Err](name, BodySpec[NoBody, Out, Err]{Path: spec.Path, Meta: spec.Meta, Builder: func(NoBody) (BodyPlacement, error) {
		if spec.Builder == nil {
			return BodyPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func DELETE[In, Out, Err any](name string, spec BodySpec[In, Out, Err]) *Request[In, Out, Err] {
	return bodyRequest(name, "DELETE", spec)
}
func DELETE0[Out, Err any](name string, spec BodySpec0[Out, Err]) *Request0[Out, Err] {
	return &Request0[Out, Err]{request: DELETE[NoBody, Out, Err](name, BodySpec[NoBody, Out, Err]{Path: spec.Path, Meta: spec.Meta, Builder: func(NoBody) (BodyPlacement, error) {
		if spec.Builder == nil {
			return BodyPlacement{}, nil
		}
		return spec.Builder()
	}})}
}
func (r *Request[In, Out, Err]) Name() string         { return r.name }
func (r *Request[In, Out, Err]) Method() string       { return r.method }
func (r *Request[In, Out, Err]) Path() string         { return r.path }
func (r *Request[In, Out, Err]) Meta() map[string]any { return maps.Clone(r.meta) }
func (r *Request[In, Out, Err]) AsStatusError(err error) (*StatusFault[Err], bool) {
	return AsStatus[Err](err)
}
func (r *Request0[Out, Err]) Name() string         { return r.request.Name() }
func (r *Request0[Out, Err]) Method() string       { return r.request.Method() }
func (r *Request0[Out, Err]) Path() string         { return r.request.Path() }
func (r *Request0[Out, Err]) Meta() map[string]any { return r.request.Meta() }
func (r *Request0[Out, Err]) AsStatusError(err error) (*StatusFault[Err], bool) {
	return AsStatus[Err](err)
}
func (r *Request[In, Out, Err]) Do(ctx context.Context, c *Client, in In, opts ...CallOption) (Out, error) {
	out, _, err := r.DoMeta(ctx, c, in, opts...)
	return out, err
}
func (r *Request0[Out, Err]) Do(ctx context.Context, c *Client, opts ...CallOption) (Out, error) {
	out, _, err := r.DoMeta(ctx, c, opts...)
	return out, err
}
func (r *Request0[Out, Err]) DoMeta(ctx context.Context, c *Client, opts ...CallOption) (Out, ResponseMeta, error) {
	if r == nil {
		var out Out
		return out, ResponseMeta{}, buildFault("nil request", nil)
	}
	return r.request.DoMeta(ctx, c, NoBody{}, opts...)
}
func Bind[In, Out, Err any](c *Client, op *Request[In, Out, Err], defaults ...CallOption) func(context.Context, In, ...CallOption) (Out, error) {
	defaults = slices.Clone(defaults)
	return func(ctx context.Context, in In, opts ...CallOption) (Out, error) {
		return op.Do(ctx, c, in, slices.Concat(defaults, opts)...)
	}
}

func Bind0[Out, Err any](c *Client, op *Request0[Out, Err], defaults ...CallOption) func(context.Context, ...CallOption) (Out, error) {
	defaults = slices.Clone(defaults)
	return func(ctx context.Context, opts ...CallOption) (Out, error) {
		return op.Do(ctx, c, slices.Concat(defaults, opts)...)
	}
}

func BindMeta[In, Out, Err any](c *Client, op *Request[In, Out, Err], defaults ...CallOption) func(context.Context, In, ...CallOption) (Out, ResponseMeta, error) {
	defaults = slices.Clone(defaults)
	return func(ctx context.Context, in In, opts ...CallOption) (Out, ResponseMeta, error) {
		return op.DoMeta(ctx, c, in, slices.Concat(defaults, opts)...)
	}
}

func BindMeta0[Out, Err any](c *Client, op *Request0[Out, Err], defaults ...CallOption) func(context.Context, ...CallOption) (Out, ResponseMeta, error) {
	defaults = slices.Clone(defaults)
	return func(ctx context.Context, opts ...CallOption) (Out, ResponseMeta, error) {
		return op.DoMeta(ctx, c, slices.Concat(defaults, opts)...)
	}
}

func validateValue(v any, code FaultCode) error {
	if v, ok := v.(Validator); ok {
		if err := v.Validate(); err != nil {
			return NewFault(code, "validation failed", err)
		}
	}
	return nil
}
func (r *Request[In, Out, Err]) DoMeta(ctx context.Context, c *Client, in In, opts ...CallOption) (out Out, meta ResponseMeta, err error) {
	o := callOptions{headers: make(http.Header)}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	defer func() {
		if err != nil {
			if stream, ok := any(out).(StreamBody); ok && stream.Reader != nil {
				stream.Reader.Close()
				var zero Out
				out = zero
			}
		}
		if o.meta != nil {
			*o.meta = meta
		}
		if f, ok := AsFault(err); ok {
			f.WithMeta(meta)
		}
	}()
	if r == nil || c == nil || ctx == nil {
		return out, meta, buildFault("nil request, client or context", nil)
	}
	if r.compileErr != nil {
		return out, meta, buildFault("invalid path template", r.compileErr)
	}
	info := OperationInfo{Kind: OperationHTTP, Name: r.name, Method: r.method, Path: r.path, Meta: r.Meta(), CorrelationID: NewCorrelationID()}
	meta.CorrelationID = info.CorrelationID
	err = c.RunOperationChain(ctx, info, func(ctx context.Context) error {
		if ctx == nil {
			return buildFault("nil operation context", nil)
		}
		if err := contextFault(ctx); err != nil {
			return err
		}
		if err := validateValue(any(in), FaultReqInputInvalid); err != nil {
			return err
		}
		p := BodyPlacement{}
		if r.builder != nil {
			var err error
			p, err = r.builder(in)
			if err != nil {
				return buildFault("request builder failed", err)
			}
		}
		var streams []*streamBody
		o.streams = &streams
		defer func() {
			for _, stream := range streams {
				if stream.body.Reader != nil && (stream.seeker != nil || !stream.sent) {
					stream.body.Reader.Close()
				}
			}
		}()
		// Prebuild multipart bodies once so retries preserve their boundary and bytes.
		prepared, err := c.prepareBody(p.Body, o.streams)
		if err != nil {
			return err
		}
		if (r.method == "GET" || r.method == "HEAD") && p.Body != nil {
			return buildFault("GET and HEAD cannot have a body", nil)
		}
		path, err := r.template.Expand(p.Path)
		if err != nil {
			return err
		}
		headers := c.BaseHeaders()
		mergeHeaders(headers, p.Headers)
		mergeHeaders(headers, o.headers)
		body := p.Body
		if _, ok := body.(MultipartBody); ok {
			body = Bytes(prepared.data)
		}
		req := &HTTPRequest{Method: r.method, Path: path, Query: p.Query.Clone(), Headers: headers, Body: body, ContentType: prepared.contentType, CorrelationID: info.CorrelationID, Meta: r.Meta(), Replayable: prepared.replayable}
		if len(c.httpInterceptors) == 0 && prepared.replayable {
			req.RawBody = prepared.data
		}
		o.replayable = new(req.Replayable)
		policy := c.retry
		budget := c.budget
		if o.retry != nil {
			policy = o.retry
			if o.budget != nil {
				budget = o.budget
			}
		}
		eligible := policy != nil && !policy.NoRetries && policy.MaxRetries > 0 && slices.Contains(policy.Methods, req.Method)
		if eligible && req.Replayable {
			budget.RecordRequest()
		}
		for attempt := 1; ; attempt++ {
			if err := contextFault(ctx); err != nil {
				return err
			}
			var callErr error
			out, meta, callErr = c.attempt[Out, Err](ctx, req, attempt, policy, o)
			if callErr == nil {
				return nil
			}
			if !eligible || attempt > policy.MaxRetries || ctx.Err() != nil {
				return callErr
			}
			code := CodeOf(callErr)
			retryable := code == FaultNetTimeout || code == FaultNetUnreachable || code == FaultNetBodyIncomplete || ((code == FaultHTTPStatus || code == FaultResMediaTypeInvalid) && slices.Contains(policy.StatusCodes, meta.Status))
			rc := RetryContext{Kind: OperationHTTP, Attempt: attempt, Cause: callErr, Retryable: retryable, Method: req.Method, Endpoint: meta.Endpoint, Status: meta.Status, Headers: meta.Headers.Clone()}
			delay := BackoffDelay(attempt-1, policy.BaseDelay, policy.MaxDelay, policy.Factor, policy.Jitter, nil)
			if !policy.IgnoreRetryAfter && (meta.Status == 429 || meta.Status == 503) {
				var exceeds bool
				rc.RetryAfter, rc.HasRetryAfter, exceeds = ParseRetryAfter(meta.Headers.Get("Retry-After"), time.Now(), policy.MaxRetryAfter, policy.Jitter, nil)
				if exceeds {
					return callErr
				}
				if rc.HasRetryAfter {
					delay = rc.RetryAfter
				}
			}
			if policy.ShouldRetry != nil {
				retryable, err = callShouldRetry(policy.ShouldRetry, rc)
				if err != nil {
					return err
				}
			}
			if !retryable || ctx.Err() != nil {
				return callErr
			}
			if !*o.replayable {
				return errors.Join(callErr, ErrStreamNotSeekable)
			}
			if !budget.AllowRetry() {
				return callErr
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return contextFault(ctx)
			case <-timer.C:
			}
		}
	})
	if ctx.Err() != nil {
		err = contextFault(ctx)
	}
	return out, meta, err
}
func callShouldRetry(fn func(RetryContext) (bool, error), rc RetryContext) (yes bool, err error) {
	defer recoverFault(&err, FaultExtHookFailed)
	yes, err = fn(rc)
	if err != nil {
		err = NewFault(FaultExtHookFailed, "retry hook failed", err)
	}
	return
}
func contextFault(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	code := FaultNetAborted
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		code = FaultNetTimeout
	}
	return NewFault(code, "request context ended", ctx.Err())
}

type preparedBody struct {
	data        []byte
	stream      *streamBody
	contentType string
	length      int64
	replayable  bool
}

// streamBody retains the initial offset and send state across retries and interceptor replays.
type streamBody struct {
	body        StreamBody
	seeker      io.Seeker
	startOffset int64
	sent        bool
}

func (s *streamBody) open() (io.ReadCloser, error) {
	if s.sent && s.body.GetBody == nil && s.seeker == nil {
		return nil, errors.Join(buildFault("stream body is not seekable", nil), ErrStreamNotSeekable)
	}
	if s.body.GetBody != nil && (s.sent || s.body.Reader == nil) {
		reader, err := s.body.GetBody()
		if err != nil {
			if reader != nil {
				reader.Close()
			}
			return nil, buildFault("stream GetBody failed", err)
		}
		if reader == nil {
			return nil, buildFault("nil stream reader", nil)
		}
		s.sent = true
		return reader, nil
	}
	if s.seeker != nil {
		if s.sent {
			if _, err := s.seeker.Seek(s.startOffset, io.SeekStart); err != nil {
				return nil, errors.Join(buildFault("stream seek failed", err), ErrStreamNotSeekable)
			}
		}
		s.sent = true
		return io.NopCloser(s.body.Reader), nil
	}
	s.sent = true
	return s.body.Reader, nil
}

func (c *Client) prepareBody(body any, streams *[]*streamBody) (p preparedBody, err error) {
	p.replayable = true
	switch v := body.(type) {
	case nil, NoBody:
	case Text:
		p.data = []byte(v)
		p.contentType = "text/plain; charset=utf-8"
	case string:
		p.data = []byte(v)
		p.contentType = "text/plain; charset=utf-8"
	case Bytes:
		p.data = []byte(v)
		p.contentType = "application/octet-stream"
	case []byte:
		p.data = v
		p.contentType = "application/octet-stream"
	case url.Values:
		p.data = []byte(v.Encode())
		p.contentType = "application/x-www-form-urlencoded"
	case StreamBody:
		if v.Reader == nil && v.GetBody == nil {
			return p, buildFault("nil stream reader", nil)
		}
		for _, stream := range *streams {
			if v.Reader != nil && reflect.ValueOf(stream.body.Reader) == reflect.ValueOf(v.Reader) {
				p.stream = stream
				break
			}
		}
		if p.stream == nil {
			p.stream = &streamBody{body: v}
			if v.GetBody == nil {
				if seeker, ok := v.Reader.(io.Seeker); ok {
					if offset, err := seeker.Seek(0, io.SeekCurrent); err == nil {
						p.stream.seeker, p.stream.startOffset = seeker, offset
					}
				}
			}
			*streams = append(*streams, p.stream)
		}
		p.contentType, p.length = v.ContentType, v.ContentLength
		p.replayable = p.stream.body.GetBody != nil || p.stream.seeker != nil
		return p, nil
	case MultipartBody:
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
		if err = validateValue(body, FaultReqInputInvalid); err != nil {
			return p, err
		}
		p.data, err = jsonv2.Marshal(body, c.jsonOpts)
		if err != nil {
			return p, buildFault("JSON encoding failed", err)
		}
		p.contentType = "application/json"
	}
	p.length = int64(len(p.data))
	return p, nil
}

type progressReader struct {
	io.ReadCloser
	fn            func(int64, int64)
	loaded, total int64
	err           atomic.Pointer[Fault]
}

func safeProgress(fn func(int64, int64), loaded, total int64) (err error) {
	defer recoverFault(&err, FaultExtObserverFailed)
	fn(loaded, total)
	return
}
func (r *progressReader) Read(p []byte) (int, error) {
	if err := r.err.Load(); err != nil {
		return 0, err
	}
	n, err := r.ReadCloser.Read(p)
	r.loaded += int64(n)
	if n > 0 {
		if e := safeProgress(r.fn, r.loaded, r.total); e != nil {
			f, _ := AsFault(e)
			r.err.Store(f)
			return n, e
		}
	}
	return n, err
}

type errTrackingReader struct {
	eof bool
	io.ReadCloser
	err error
	n   int64
}

func (r *errTrackingReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.n += int64(n)
	if errors.Is(err, io.EOF) {
		r.eof = true
	}
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (r *cancelBody) Close() error { defer r.cancel(); return r.ReadCloser.Close() }
func (c *Client) roundTrip(ctx context.Context, req *HTTPRequest, o callOptions) (*http.Response, error) {
	if ctx == nil || req == nil {
		return nil, buildFault("nil HTTP context or request", nil)
	}
	u, err := c.ResolveEndpointURL(req.BaseEndpoint, req.Path, req.Query, false)
	if err != nil {
		return nil, err
	}
	var p preparedBody
	if req.RawBody != nil {
		p = preparedBody{data: req.RawBody, length: int64(len(req.RawBody)), contentType: req.ContentType, replayable: true}
	} else {
		p, err = c.prepareBody(req.Body, o.streams)
		if err != nil {
			return nil, err
		}
	}
	if (strings.EqualFold(req.Method, "GET") || strings.EqualFold(req.Method, "HEAD")) && (p.stream != nil || len(p.data) > 0) {
		return nil, buildFault("GET and HEAD cannot have a body", nil)
	}
	req.Replayable = p.replayable
	if !p.replayable && o.replayable != nil {
		*o.replayable = false
	}
	var body io.ReadCloser
	if p.stream != nil {
		body, err = p.stream.open()
		if err != nil {
			return nil, err
		}
	} else if len(p.data) > 0 {
		body = io.NopCloser(bytes.NewReader(p.data))
	}
	var progress *progressReader
	if body != nil && o.upload != nil {
		progress = &progressReader{ReadCloser: body, fn: o.upload, total: p.length}
		body = progress
	}
	raw, err := http.NewRequestWithContext(ctx, req.Method, u.String(), body)
	if err != nil {
		if body != nil {
			body.Close()
		}
		return nil, buildFault("HTTP request build failed", err)
	}
	raw.Header = req.Headers.Clone()
	if raw.Header == nil {
		raw.Header = make(http.Header)
	}
	ct := req.ContentType
	if ct == "" {
		ct = p.contentType
	}
	if raw.Header.Get("Content-Type") == "" && ct != "" {
		raw.Header.Set("Content-Type", ct)
	}
	raw.ContentLength = p.length
	if o.sent != nil {
		*o.sent = true
	}
	transport := o.transport
	if transport == nil {
		transport = c.httpTransport
	}
	if transport == nil {
		transport = http.DefaultTransport
	}
	resp, err := transport.RoundTrip(raw)
	if progress != nil {
		if observerErr := progress.err.Load(); observerErr != nil {
			err = observerErr
		}
	}
	if err != nil {
		if resp != nil {
			DrainAndClose(resp.Body, c.maxDrainBytes)
		}
		if CodeOf(err) != "" {
			return nil, err
		}
		code := FaultNetUnreachable
		if ctx.Err() != nil {
			return nil, contextFault(ctx)
		}
		if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
			code = FaultNetTimeout
		}
		return nil, NewFault(code, "transport failed", err)
	}
	if resp == nil {
		return nil, NewFault(FaultNetUnreachable, "transport returned nil response", nil)
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	if resp.Request == nil {
		resp.Request = raw
	}
	return resp, nil
}
func responseMeta(resp *http.Response, req *HTTPRequest) ResponseMeta {
	m := ResponseMeta{Status: resp.StatusCode, Headers: resp.Header.Clone(), Endpoint: req.BaseEndpoint, Attempt: req.Attempt, CorrelationID: req.CorrelationID}
	if resp.Request != nil && resp.Request.URL != nil {
		m.URL = resp.Request.URL.String()
	}
	return m
}
func (c *Client) sendTransport(ctx context.Context, req *HTTPRequest, o callOptions) (*HTTPResponse, error) {
	raw, err := c.roundTrip(ctx, req, o)
	if err != nil {
		return nil, err
	}
	m := responseMeta(raw, req)
	body, err := c.readBytes(raw.Body, raw.ContentLength, o.download)
	resp := &HTTPResponse{Status: m.Status, Headers: m.Headers, Body: body, Raw: raw, URL: m.URL, Endpoint: m.Endpoint, Attempt: m.Attempt, CorrelationID: m.CorrelationID}
	if err != nil {
		if f, ok := AsFault(err); ok {
			f.WithMeta(m)
		}
	}
	return resp, err
}
func (c *Client) runHTTP(ctx context.Context, req *HTTPRequest, o callOptions) (resp *HTTPResponse, err error) {
	defer recoverFault(&err, FaultExtInterceptorFailed)
	next := HTTPNext(func(ctx context.Context, req *HTTPRequest) (*HTTPResponse, error) {
		return c.sendTransport(ctx, req, o)
	})
	for _, item := range slices.Backward(c.httpInterceptors) {
		inner := next
		next = func(ctx context.Context, req *HTTPRequest) (*HTTPResponse, error) { return item(ctx, req, inner) }
	}
	resp, err = next(ctx, req)
	if err != nil && CodeOf(err) == "" {
		err = NewFault(FaultExtInterceptorFailed, "HTTP interceptor failed", err)
	}
	if err == nil && resp == nil {
		err = NewFault(FaultExtInterceptorFailed, "HTTP interceptor returned nil response", nil)
	}
	return
}
func (c *Client) attempt[Out, Err any](parent context.Context, original *HTTPRequest, attempt int, policy *RetryOptions, o callOptions) (out Out, meta ResponseMeta, err error) {
	req := original.Clone()
	req.Attempt = attempt
	meta = ResponseMeta{Attempt: attempt, CorrelationID: req.CorrelationID}
	pick, _, err := c.PickEndpoint(req.Meta, req.Method, req.Path, attempt)
	if err != nil {
		return out, meta, err
	}
	req.BaseEndpoint = pick.Endpoint
	meta.Endpoint = pick.Endpoint
	ctx := parent
	cancel := func() {}
	if policy != nil && policy.AttemptTimeout > 0 {
		ctx, cancel = context.WithTimeout(parent, policy.AttemptTimeout)
	}
	transferred := false
	started := time.Now()
	sent := false
	o.sent = &sent
	defer func() {
		defer func() {
			if !transferred {
				cancel()
			}
		}()
		if p := recover(); p != nil {
			err = NewFault(FaultExtInterceptorFailed, fmt.Sprint(p), nil)
		}
		if parent.Err() != nil {
			err = contextFault(parent)
		} else if ctx.Err() != nil && !transferred {
			err = contextFault(ctx)
		}
		d := balancer.DoneInfo{Attempted: sent && parent.Err() == nil, Status: meta.Status, Duration: time.Since(started), Err: err, Code: balancer.ClassifyHTTPStatus(meta.Status)}
		switch CodeOf(err) {
		case FaultNetTimeout:
			d.Code = balancer.PickFaultTimeout
		case FaultNetUnreachable, FaultNetBodyIncomplete:
			d.Code = balancer.PickFaultUnreachable
		case FaultExtObserverFailed, FaultExtInterceptorFailed, FaultExtHookFailed, FaultReqBuildFailed, FaultReqInputInvalid:
			d.Attempted = false
			d.Code = balancer.PickFaultOK
		}
		if parent.Err() != nil {
			d.Code = balancer.PickFaultOK
		}
		if pick.End != nil {
			pick.End(d)
		}
		if pick.Done != nil {
			pick.Done(d)
		}
		if f, ok := AsFault(err); ok {
			f.WithMeta(meta)
		}
	}()
	if pick.Start != nil {
		pick.Start()
	}
	if err = contextFault(ctx); err != nil {
		return
	}
	if len(c.httpInterceptors) == 0 {
		var raw *http.Response
		raw, err = c.roundTrip(ctx, req, o)
		if err != nil {
			return
		}
		meta = responseMeta(raw, req)
		if raw.StatusCode >= 200 && raw.StatusCode < 300 {
			if _, ok := any(out).(StreamBody); ok {
				body := raw.Body
				if o.download != nil {
					body = &progressReader{ReadCloser: body, fn: o.download, total: raw.ContentLength}
				}
				body = &cancelBody{ReadCloser: body, cancel: cancel}
				transferred = true
				out = any(StreamBody{Reader: body, ContentType: raw.Header.Get("Content-Type"), ContentLength: raw.ContentLength}).(Out)
				return
			}
			err = c.decode(raw.Body, raw.ContentLength, raw.Header.Get("Content-Type"), o.download, &out)
			return
		}
		var data Err
		err = c.decode(raw.Body, raw.ContentLength, raw.Header.Get("Content-Type"), o.download, &data)
		if err == nil {
			err = NewStatusFault(meta, data, nil)
		}
		return
	}
	var resp *HTTPResponse
	resp, err = c.runHTTP(ctx, req, o)
	if resp != nil {
		meta.Status, meta.Headers = resp.Status, resp.Headers.Clone()
		meta.URL = resp.URL
		if meta.URL == "" {
			if u, e := c.ResolveEndpointURL(req.BaseEndpoint, req.Path, req.Query, false); e == nil {
				meta.URL = u.String()
			}
		}
		if resp.Endpoint != "" {
			meta.Endpoint = resp.Endpoint
		}
	} else if f, ok := AsFault(err); ok && f.Status != 0 {
		meta = f.Meta()
	}
	if err != nil {
		return
	}
	body := io.NopCloser(bytes.NewReader(resp.Body))
	if resp.Status >= 200 && resp.Status < 300 {
		if _, ok := any(out).(StreamBody); ok {
			out = any(StreamBody{Reader: body, ContentType: resp.Headers.Get("Content-Type"), ContentLength: int64(len(resp.Body))}).(Out)
			return
		}
		err = c.decode(body, int64(len(resp.Body)), resp.Headers.Get("Content-Type"), nil, &out)
		return
	}
	var data Err
	err = c.decode(body, int64(len(resp.Body)), resp.Headers.Get("Content-Type"), nil, &data)
	if err == nil {
		err = NewStatusFault(meta, data, nil)
	}
	return
}
func isJSONMediaType(contentType string) bool {
	media, _, err := mime.ParseMediaType(contentType)
	return err == nil && (strings.EqualFold(media, "application/json") || strings.HasSuffix(strings.ToLower(media), "+json"))
}
func (c *Client) readBytes(body io.ReadCloser, length int64, progress func(int64, int64)) ([]byte, error) {
	defer body.Close()
	if progress != nil {
		body = &progressReader{ReadCloser: body, fn: progress, total: length}
	}
	tracked := &errTrackingReader{ReadCloser: body}
	limited := NewByteCountReader(tracked, c.maxRespBytes)
	var buf bytes.Buffer
	var chunk [32 << 10]byte
	for {
		n, err := limited.Read(chunk[:])
		buf.Write(chunk[:n])
		if err != nil {
			if errors.Is(err, io.EOF) && (length <= 0 || tracked.n >= length) {
				return buf.Bytes(), nil
			}
			return nil, decodeReadFault(err, tracked, length)
		}
		if n == 0 {
			return nil, NewFault(FaultNetBodyIncomplete, "body reader made no progress", io.ErrNoProgress)
		}
	}
}
func decodeReadFault(err error, tracked *errTrackingReader, length int64) error {
	code := ClassifyJSONError(err)
	if errors.Is(err, ErrBufferExceeded) {
		code = FaultCapBufferExceeded
	} else if CodeOf(err) == FaultExtObserverFailed || CodeOf(tracked.err) == FaultExtObserverFailed {
		code = FaultExtObserverFailed
	} else if tracked.err != nil || (tracked.eof && length > 0 && tracked.n < length) {
		code = FaultNetBodyIncomplete
	} else if code == "" {
		code = FaultResDecodeFailed
	}
	return NewFault(code, "response decoding failed", err)
}
func (c *Client) decode[T any](body io.ReadCloser, length int64, contentType string, progress func(int64, int64), dst *T) error {
	switch any(dst).(type) {
	case *NoBody:
		if err := DrainAndClose(body, c.maxDrainBytes); err != nil {
			return NewFault(FaultNetBodyIncomplete, "response drain failed", err)
		}
		return nil
	case *Text, *string, *Bytes, *[]byte, *StreamBody:
		data, err := c.readBytes(body, length, progress)
		if err != nil {
			return err
		}
		switch d := any(dst).(type) {
		case *Text:
			*d = Text(data)
		case *string:
			*d = string(data)
		case *Bytes:
			*d = Bytes(data)
		case *[]byte:
			*d = data
		case *StreamBody:
			*d = StreamBody{Reader: io.NopCloser(bytes.NewReader(data)), ContentType: contentType, ContentLength: int64(len(data))}
		}
		return nil
	}
	if !isJSONMediaType(contentType) {
		DrainAndClose(body, c.maxDrainBytes)
		return NewFault(FaultResMediaTypeInvalid, "expected a JSON response", nil)
	}
	defer body.Close()
	if progress != nil {
		body = &progressReader{ReadCloser: body, fn: progress, total: length}
	}
	tracked := &errTrackingReader{ReadCloser: body}
	limited := NewByteCountReader(tracked, c.maxRespBytes)
	err := jsonv2.UnmarshalRead(limited, dst, c.jsonOpts)
	if err != nil {
		return decodeReadFault(err, tracked, length)
	}
	if tracked.err != nil || (length > 0 && tracked.n < length) {
		return decodeReadFault(io.ErrUnexpectedEOF, tracked, length)
	}
	if _, ok := any(dst).(Validator); ok {
		return validateValue(any(dst), FaultResStructMismatch)
	}
	return validateValue(any(*dst), FaultResStructMismatch)
}
