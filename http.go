package defgo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

func wireBodyTypes() wire.BodyTypes {
	return wire.BodyTypes{
		Stream:    reflect.TypeFor[StreamBody](),
		Multipart: reflect.TypeFor[MultipartBody](),
		MakeMultipart: func(build func(*multipart.Writer) error) any {
			return MultipartBody{Build: build}
		},
	}
}

type requestOptions struct {
	meta map[string]any
}

// RequestOption configures an HTTP Request descriptor constructed by NewRequest,
// Define, GET, HEAD, POST, PUT, PATCH, or DELETE.
type RequestOption func(*requestOptions)

// WithMeta merges arbitrary metadata attached to CallInfo and balancer PickInfo.
func WithMeta(meta map[string]any) RequestOption {
	meta = maps.Clone(meta)
	return func(o *requestOptions) {
		if len(meta) == 0 {
			return
		}
		if o.meta == nil {
			o.meta = make(map[string]any, len(meta))
		}
		maps.Copy(o.meta, meta)
	}
}

type requestCore[In any] struct {
	method string
	path   string
	meta   map[string]any
	pt     *wire.PathTemplate
	build  func(In) (wire.Placement, error)
}

// Request describes a typed HTTP operation taking In and decoding 2xx responses into Out.
// It embeds zero-byte non-comparable markers so every concrete instantiation stays
// pointer-sized without emitting runtime equality helpers.
type Request[In, Out any] struct {
	_    [0]func()
	_    [0]*In
	_    [0]*Out
	_    struct{}
	core *requestCore[In]
}

// NewRequest compiles an HTTP operation descriptor for method and path from In's struct tags.
func NewRequest[In, Out any](method, path string, opts ...RequestOption) (*Request[In, Out], error) {
	upper := strings.ToUpper(method)
	if !wire.ValidToken(upper) {
		return nil, fmt.Errorf("defgo: invalid HTTP method %q", method)
	}
	pt, err := wire.CompilePathTemplate(path)
	if err != nil {
		return nil, err
	}
	var o requestOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	build, err := wire.Compile[In](path, upper, wireBodyTypes())
	if err != nil {
		return nil, err
	}
	return &Request[In, Out]{core: &requestCore[In]{
		method: upper,
		path:   path,
		meta:   maps.Clone(o.meta),
		pt:     pt,
		build:  build,
	}}, nil
}

// Define compiles an HTTP operation descriptor and panics if configuration is invalid.
func Define[In, Out any](method, path string, opts ...RequestOption) *Request[In, Out] {
	req, err := NewRequest[In, Out](method, path, opts...)
	if err != nil {
		panic(err)
	}
	return req
}

// GET defines an HTTP GET operation descriptor and panics on invalid configuration.
func GET[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodGet, path, opts...)
}

// HEAD defines an HTTP HEAD operation descriptor and panics on invalid configuration.
func HEAD[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodHead, path, opts...)
}

// POST defines an HTTP POST operation descriptor and panics on invalid configuration.
func POST[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodPost, path, opts...)
}

// PUT defines an HTTP PUT operation descriptor and panics on invalid configuration.
func PUT[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodPut, path, opts...)
}

// PATCH defines an HTTP PATCH operation descriptor and panics on invalid configuration.
func PATCH[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodPatch, path, opts...)
}

// DELETE defines an HTTP DELETE operation descriptor and panics on invalid configuration.
func DELETE[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodDelete, path, opts...)
}

// Method returns the canonical uppercase HTTP method of r.
func (r *Request[In, Out]) Method() string {
	if r == nil || r.core == nil {
		return ""
	}
	return r.core.method
}

// Path returns the path template pattern of r.
func (r *Request[In, Out]) Path() string {
	if r == nil || r.core == nil {
		return ""
	}
	return r.core.path
}

// Meta returns a shallow copy of the metadata map attached to r.
func (r *Request[In, Out]) Meta() map[string]any {
	if r == nil || r.core == nil {
		return nil
	}
	return maps.Clone(r.core.meta)
}

func contextCauseError(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	return context.Cause(ctx)
}

func validateValue(value any) error {
	if v, ok := value.(Validator); ok && v != nil {
		rv := reflect.ValueOf(value)
		if rv.Kind() != reflect.Pointer || !rv.IsNil() {
			if err := v.Validate(); err != nil {
				return fmt.Errorf("defgo: validation failed: %w", err)
			}
		}
	}
	return nil
}

func callShouldRetry(fn func(RetryContext) (bool, error), rc RetryContext) (yes bool, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("defgo: retry hook panic: %v", p)
		}
	}()
	return fn(rc)
}

type attemptFinalizer struct {
	mu       sync.Mutex
	pick     balancer.PickResult
	started  bool
	start    time.Time
	cancel   context.CancelFunc
	finished bool
	endpoint string
	url      string
	attempt  int
}

func (f *attemptFinalizer) finalize(status int, attempted bool, code balancer.PickFaultCode, cause error) {
	f.mu.Lock()
	if f.finished {
		f.mu.Unlock()
		return
	}
	f.finished = true
	cancel := f.cancel
	pick := f.pick
	started := f.started
	d := balancer.DoneInfo{
		Attempted: attempted,
		Code:      code,
		Status:    status,
		Duration:  time.Since(f.start),
		Err:       cause,
	}
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if started {
		if pick.End != nil {
			pick.End(d)
		}
		if pick.Done != nil {
			pick.Done(d)
		}
	}
}

func isTimeoutErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var te interface{ Timeout() bool }
	return errors.As(err, &te) && te.Timeout()
}

func classifyTransportAttempt(parentCtx context.Context, err error) (bool, balancer.PickFaultCode) {
	if parentCtx.Err() != nil {
		return false, balancer.PickFaultOK
	}
	if isTimeoutErr(err) {
		return true, balancer.PickFaultTimeout
	}
	return true, balancer.PickFaultUnreachable
}

func pickStart(pick balancer.PickResult) (err error) {
	if pick.Start == nil {
		return nil
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("defgo: balancer start panic: %v", p)
		}
	}()
	pick.Start()
	return nil
}

func applyMiddlewares(base http.RoundTripper, list []Middleware) http.RoundTripper {
	rt := base
	for _, mw := range slices.Backward(list) {
		rt = mw(rt)
	}
	return rt
}

func logicalBaseURL(c *Client, relPath string, query url.Values) *url.URL {
	for _, m := range c.members {
		if u := c.parsedBases[m.URL]; u != nil {
			if resolved, err := wire.ResolveRequestURL(u, relPath, query); err == nil {
				return resolved
			}
		}
	}
	resolved, _ := wire.ResolveRequestURL(&url.URL{Scheme: "https", Host: "defgo.local", Path: "/"}, relPath, query)
	return resolved
}

func eligibleForRetry(policy *RetryOptions, method string) bool {
	return policy != nil && !policy.NoRetries && policy.MaxRetries > 0 && slices.Contains(policy.Methods, method)
}

func sleepRetry(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return contextCauseError(ctx)
	case <-timer.C:
		return nil
	}
}

// Do executes r using c and input in, returning the decoded Out value on 2xx
// responses, *HTTPError on non-2xx responses, or a transport/build/decode error.
func (r *Request[In, Out]) Do(ctx context.Context, c *Client, in In, opts ...CallOption) (Out, error) {
	var out Out
	if r == nil || r.core == nil {
		return out, errors.New("defgo: nil request")
	}
	if ctx == nil {
		return out, errors.New("defgo: nil context")
	}
	if c == nil {
		return out, errors.New("defgo: nil client")
	}
	if err := contextCauseError(ctx); err != nil {
		return out, err
	}

	var o callOptions
	o.headers = make(http.Header)
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	var reqCleanup, respCleanup cleanupClosers
	var transferred, streamPrepared bool
	var p wire.Placement
	defer func() {
		if !streamPrepared {
			if stream, ok := p.Body.(StreamBody); ok && stream.Reader != nil {
				_ = stream.Reader.Close()
			}
		}
		reqCleanup.closeAll()
		if !transferred {
			respCleanup.closeAll()
		}
	}()

	p, err := r.core.build(in)
	if err != nil {
		return out, err
	}
	if err := validateValue(in); err != nil {
		return out, err
	}
	expandedPath, err := r.core.pt.Expand(p.Path)
	if err != nil {
		return out, err
	}
	if err := validateValue(p.Body); err != nil {
		return out, err
	}

	streamPrepared = true
	prepared, err := prepareBody(p.Body, c.jsonOpts, &reqCleanup)
	if err != nil {
		return out, err
	}

	headers := c.headers.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	mergeHeaders(headers, p.Headers)
	mergeHeaders(headers, o.headers)
	if headers.Get("Content-Type") == "" && prepared.contentType != "" {
		headers.Set("Content-Type", prepared.contentType)
	}

	correlationID := wire.NewCorrelationID()
	info := CallInfo{
		Kind:          "http",
		Method:        r.core.method,
		Path:          expandedPath,
		CorrelationID: correlationID,
		Meta:          maps.Clone(r.core.meta),
	}

	logicalURL := logicalBaseURL(c, expandedPath, p.Query)
	logicalReq := (&http.Request{
		Method:        r.core.method,
		URL:           logicalURL,
		Header:        headers,
		Body:          prepared.first,
		ContentLength: prepared.contentLength,
		GetBody:       prepared.getBody,
	}).WithContext(WithCallInfo(ctx, info))

	policy := c.retry
	if o.retry != nil {
		policy = o.retry
	}
	budget := c.budget
	if o.budget != nil {
		budget = o.budget
	}
	if budget == nil {
		budget = wire.NewRetryBudget(nil)
	}

	var oneShotUsed bool
	var mu sync.Mutex
	var lastAttempt *attemptFinalizer

	setLastAttempt := func(af *attemptFinalizer) {
		mu.Lock()
		lastAttempt = af
		mu.Unlock()
	}
	getLastAttempt := func() *attemptFinalizer {
		mu.Lock()
		defer mu.Unlock()
		return lastAttempt
	}

	logicalRT := RoundTripperFunc(func(inReq *http.Request) (*http.Response, error) {
		parentCtx := inReq.Context()
		var recordedBudget bool
		var firstBodyConsumed bool
		retries := 0

		for {
			if err := contextCauseError(parentCtx); err != nil {
				return nil, err
			}
			if inReq.Body != nil && inReq.GetBody == nil && oneShotUsed {
				return nil, ErrStreamNotSeekable
			}
			attemptNum := retries + 1
			pick, baseURL, err := c.pickEndpoint(r.core.meta, inReq.Method, expandedPath, attemptNum)
			if err != nil {
				return nil, err
			}
			relPath := expandedPath
			var reqQuery url.Values
			if inReq.URL != nil {
				reqQuery = inReq.URL.Query()
			}
			targetURL, err := wire.ResolveRequestURL(baseURL, relPath, reqQuery)
			if err != nil {
				return nil, err
			}

			var attemptCtx context.Context
			var attemptCancel context.CancelFunc
			if policy != nil && policy.AttemptTimeout > 0 {
				attemptCtx, attemptCancel = context.WithTimeout(parentCtx, policy.AttemptTimeout)
			} else {
				attemptCtx, attemptCancel = parentCtx, nil
			}
			af := &attemptFinalizer{
				pick:     pick,
				start:    time.Now(),
				cancel:   attemptCancel,
				endpoint: pick.Endpoint,
				url:      targetURL.String(),
				attempt:  attemptNum,
			}

			attemptInfo := info
			attemptInfo.Endpoint = pick.Endpoint
			attemptInfo.Attempt = attemptNum
			attemptCtx = WithCallInfo(attemptCtx, attemptInfo)

			attemptReq := inReq.Clone(attemptCtx)
			attemptReq.URL = targetURL
			attemptReq.Host = ""

			if !firstBodyConsumed && inReq.Body != nil {
				firstBodyConsumed = true
				if inReq.GetBody == nil {
					oneShotUsed = true
				}
			} else if inReq.GetBody != nil {
				bodyReader, err := inReq.GetBody()
				if err != nil {
					af.finalize(0, false, balancer.PickFaultOK, err)
					return nil, err
				}
				attemptReq.Body = bodyReader
			}

			if attemptReq.Body != nil && attemptReq.Body != http.NoBody && o.upload != nil {
				attemptReq.Body = &progressReader{ReadCloser: attemptReq.Body, fn: o.upload, total: attemptReq.ContentLength}
			}

			if !recordedBudget && eligibleForRetry(policy, inReq.Method) && (inReq.Body == nil || inReq.GetBody != nil) {
				budget.RecordRequest()
				recordedBudget = true
			}

			if err := pickStart(pick); err != nil {
				_ = closeBodyErr(attemptReq.Body)
				af.finalize(0, false, balancer.PickFaultOK, err)
				return nil, err
			}
			af.started = true

			var resp *http.Response
			var rtErr error
			if err := contextCauseError(attemptCtx); err != nil {
				_ = closeBodyErr(attemptReq.Body)
				rtErr = err
			} else {
				baseRT := c.Transport()
				if o.transport != nil {
					baseRT = o.transport
				}
				chain := applyMiddlewares(baseRT, c.attemptMiddleware)
				resp, rtErr = chain.RoundTrip(attemptReq)
			}

			if parentCtx.Err() != nil {
				if resp != nil {
					_ = closeBodyErr(resp.Body)
					resp = nil
				}
				rtErr = contextCauseError(parentCtx)
			} else if rtErr == nil && resp == nil {
				rtErr = errors.New("defgo: transport returned nil response")
			}
			if resp != nil && rtErr != nil {
				_ = closeBodyErr(resp.Body)
				resp = nil
			}
			if rtErr == nil && resp.Header == nil {
				resp.Header = make(http.Header)
			}
			if rtErr == nil && resp.Body == nil {
				resp.Body = http.NoBody
			}

			eligible := eligibleForRetry(policy, inReq.Method)
			var retryable bool
			var retryCode balancer.PickFaultCode
			var attemptErr error
			if rtErr != nil {
				attemptErr = rtErr
				var attempted bool
				attempted, retryCode = classifyTransportAttempt(parentCtx, rtErr)
				retryable = attempted
			} else if policy != nil && slices.Contains(policy.StatusCodes, resp.StatusCode) {
				retryable = true
				retryCode = wire.ClassifyHTTPStatus(resp.StatusCode)
			}

			var shouldRetry bool
			var delay time.Duration
			if eligible && retries < policy.MaxRetries && parentCtx.Err() == nil {
				delay = wire.BackoffDelay(retries, policy.BaseDelay, policy.MaxDelay, policy.Factor, policy.Jitter, rand.Float64)
				var hdr http.Header
				var status int
				var ra time.Duration
				var hasRA bool
				var exceedsRA bool
				if resp != nil {
					hdr = resp.Header.Clone()
					status = resp.StatusCode
					if !policy.IgnoreRetryAfter && (status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable) {
						ra, hasRA, exceedsRA = wire.ParseRetryAfter(hdr.Get("Retry-After"), time.Now(), policy.MaxRetryAfter, policy.Jitter, rand.Float64)
						if hasRA {
							delay = ra
						}
					}
				}
				if !exceedsRA {
					if policy.ShouldRetry != nil {
						hookOK, hookErr := callShouldRetry(policy.ShouldRetry, RetryContext{
							Kind:          "http",
							Attempt:       attemptNum,
							Cause:         attemptErr,
							Retryable:     retryable,
							Method:        inReq.Method,
							Endpoint:      pick.Endpoint,
							Status:        status,
							Headers:       hdr,
							RetryAfter:    ra,
							HasRetryAfter: hasRA,
						})
						if hookErr != nil {
							if resp != nil {
								_ = wire.DrainAndClose(resp.Body, c.effectiveMaxDrainBytes())
							}
							af.finalize(status, parentCtx.Err() == nil, balancer.PickFaultUnreachable, hookErr)
							return nil, hookErr
						}
						shouldRetry = hookOK && parentCtx.Err() == nil
					} else {
						shouldRetry = retryable
					}
				}
			}

			if shouldRetry {
				replayable := inReq.Body == nil || inReq.GetBody != nil
				if !replayable {
					// Non-seekable StreamBody cannot be rewound; surface both ErrStreamNotSeekable and the failed attempt.
					var cause error
					if rtErr != nil {
						cause = rtErr
						af.finalize(0, true, retryCode, rtErr)
					} else {
						body, _ := readResponseBytes(resp.Body, resp.ContentLength, c.effectiveMaxResponseBytes(), nil)
						httpErr := &HTTPError{
							StatusCode:    resp.StatusCode,
							Header:        resp.Header.Clone(),
							Body:          body,
							Method:        inReq.Method,
							URL:           targetURL.String(),
							Endpoint:      pick.Endpoint,
							CorrelationID: correlationID,
							Attempt:       attemptNum,
						}
						cause = httpErr
						af.finalize(resp.StatusCode, true, retryCode, httpErr)
					}
					return nil, errors.Join(ErrStreamNotSeekable, cause)
				}
				if budget.AllowRetry() {
					if resp != nil {
						_ = wire.DrainAndClose(resp.Body, c.effectiveMaxDrainBytes())
						af.finalize(resp.StatusCode, true, retryCode, nil)
					} else {
						af.finalize(0, true, retryCode, rtErr)
					}
					retries++
					if err := sleepRetry(parentCtx, delay); err != nil {
						return nil, err
					}
					continue
				}
			}

			if rtErr != nil {
				attempted, code := classifyTransportAttempt(parentCtx, rtErr)
				af.finalize(0, attempted, code, rtErr)
				return nil, rtErr
			}

			// Final response from this attempt: hold attemptCancel and Pick.End/Done until body consumption finishes.
			if resp.Body != nil && resp.Body != http.NoBody {
				tracked := &onceCloseTracker{rc: resp.Body}
				respCleanup.add(tracked)
				resp.Body = tracked
			}
			setLastAttempt(af)
			return resp, nil
		}
	})

	pipeline := applyMiddlewares(logicalRT, c.middleware)
	finalResp, finalErr := pipeline.RoundTrip(logicalReq)
	af := getLastAttempt()

	if finalErr != nil {
		if finalResp != nil {
			_ = closeBodyErr(finalResp.Body)
		}
		if af != nil {
			af.finalize(0, true, balancer.PickFaultUnreachable, finalErr)
		}
		return out, finalErr
	}
	if finalResp == nil {
		return out, errors.New("defgo: middleware returned nil response")
	}
	if finalResp.Header == nil {
		finalResp.Header = make(http.Header)
	}
	if finalResp.Body == nil {
		finalResp.Body = http.NoBody
	}

	meta := ResponseMeta{
		Status:        finalResp.StatusCode,
		Headers:       finalResp.Header.Clone(),
		CorrelationID: correlationID,
	}
	if af != nil {
		meta.Endpoint = af.endpoint
		meta.URL = af.url
		meta.Attempt = af.attempt
	} else {
		meta.Attempt = 1
		if finalResp.Request != nil && finalResp.Request.URL != nil {
			meta.URL = finalResp.Request.URL.String()
		} else {
			meta.URL = logicalURL.String()
		}
	}
	if o.meta != nil {
		*o.meta = meta
	}

	if finalResp.StatusCode < 200 || finalResp.StatusCode >= 300 {
		body, readErr := readResponseBytes(finalResp.Body, finalResp.ContentLength, c.effectiveMaxResponseBytes(), o.download)
		if readErr != nil {
			finalizeAfterRead(af, finalResp.StatusCode, ctx, readErr)
			return out, readErr
		}
		httpErr := &HTTPError{
			StatusCode:    finalResp.StatusCode,
			Header:        finalResp.Header.Clone(),
			Body:          body,
			Method:        r.core.method,
			URL:           meta.URL,
			Endpoint:      meta.Endpoint,
			CorrelationID: correlationID,
			Attempt:       meta.Attempt,
		}
		if af != nil {
			af.finalize(finalResp.StatusCode, true, wire.ClassifyHTTPStatus(finalResp.StatusCode), httpErr)
		}
		return out, httpErr
	}

	if _, isStream := any(out).(StreamBody); isStream {
		body := finalResp.Body
		if o.download != nil {
			body = &progressReader{ReadCloser: body, fn: o.download, total: finalResp.ContentLength}
		}
		if af != nil {
			statusCode := finalResp.StatusCode
			body = &trackedResponseBody{
				ReadCloser: body,
				finalize: func(closeErr error) {
					finalizeStreamRead(af, statusCode, ctx, closeErr)
				},
			}
		}
		transferred = true
		out = any(StreamBody{
			Reader:        body,
			ContentType:   finalResp.Header.Get("Content-Type"),
			ContentLength: finalResp.ContentLength,
		}).(Out)
		return out, nil
	}

	decodeErr := c.decodeResponse(finalResp.Body, finalResp.ContentLength, finalResp.Header.Get("Content-Type"), o.download, &out)
	if decodeErr != nil {
		finalizeAfterRead(af, finalResp.StatusCode, ctx, decodeErr)
		return out, decodeErr
	}
	if af != nil {
		af.finalize(finalResp.StatusCode, true, wire.ClassifyHTTPStatus(finalResp.StatusCode), nil)
	}
	return out, nil
}
