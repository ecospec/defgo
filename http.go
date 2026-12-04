package defgo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

func wireBodyTypes() wire.BodyTypes {
	return wire.BodyTypes{
		Stream: reflect.TypeFor[StreamBody](), Multipart: reflect.TypeFor[MultipartBody](),
		MakeMultipart: func(build func(*multipart.Writer) error) any { return MultipartBody{Build: build} },
	}
}

type requestOptions struct{ meta map[string]any }
type RequestOption func(*requestOptions)

func WithMeta(meta map[string]any) RequestOption {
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

type cachedURL struct{ base, url *url.URL }

type requestCore[In any] struct {
	static                            callStatic
	staticRaw                         string
	pt                                *wire.PathTemplate
	build                             func(In) (wire.DirectPlacement, error)
	staticURL                         atomic.Pointer[cachedURL]
	inEmpty, inCanValidate, hasStatic bool
	outCanValidate                    bool
	outKind                           outKind
}

type Request[In, Out any] struct {
	_    [0]func()
	core *requestCore[In]
}

var validatorType = reflect.TypeFor[Validator]()

func typeCanValidate(t reflect.Type) bool {
	return t != nil && (t.Implements(validatorType) || reflect.PointerTo(t).Implements(validatorType))
}

func NewRequest[In, Out any](method, path string, opts ...RequestOption) (*Request[In, Out], error) {
	upper := strings.ToUpper(strings.TrimSpace(method))
	if upper == "" || !wire.ValidToken(upper) {
		return nil, errors.New("defgo: invalid HTTP method")
	}
	pt, err := wire.CompilePathTemplate(path)
	if err != nil {
		return nil, err
	}
	build, inEmpty, err := wire.CompileDirect[In](path, upper, wireBodyTypes())
	if err != nil {
		return nil, err
	}
	var ro requestOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}
	outT, kind := reflect.TypeFor[Out](), outJSON
	switch outT {
	case reflect.TypeFor[struct{}]():
		kind = outStructEmpty
	case reflect.TypeFor[[]byte]():
		kind = outBytes
	case reflect.TypeFor[string]():
		kind = outString
	case reflect.TypeFor[StreamBody]():
		kind = outStream
	}
	staticRaw, _, hasStatic := pt.FastStatic()
	return &Request[In, Out]{core: &requestCore[In]{
		static:    callStatic{kind: "http", method: upper, path: path, meta: ro.meta},
		staticRaw: staticRaw, hasStatic: hasStatic, pt: pt, build: build,
		inEmpty: inEmpty, inCanValidate: typeCanValidate(reflect.TypeFor[In]()),
		outCanValidate: kind == outJSON && typeCanValidate(outT), outKind: kind,
	}}, nil
}

func Define[In, Out any](method, path string, opts ...RequestOption) *Request[In, Out] {
	r, err := NewRequest[In, Out](method, path, opts...)
	if err != nil {
		panic(err)
	}
	return r
}

func GET[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodGet, path, opts...)
}
func HEAD[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodHead, path, opts...)
}
func POST[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodPost, path, opts...)
}
func PUT[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodPut, path, opts...)
}
func PATCH[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodPatch, path, opts...)
}
func DELETE[In, Out any](path string, opts ...RequestOption) *Request[In, Out] {
	return Define[In, Out](http.MethodDelete, path, opts...)
}

func (r *Request[In, Out]) Method() string {
	if r == nil || r.core == nil {
		return ""
	}
	return r.core.static.method
}

func (r *Request[In, Out]) Path() string {
	if r == nil || r.core == nil {
		return ""
	}
	return r.core.static.path
}

func (r *Request[In, Out]) Meta() map[string]any {
	if r == nil || r.core == nil {
		return nil
	}
	return maps.Clone(r.core.static.meta)
}

type attemptFinalizer struct {
	mu                 sync.Mutex
	pick               balancer.PickResult
	finished, pickDone bool
	start              time.Time
	cancel             context.CancelFunc
	endpoint           string
	parsedURL          *url.URL
	attempt            int
}

func (f *attemptFinalizer) finishPick(status int, attempted bool, code balancer.PickFaultCode, cause error) {
	f.mu.Lock()
	if f.pickDone {
		f.mu.Unlock()
		return
	}
	f.pickDone = true
	pick := f.pick
	d := balancer.DoneInfo{Attempted: attempted, Code: code, Status: status, Duration: time.Since(f.start), Err: cause}
	f.mu.Unlock()
	if pick.End != nil {
		pick.End(d)
	}
	if pick.Done != nil {
		pick.Done(d)
	}
}

func (f *attemptFinalizer) finalize(status int, attempted bool, code balancer.PickFaultCode, cause error) {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.finished {
		f.mu.Unlock()
		return
	}
	f.finished = true
	alreadyPickDone := f.pickDone
	f.pickDone = true
	cancel, pick := f.cancel, f.pick
	d := balancer.DoneInfo{Attempted: attempted, Code: code, Status: status, Duration: time.Since(f.start), Err: cause}
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if !alreadyPickDone {
		if pick.End != nil {
			pick.End(d)
		}
		if pick.Done != nil {
			pick.Done(d)
		}
	}
}

func pickStart(pick balancer.PickResult) (err error) {
	if pick.Start == nil {
		return nil
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("defgo: pick start panic: %v", p)
		}
	}()
	pick.Start()
	return nil
}

func closeUnpreparedStream(body any) {
	if sb, ok := body.(StreamBody); ok && sb.Reader != nil {
		_ = sb.Reader.Close()
	}
}

func headerGet(h http.Header, canonicalKey string) string {
	if vs := h[canonicalKey]; len(vs) > 0 {
		return vs[0]
	}
	return ""
}

func buildHeaders(base, extra, call http.Header, ct string) http.Header {
	if len(base) == 0 && len(call) == 0 {
		if extra != nil {
			if ct != "" && extra["Content-Type"] == nil {
				extra["Content-Type"] = []string{ct}
			}
			return extra
		}
		if ct != "" {
			return http.Header{"Content-Type": {ct}}
		}
		return make(http.Header)
	}
	hdr := make(http.Header, len(base)+len(extra)+len(call)+1)
	for _, src := range [3]http.Header{base, extra, call} {
		wire.MergeHeaders(hdr, src)
	}
	if ct != "" && hdr.Get("Content-Type") == "" {
		hdr.Set("Content-Type", ct)
	}
	return hdr
}

func normalizeRoundTrip(parentCtx, attemptCtx context.Context, resp *http.Response, err error) (*http.Response, error) {
	var cause error
	if parentCtx.Err() != nil {
		cause = context.Cause(parentCtx)
	} else if attemptCtx != parentCtx && attemptCtx.Err() != nil {
		cause = context.Cause(attemptCtx)
	} else {
		cause = err
	}
	if cause != nil {
		if resp != nil {
			_ = closeBodyErr(resp.Body)
		}
		return nil, cause
	}
	if resp == nil {
		return nil, errors.New("defgo: round trip returned nil response")
	}
	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	return resp, nil
}

func makeHTTPError(resp *http.Response, body []byte, method, targetURL, endpoint, corrID string, attempt int) *HTTPError {
	return &HTTPError{
		StatusCode: resp.StatusCode, Method: method, URL: targetURL, Endpoint: endpoint,
		CorrelationID: corrID, Attempt: attempt, Header: resp.Header.Clone(), Body: body,
	}
}

func (core *requestCore[In]) cachedStaticTarget(base *url.URL) *url.URL {
	if e := core.staticURL.Load(); e != nil && e.base == base {
		return e.url
	}
	u := wire.ResolveFast(base, core.staticRaw, "")
	core.staticURL.Store(&cachedURL{base: base, url: u})
	return u
}

func (r *Request[In, Out]) Do(ctx context.Context, c *Client, in In, opts ...CallOption) (Out, error) {
	var zero Out
	if r == nil || r.core == nil {
		return zero, errors.New("defgo: nil request")
	}
	if c == nil {
		return zero, errors.New("defgo: nil client")
	}
	if ctx == nil {
		return zero, errors.New("defgo: nil context")
	}
	if len(opts) == 0 && c.fastSingle && !c.hasMiddleware && !wire.EligibleForRetry(c.retry, r.core.static.method) && !c.hasAttemptTimeout {
		return r.doFast(ctx, c, in)
	}
	return r.doSlow(ctx, c, in, opts)
}

func (r *Request[In, Out]) doStreamFast(ctx context.Context, c *Client, targetURL *url.URL, fromCache bool, extraHdr http.Header, body any) (Out, error) {
	var zero Out
	var cleanup wire.CleanupClosers
	defer cleanup.CloseAll()
	prepared, err := wire.PrepareBodyMode(body, c.jsonOpts, &cleanup, ErrStreamNotSeekable, len(c.attemptMiddleware) > 0)
	if err != nil {
		return zero, err
	}
	if fromCache && (!c.stdTransport || len(c.attemptMiddleware) > 0) {
		uCopy := *targetURL
		targetURL = &uCopy
	}
	hdr := c.headers
	if !c.stdTransport || c.hasHeaders || extraHdr != nil || prepared.ContentType != "" || len(c.attemptMiddleware) > 0 {
		hdr = buildHeaders(c.headers, extraHdr, nil, prepared.ContentType)
	}
	if prepared.First != nil && prepared.First != http.NoBody && len(hdr) > 0 {
		hdr.Del("Content-Length")
	}
	rc := &callCtx{Context: ctx, lci: lazyCallInfo{static: &r.core.static, endpoint: c.singleEndpoint, attempt: 1}}
	req := (&http.Request{
		Method: r.core.static.method, URL: targetURL, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Host: targetURL.Host, Header: hdr, Body: prepared.First, ContentLength: prepared.ContentLength, GetBody: prepared.GetBody,
	}).WithContext(rc)
	resp, err := c.attemptRT.RoundTrip(req)
	if err != nil || resp == nil || ctx.Err() != nil || resp.Header == nil || resp.Body == nil {
		if resp, err = normalizeRoundTrip(ctx, ctx, resp, err); err != nil {
			return zero, err
		}
	}
	return r.finishResponse(ctx, c, resp, c.singleEndpoint, targetURL, &rc.lci.own, 1, nil, nil, nil)
}

func (r *Request[In, Out]) doFast(ctx context.Context, c *Client, in In) (Out, error) {
	var zero Out
	if err := ctx.Err(); err != nil {
		return zero, context.Cause(ctx)
	}
	var dp wire.DirectPlacement
	var err error
	if !r.core.inEmpty {
		if dp, err = r.core.build(in); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
	}
	if r.core.inCanValidate {
		if err = wire.ValidateValue(in); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
	}
	var targetURL *url.URL
	fromCache := false
	if r.core.hasStatic && dp.Query == "" {
		targetURL = r.core.cachedStaticTarget(c.singleBase)
		fromCache = true
	} else if dp.RawPath {
		targetURL = wire.ResolveFast(c.singleBase, dp.Path, dp.Query)
	} else {
		pStr := dp.Path
		if r.core.inEmpty {
			pStr = r.core.static.path
		}
		if targetURL, err = wire.ResolveRequestURL(c.singleBase, pStr, nil); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
		targetURL.RawQuery = dp.Query
	}
	var prepared wire.PreparedBody
	if dp.Body != nil {
		if err = wire.ValidateValue(dp.Body); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
		if _, isStream := dp.Body.(StreamBody); isStream {
			return r.doStreamFast(ctx, c, targetURL, fromCache, dp.Headers, dp.Body)
		}
		if prepared, err = wire.PrepareBodyMode(dp.Body, c.jsonOpts, nil, ErrStreamNotSeekable, len(c.attemptMiddleware) > 0); err != nil {
			return zero, err
		}
	}
	if fromCache && (!c.stdTransport || len(c.attemptMiddleware) > 0) {
		uCopy := *targetURL
		targetURL = &uCopy
	}
	hdr := c.headers
	if !c.stdTransport || c.hasHeaders || dp.Headers != nil || prepared.ContentType != "" || len(c.attemptMiddleware) > 0 {
		hdr = buildHeaders(c.headers, dp.Headers, nil, prepared.ContentType)
	}
	if prepared.First != nil && prepared.First != http.NoBody && len(hdr) > 0 {
		hdr.Del("Content-Length")
	}
	rc := &callCtx{Context: ctx, lci: lazyCallInfo{static: &r.core.static, endpoint: c.singleEndpoint, attempt: 1}}
	var req http.Request
	req = http.Request{
		Method: r.core.static.method, URL: targetURL, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Host: targetURL.Host, Header: hdr, Body: prepared.First, ContentLength: prepared.ContentLength, GetBody: prepared.GetBody,
	}
	resp, err := c.attemptRT.RoundTrip((&req).WithContext(rc))
	if err != nil || resp == nil || ctx.Err() != nil || resp.Header == nil || resp.Body == nil {
		if resp, err = normalizeRoundTrip(ctx, ctx, resp, err); err != nil {
			return zero, err
		}
	}
	if r.core.outKind == outStructEmpty && resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.Body == http.NoBody && (resp.ContentLength <= 0 || r.core.static.method == http.MethodHead) {
		return zero, nil
	}
	return r.finishResponse(ctx, c, resp, c.singleEndpoint, targetURL, &rc.lci.own, 1, nil, nil, nil)
}

func effectiveRespLen(method string, contentLength int64) int64 {
	if method == http.MethodHead {
		return -1
	}
	return contentLength
}

func (r *Request[In, Out]) finishResponse(ctx context.Context, c *Client, resp *http.Response, endpoint string, targetURL *url.URL, corr *lazyID, attempt int, dlProg func(int64, int64), meta *ResponseMeta, af *attemptFinalizer) (Out, error) {
	var zero Out
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	method := r.core.static.method
	effURL := targetURL
	if resp.Request != nil {
		if resp.Request.Method != "" {
			method = resp.Request.Method
		}
		if resp.Request.URL != nil {
			effURL = resp.Request.URL
		}
	}
	isHead := method == http.MethodHead
	respLen := effectiveRespLen(method, resp.ContentLength)
	var urlStr string
	if meta != nil {
		if effURL != nil {
			urlStr = effURL.String()
		}
		*meta = ResponseMeta{Status: resp.StatusCode, Headers: resp.Header.Clone(), URL: urlStr, Endpoint: endpoint, Attempt: attempt, CorrelationID: corr.get()}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, err := readResponseBytes(resp.Body, respLen, c.effectiveMaxResponseBytes(), dlProg)
		if err != nil {
			if af != nil {
				finalizeAfterRead(af, resp.StatusCode, ctx, err)
			}
			if urlStr == "" && effURL != nil {
				urlStr = effURL.String()
			}
			if ctx.Err() != nil && errors.Is(err, context.Canceled) {
				if cause := context.Cause(ctx); cause != nil && !errors.Is(err, cause) {
					err = errors.Join(cause, err)
				}
			}
			if errors.Is(err, ErrBodyTooLarge) {
				return zero, errors.Join(err, makeHTTPError(resp, nil, method, urlStr, endpoint, corr.get(), attempt))
			}
			return zero, err
		}
		af.finalize(resp.StatusCode, true, wire.ClassifyHTTPStatus(resp.StatusCode), nil)
		if urlStr == "" && effURL != nil {
			urlStr = effURL.String()
		}
		return zero, makeHTTPError(resp, body, method, urlStr, endpoint, corr.get(), attempt)
	}
	if r.core.outKind == outStream {
		reader := resp.Body
		if dlProg != nil {
			reader = &wire.ProgressReader{ReadCloser: reader, Fn: dlProg, Total: resp.ContentLength}
		}
		if af != nil {
			reader = &trackedResponseBody{ReadCloser: reader, af: af, status: resp.StatusCode, parentCtx: ctx}
		}
		return any(StreamBody{Reader: reader, ContentType: headerGet(resp.Header, "Content-Type"), ContentLength: resp.ContentLength}).(Out), nil
	}
	if r.core.outKind == outStructEmpty && resp.Body == http.NoBody && (resp.ContentLength <= 0 || isHead) {
		if af != nil {
			af.finalize(resp.StatusCode, true, wire.ClassifyHTTPStatus(resp.StatusCode), nil)
		}
		return zero, nil
	}
	var out Out
	var dst any = &out
	if r.core.outKind == outStructEmpty {
		dst = &struct{}{}
	}
	err := c.decodeResponseWith(resp.Body, respLen, headerGet(resp.Header, "Content-Type"), dlProg, dst, r.core.outKind, r.core.outCanValidate)
	if af != nil {
		finalizeAfterRead(af, resp.StatusCode, ctx, err)
	}
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			if cause := context.Cause(ctx); cause != nil && !errors.Is(err, cause) {
				err = errors.Join(cause, err)
			}
		}
		return zero, err
	}
	return out, nil
}

func handleRetry(parentCtx context.Context, c *Client, policy *wire.RetryPolicy, budget *wire.RetryBudget, method string, hasBody bool, getBody func() (io.ReadCloser, error), targetURL *url.URL, corr *lazyID, endpoint string, attempt, retries int, resp *http.Response, rtErr error, af *attemptFinalizer) (bool, error) {
	if !wire.EligibleForRetry(policy, method) || retries >= policy.MaxRetries || parentCtx.Err() != nil {
		return false, nil
	}
	retryable, retryCode := false, balancer.PickFaultOK
	if rtErr != nil {
		retryable, retryCode = wire.ClassifyAttempt(parentCtx, rtErr)
	} else if slices.Contains(policy.StatusCodes, resp.StatusCode) {
		retryable, retryCode = true, wire.ClassifyHTTPStatus(resp.StatusCode)
	}
	if !retryable && policy.ShouldRetry == nil {
		return false, nil
	}
	var hdr http.Header
	status := 0
	if resp != nil {
		hdr, status = resp.Header, resp.StatusCode
	}
	delay, ra, hasRA, exceedsRA := wire.EvalRetryDelay(policy, retries, status, hdr)
	if exceedsRA && policy.ShouldRetry == nil {
		return false, nil
	}
	shouldRetry := retryable && !exceedsRA
	if policy.ShouldRetry != nil {
		var err error
		if shouldRetry, err = policy.ShouldRetry(RetryContext{
			Kind: "http", Attempt: attempt, Cause: rtErr, Retryable: shouldRetry, Method: method,
			Endpoint: endpoint, Status: status, Headers: hdr.Clone(), RetryAfter: ra, HasRetryAfter: hasRA,
		}); err != nil {
			if resp != nil {
				_ = wire.DrainAndClose(resp.Body, c.effectiveMaxDrainBytes())
			}
			af.finalize(status, parentCtx.Err() == nil, balancer.PickFaultUnreachable, err)
			return false, err
		}
		shouldRetry = shouldRetry && parentCtx.Err() == nil
		if shouldRetry && exceedsRA && policy.MaxRetryAfter > 0 && delay > policy.MaxRetryAfter {
			delay = policy.MaxRetryAfter
		}
	}
	if !shouldRetry {
		return false, nil
	}
	if dl, ok := parentCtx.Deadline(); ok && delay > 0 && time.Until(dl) <= delay {
		return false, nil
	}
	if hasBody && getBody == nil {
		cause := rtErr
		if resp != nil {
			body, _ := readResponseBytes(resp.Body, effectiveRespLen(method, resp.ContentLength), c.effectiveMaxResponseBytes(), nil)
			cause = makeHTTPError(resp, body, method, targetURL.String(), endpoint, corr.get(), attempt)
		}
		af.finalize(status, true, retryCode, cause)
		return false, errors.Join(ErrStreamNotSeekable, cause)
	}
	if !budget.AllowRetry() {
		return false, nil
	}
	if resp != nil {
		_ = wire.DrainAndClose(resp.Body, c.effectiveMaxDrainBytes())
	}
	af.finalize(status, true, retryCode, rtErr)
	return true, wire.SleepContext(parentCtx, delay)
}

func (r *Request[In, Out]) runAttempts(
	parentCtx context.Context,
	c *Client,
	o *callOptions,
	policy *wire.RetryPolicy,
	budget *wire.RetryBudget,
	corr *lazyID,
	dp wire.DirectPlacement,
	relPath, method string,
	hdr http.Header,
	firstBody io.ReadCloser,
	getBody func() (io.ReadCloser, error),
	contentLength int64,
	inReq *http.Request,
	origLogURL *url.URL,
	oneShotUsed *bool,
	trackResp bool,
	respCleanup *wire.CleanupClosers,
) (*http.Response, *attemptFinalizer, string, *url.URL, int, error) {
	var recordedBudget, firstBodyConsumed bool
	rawQ := dp.Query
	if inReq != nil && inReq.URL != nil && inReq.URL.RawQuery != dp.Query {
		rawQ = inReq.URL.RawQuery
	}
	isRedirect := inReq != nil && wire.IsRedirectHop(inReq.Context())
	hasBody := firstBody != nil && firstBody != http.NoBody
	static := &r.core.static
	effPath := relPath
	pathEdited := false
	if isRedirect && inReq.URL != nil {
		effPath = inReq.URL.Path
	} else if origLogURL != nil && inReq != nil && inReq.URL != nil && (inReq.URL.Path != origLogURL.Path || inReq.URL.RawPath != origLogURL.RawPath) {
		effPath = inReq.URL.Path
		pathEdited = true
	}
	if method != r.core.static.method || effPath != r.core.static.path {
		static = &callStatic{kind: "http", method: method, path: effPath, meta: r.core.static.meta}
	}
	stdRT := c.stdTransport && o.transport == nil
	for retries := 0; ; retries++ {
		if parentCtx.Err() != nil {
			return nil, nil, "", nil, 0, context.Cause(parentCtx)
		}
		if hasBody && getBody == nil && *oneShotUsed {
			return nil, nil, "", nil, 0, ErrStreamNotSeekable
		}
		attemptNum := retries + 1
		var pick balancer.PickResult
		var baseURL *url.URL
		var targetURL *url.URL
		var err error
		if isRedirect && inReq.URL != nil {
			uCopy := *inReq.URL
			targetURL = &uCopy
			pick.Endpoint = uCopy.Scheme + "://" + uCopy.Host
		} else if c.fastSingle {
			pick.Endpoint, baseURL = c.singleEndpoint, c.singleBase
		} else if pick, baseURL, err = c.pickEndpoint(r.core.static.meta, method, effPath, attemptNum); err != nil {
			return nil, nil, "", nil, 0, err
		}
		attemptCtx, attemptCancel := parentCtx, context.CancelFunc(nil)
		var attemptTimer *time.Timer
		if policy != nil && policy.AttemptTimeout > 0 {
			if r.core.outKind == outStream {
				var cancelCause context.CancelCauseFunc
				attemptCtx, cancelCause = context.WithCancelCause(parentCtx)
				attemptTimer = time.AfterFunc(policy.AttemptTimeout, func() {
					cancelCause(context.DeadlineExceeded)
				})
				attemptCancel = func() {
					attemptTimer.Stop()
					cancelCause(context.Canceled)
				}
			} else {
				attemptCtx, attemptCancel = context.WithTimeout(parentCtx, policy.AttemptTimeout)
			}
		}
		var af *attemptFinalizer
		if attemptCancel != nil || pick.Start != nil || pick.End != nil || pick.Done != nil {
			af = &attemptFinalizer{pick: pick, start: time.Now(), cancel: attemptCancel, endpoint: pick.Endpoint, attempt: attemptNum}
		}
		if targetURL == nil {
			if pathEdited {
				uCopy := *baseURL
				uCopy.Path = inReq.URL.Path
				uCopy.RawPath = inReq.URL.RawPath
				uCopy.RawQuery = rawQ
				targetURL = &uCopy
			} else if r.core.hasStatic && rawQ == "" {
				targetURL = r.core.cachedStaticTarget(baseURL)
				if !stdRT || len(c.attemptMiddleware) > 0 {
					uCopy := *targetURL
					targetURL = &uCopy
				}
			} else if (dp.RawPath || r.core.hasStatic) && rawQ == dp.Query {
				targetURL = wire.ResolveFast(baseURL, relPath, rawQ)
			} else if targetURL, err = wire.ResolveRequestURL(baseURL, relPath, nil); err != nil {
				af.finalize(0, false, balancer.PickFaultOK, err)
				return nil, nil, "", nil, 0, err
			} else {
				targetURL.RawQuery = rawQ
			}
		}
		if af != nil {
			af.parsedURL = targetURL
		}
		reqBody := firstBody
		if !firstBodyConsumed && hasBody {
			firstBodyConsumed, *oneShotUsed = true, getBody == nil
		} else if getBody != nil {
			if reqBody, err = getBody(); err != nil {
				af.finalize(0, false, balancer.PickFaultOK, err)
				return nil, nil, "", nil, 0, err
			}
		}
		if reqBody != nil && reqBody != http.NoBody && o.uploadProg != nil {
			reqBody = &wire.ProgressReader{ReadCloser: reqBody, Fn: o.uploadProg, Total: contentLength}
		}
		if !recordedBudget && wire.EligibleForRetry(policy, method) && (!hasBody || getBody != nil) {
			budget.RecordRequest()
			recordedBudget = true
		}
		if err := pickStart(pick); err != nil {
			_ = closeBodyErr(reqBody)
			af.finalize(0, false, balancer.PickFaultOK, err)
			return nil, nil, "", nil, 0, err
		}
		cc := &callCtx{
			Context: attemptCtx,
			lci:     lazyCallInfo{shared: corr, static: static, endpoint: pick.Endpoint, attempt: attemptNum},
		}
		var attemptReq *http.Request
		if inReq != nil {
			attemptReq = inReq.Clone(cc)
			attemptReq.URL, attemptReq.Body = targetURL, reqBody
		} else {
			reqHdr := hdr
			if len(c.attemptMiddleware) > 0 || (wire.EligibleForRetry(policy, method) && !stdRT) {
				reqHdr = hdr.Clone()
			}
			req := http.Request{
				Method: method, URL: targetURL, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
				Header: reqHdr, Body: reqBody, ContentLength: contentLength, GetBody: getBody,
			}
			attemptReq = (&req).WithContext(cc)
		}
		if reqBody != nil && reqBody != http.NoBody && len(attemptReq.Header) > 0 {
			attemptReq.Header.Del("Content-Length")
		}
		var resp *http.Response
		var rtErr error
		if attemptCtx.Err() != nil {
			_ = closeBodyErr(reqBody)
			rtErr = context.Cause(attemptCtx)
		} else {
			chain := c.attemptRT
			if o.transport != nil || chain == nil {
				baseRT := cmp.Or(o.transport, c.Transport())
				chain = wire.ApplyMiddlewares(baseRT, c.attemptMiddleware)
			}
			resp, rtErr = chain.RoundTrip(attemptReq)
		}
		if attemptTimer != nil && rtErr == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && attemptCtx.Err() == nil {
			_ = attemptTimer.Stop()
		}
		if rtErr != nil || resp == nil || parentCtx.Err() != nil || (attemptCtx != parentCtx && attemptCtx.Err() != nil) || resp.Header == nil || resp.Body == nil {
			resp, rtErr = normalizeRoundTrip(parentCtx, attemptCtx, resp, rtErr)
		}
		if rtErr == nil && resp != nil && resp.Request == nil {
			resp.Request = attemptReq
		}
		cont, rErr := handleRetry(parentCtx, c, policy, budget, method, hasBody, getBody, targetURL, corr, pick.Endpoint, attemptNum, retries, resp, rtErr, af)
		if rErr != nil {
			return nil, nil, "", nil, 0, rErr
		}
		if cont {
			continue
		}
		if rtErr != nil {
			attempted, code := wire.ClassifyAttempt(parentCtx, rtErr)
			af.finalize(0, attempted, code, rtErr)
			return nil, nil, "", nil, 0, rtErr
		}
		if trackResp && resp.Body != nil && resp.Body != http.NoBody {
			resp.Body = respCleanup.Track(resp.Body)
		}
		return resp, af, pick.Endpoint, targetURL, attemptNum, nil
	}
}

func (r *Request[In, Out]) finishSlow(ctx context.Context, c *Client, o *callOptions, finalResp *http.Response, af *attemptFinalizer, ep string, u *url.URL, corr *lazyID, att int, finalErr error) (Out, error) {
	var zero Out
	if finalErr != nil {
		if finalResp != nil {
			_ = closeBodyErr(finalResp.Body)
		}
		if af != nil {
			af.finalize(0, true, balancer.PickFaultUnreachable, finalErr)
		}
		return zero, finalErr
	}
	if finalResp == nil {
		return zero, errors.New("defgo: middleware returned nil response")
	}
	return r.finishResponse(ctx, c, finalResp, ep, u, corr, att, o.downloadProg, o.meta, af)
}

func (r *Request[In, Out]) doSlowMiddleware(
	ctx context.Context, c *Client, o *callOptions, policy *wire.RetryPolicy, budget *wire.RetryBudget,
	corr *lazyID, dp wire.DirectPlacement, relPath string, hdr http.Header, prepared wire.PreparedBody,
) (Out, error) {
	var respCleanup wire.CleanupClosers
	var transferred bool
	defer func() {
		if !transferred {
			respCleanup.CloseAll()
		}
	}()
	logURL := wire.LogicalBaseURL(c.endpoints, c.resolveEndpointURL, relPath, nil, false)
	if logURL == nil {
		logURL = &url.URL{Scheme: "https", Host: "defgo.local", Path: "/"}
	}
	logURL.RawQuery = dp.Query
	logicalReq := (&http.Request{
		Method: r.core.static.method, URL: logURL, Header: hdr,
		Body: prepared.First, ContentLength: prepared.ContentLength, GetBody: prepared.GetBody,
	}).WithContext(&callCtx{Context: ctx, lci: lazyCallInfo{shared: corr, static: &r.core.static}})
	origLogURL := *logURL
	var oneShotUsed bool
	var mu sync.Mutex
	var lastAttempt *attemptFinalizer
	var lastStatus int
	var lastEP string
	var lastURL *url.URL
	var lastAtt int
	defer func() {
		if !transferred {
			mu.Lock()
			rem, st := lastAttempt, lastStatus
			lastAttempt, lastStatus = nil, 0
			mu.Unlock()
			if rem != nil {
				rem.finalize(st, true, wire.ClassifyHTTPStatus(st), nil)
			}
		}
	}()
	logicalRT := RoundTripperFunc(func(inReq *http.Request) (*http.Response, error) {
		mu.Lock()
		prev, prevStatus := lastAttempt, lastStatus
		lastAttempt, lastStatus = nil, 0
		mu.Unlock()
		if prev != nil {
			prev.finalize(prevStatus, true, wire.ClassifyHTTPStatus(prevStatus), nil)
		}
		resp, rAF, rEP, rURL, rAtt, rErr := r.runAttempts(
			inReq.Context(), c, o, policy, budget, corr, dp, relPath, inReq.Method,
			nil, inReq.Body, inReq.GetBody, inReq.ContentLength, inReq, &origLogURL, &oneShotUsed, true, &respCleanup,
		)
		if rErr != nil {
			return nil, rErr
		}
		mu.Lock()
		lastAttempt, lastStatus, lastEP, lastURL, lastAtt = rAF, resp.StatusCode, rEP, rURL, rAtt
		mu.Unlock()
		return resp, nil
	})
	finalResp, finalErr := wire.ApplyMiddlewares(http.RoundTripper(logicalRT), c.middleware).RoundTrip(logicalReq)
	mu.Lock()
	af, st, ep, u, att := lastAttempt, lastStatus, lastEP, lastURL, lastAtt
	lastAttempt, lastStatus = nil, 0
	mu.Unlock()
	if finalErr == nil && finalResp != nil && att == 0 {
		ep, u, att = "", logURL, 1
		if finalResp.Request != nil && finalResp.Request.URL != nil {
			u = finalResp.Request.URL
		}
	}
	if finalErr != nil && af != nil && st > 0 {
		af.finalize(st, true, wire.ClassifyHTTPStatus(st), finalErr)
	}
	out, err := r.finishSlow(ctx, c, o, finalResp, af, ep, u, corr, att, finalErr)
	if r.core.outKind == outStream && err == nil {
		transferred = true
	}
	return out, err
}

func (r *Request[In, Out]) doSlow(ctx context.Context, c *Client, in In, opts []CallOption) (Out, error) {
	var zero Out
	var o callOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var dp wire.DirectPlacement
	var err error
	if !r.core.inEmpty {
		if dp, err = r.core.build(in); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
	}
	if r.core.inCanValidate {
		if err = wire.ValidateValue(in); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
	}
	var prepared wire.PreparedBody
	if dp.Body != nil {
		if err = wire.ValidateValue(dp.Body); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
		var reqCleanup wire.CleanupClosers
		defer reqCleanup.CloseAll()
		if prepared, err = wire.PrepareBody(dp.Body, c.jsonOpts, &reqCleanup, ErrStreamNotSeekable); err != nil {
			return zero, err
		}
	}
	relPath := dp.Path
	if r.core.inEmpty {
		relPath = r.core.static.path
	}
	var corr lazyID
	hdr := c.headers
	if c.hasMiddleware || !c.stdTransport || o.transport != nil || len(c.attemptMiddleware) > 0 || c.hasHeaders || dp.Headers != nil || len(o.headers) > 0 || prepared.ContentType != "" {
		hdr = buildHeaders(c.headers, dp.Headers, o.headers, prepared.ContentType)
	}
	policy, budget := cmp.Or(o.retry, c.retry), cmp.Or(o.budget, c.budget)
	if budget == nil {
		budget = wire.NewRetryBudget(nil)
	}
	if c.hasMiddleware {
		return r.doSlowMiddleware(ctx, c, &o, policy, budget, &corr, dp, relPath, hdr, prepared)
	}
	var oneShotUsed bool
	finalResp, af, ep, u, att, finalErr := r.runAttempts(
		ctx, c, &o, policy, budget, &corr, dp, relPath, r.core.static.method,
		hdr, prepared.First, prepared.GetBody, prepared.ContentLength, nil, nil, &oneShotUsed, false, nil,
	)
	return r.finishSlow(ctx, c, &o, finalResp, af, ep, u, &corr, att, finalErr)
}
