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
	build                             func(In) (wire.Placement, error)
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
	build, inEmpty, err := wire.Compile[In](path, upper, wire.BodyTypes{
		Stream: reflect.TypeFor[StreamBody](), Multipart: reflect.TypeFor[MultipartBody](),
		MakeMultipart: func(build func(*multipart.Writer) error) any { return MultipartBody{Build: build} },
	})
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
	pick, d := f.pick, balancer.DoneInfo{Attempted: attempted, Code: code, Status: status, Duration: time.Since(f.start), Err: cause}
	f.mu.Unlock()
	wire.FinishPick(pick, d)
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
	alreadyPickDone := f.pickDone
	f.finished, f.pickDone = true, true
	cancel, pick, d := f.cancel, f.pick, balancer.DoneInfo{Attempted: attempted, Code: code, Status: status, Duration: time.Since(f.start), Err: cause}
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if !alreadyPickDone {
		wire.FinishPick(pick, d)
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
	cause := err
	if parentCtx.Err() != nil {
		cause = context.Cause(parentCtx)
	} else if attemptCtx != parentCtx && attemptCtx.Err() != nil {
		cause = context.Cause(attemptCtx)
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
	switch {
	case r == nil || r.core == nil:
		return zero, errors.New("defgo: nil request")
	case c == nil:
		return zero, errors.New("defgo: nil client")
	case ctx == nil:
		return zero, errors.New("defgo: nil context")
	case len(opts) == 0 && c.fastSingle && !c.hasMiddleware && !wire.EligibleForRetry(c.retry, r.core.static.method) && !c.hasAttemptTimeout:
		return r.doFast(ctx, c, in)
	}
	return r.doSlow(ctx, c, in, opts)
}

func (r *Request[In, Out]) doFast(ctx context.Context, c *Client, in In) (Out, error) {
	var (
		zero Out
		dp   wire.Placement
		err  error
	)
	if err = ctx.Err(); err != nil {
		return zero, context.Cause(ctx)
	}
	if !r.core.inEmpty {
		dp, err = r.core.build(in)
	}
	if err == nil && r.core.inCanValidate {
		err = wire.ValidateValue(in)
	}
	if err != nil {
		closeUnpreparedStream(dp.Body)
		return zero, err
	}
	targetURL, fromCache, err := r.resolveTarget(c.singleBase, dp, dp.Path, r.core.inEmpty)
	if err != nil {
		closeUnpreparedStream(dp.Body)
		return zero, err
	}
	var prepared wire.PreparedBody
	if dp.Body != nil {
		if err = wire.ValidateValue(dp.Body); err != nil {
			closeUnpreparedStream(dp.Body)
			return zero, err
		}
		var cleanup *wire.CleanupClosers
		if _, isStream := dp.Body.(StreamBody); isStream {
			var sc wire.CleanupClosers
			cleanup = &sc
			defer sc.CloseAll()
		}
		if prepared, err = wire.PrepareBodyMode(dp.Body, c.jsonOpts, cleanup, ErrStreamNotSeekable, len(c.attemptMiddleware) > 0); err != nil {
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
	rc := &fastCallCtx{Context: ctx, static: &r.core.static, endpoint: c.singleEndpoint}
	req := (&http.Request{
		Method: r.core.static.method, URL: targetURL, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Host: targetURL.Host, Header: hdr, Body: prepared.First, ContentLength: prepared.ContentLength, GetBody: prepared.GetBody,
	}).WithContext(rc)
	resp, err := c.attemptRT.RoundTrip(req)
	if err == nil && resp != nil && r.core.outKind == outStructEmpty && resp.StatusCode >= 200 && resp.StatusCode < 300 &&
		(resp.Body == nil || resp.Body == http.NoBody) && (resp.ContentLength <= 0 || r.core.static.method == http.MethodHead) && ctx.Err() == nil {
		return zero, nil
	}
	if err != nil || resp == nil || ctx.Err() != nil || resp.Header == nil || resp.Body == nil {
		if resp, err = normalizeRoundTrip(ctx, ctx, resp, err); err != nil {
			return zero, err
		}
	}
	return r.finishResponse(ctx, c, resp, c.singleEndpoint, targetURL, &rc.own, 1, nil, nil, nil)
}

func effectiveRespLen(method string, contentLength int64) int64 {
	if method == http.MethodHead {
		return -1
	}
	return contentLength
}
func (r *Request[In, Out]) resolveTarget(base *url.URL, dp wire.Placement, relPath string, inEmpty bool) (*url.URL, bool, error) {
	if r.core.hasStatic && dp.Query == "" {
		return r.core.cachedStaticTarget(base), true, nil
	}
	if dp.RawPath {
		return wire.ResolveFast(base, dp.Path, dp.Query), false, nil
	}
	if inEmpty {
		relPath = r.core.static.path
	}
	u, err := wire.ResolveRequestURL(base, relPath, nil)
	if err != nil {
		return nil, false, err
	}
	u.RawQuery = dp.Query
	return u, false, nil
}
func joinCtxCause(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		if cause := context.Cause(ctx); cause != nil && !errors.Is(err, cause) {
			return errors.Join(cause, err)
		}
	}
	return err
}

func (r *Request[In, Out]) finishResponse(ctx context.Context, c *Client, resp *http.Response, endpoint string, targetURL *url.URL, corr *lazyID, attempt int, dlProg func(int64, int64), meta *ResponseMeta, af *attemptFinalizer) (Out, error) {
	var zero Out
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	method, effURL := r.core.static.method, targetURL
	if resp.Request != nil {
		method = cmp.Or(resp.Request.Method, method)
		effURL = cmp.Or(resp.Request.URL, effURL)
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
		if urlStr == "" && effURL != nil {
			urlStr = effURL.String()
		}
		if err != nil {
			finalizeBody(af, resp.StatusCode, ctx, err, balancer.PickFaultUnreachable, false)
			err = joinCtxCause(ctx, err)
			if errors.Is(err, ErrBodyTooLarge) {
				return zero, errors.Join(err, makeHTTPError(resp, nil, method, urlStr, endpoint, corr.get(), attempt))
			}
			return zero, err
		}
		af.finalize(resp.StatusCode, true, wire.ClassifyHTTPStatus(resp.StatusCode), nil)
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
		af.finalize(resp.StatusCode, true, wire.ClassifyHTTPStatus(resp.StatusCode), nil)
		return zero, nil
	}
	var out Out
	var dst any = &out
	if r.core.outKind == outStructEmpty {
		dst = &struct{}{}
	}
	err := c.decodeResponseWith(resp.Body, respLen, headerGet(resp.Header, "Content-Type"), dlProg, dst, r.core.outKind, r.core.outCanValidate)
	code := balancer.PickFaultUnreachable
	if err == nil {
		code = wire.ClassifyHTTPStatus(resp.StatusCode)
	}
	finalizeBody(af, resp.StatusCode, ctx, err, code, false)
	if err != nil {
		return zero, joinCtxCause(ctx, err)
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
	parentCtx context.Context, c *Client, o *callOptions, policy *wire.RetryPolicy, budget *wire.RetryBudget, corr *lazyID,
	dp wire.Placement, relPath, method string, hdr http.Header, firstBody io.ReadCloser, getBody func() (io.ReadCloser, error),
	contentLength int64, inReq *http.Request, origLogURL *url.URL, oneShotUsed *bool, trackResp bool, respCleanup *wire.CleanupClosers,
) (*http.Response, *attemptFinalizer, string, *url.URL, int, error) {
	var (
		recordedBudget, firstBodyConsumed bool
		rawQ                              = dp.Query
		isRedirect                        = inReq != nil && wire.IsRedirectHop(inReq.Context())
		hasBody                           = firstBody != nil && firstBody != http.NoBody
		static                            = &r.core.static
		effPath                           = relPath
		pathEdited                        bool
		stdRT                             = c.stdTransport && o.transport == nil
	)
	if inReq != nil && inReq.URL != nil && inReq.URL.RawQuery != dp.Query {
		rawQ = inReq.URL.RawQuery
	}
	if isRedirect && inReq.URL != nil {
		effPath = inReq.URL.Path
	} else if origLogURL != nil && inReq != nil && inReq.URL != nil && (inReq.URL.Path != origLogURL.Path || inReq.URL.RawPath != origLogURL.RawPath) {
		effPath, pathEdited = inReq.URL.Path, true
	}
	if method != r.core.static.method || effPath != r.core.static.path {
		static = &callStatic{kind: "http", method: method, path: effPath, meta: r.core.static.meta}
	}
	for retries := 0; ; retries++ {
		if parentCtx.Err() != nil {
			return nil, nil, "", nil, 0, context.Cause(parentCtx)
		}
		if hasBody && getBody == nil && *oneShotUsed {
			return nil, nil, "", nil, 0, ErrStreamNotSeekable
		}
		var (
			attemptNum         = retries + 1
			pick               balancer.PickResult
			baseURL, targetURL *url.URL
			err                error
		)
		if isRedirect && inReq.URL != nil {
			uCopy := *inReq.URL
			targetURL, pick.Endpoint = &uCopy, uCopy.Scheme+"://"+uCopy.Host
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
				attemptTimer = time.AfterFunc(policy.AttemptTimeout, func() { cancelCause(context.DeadlineExceeded) })
				attemptCancel = func() { attemptTimer.Stop(); cancelCause(context.Canceled) }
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
				uCopy.Path, uCopy.RawPath, uCopy.RawQuery = inReq.URL.Path, inReq.URL.RawPath, rawQ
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
			if len(c.attemptMiddleware) > 0 || !stdRT {
				if len(hdr) == 0 {
					reqHdr = make(http.Header)
				} else if len(c.attemptMiddleware) > 0 || wire.EligibleForRetry(policy, method) {
					reqHdr = hdr.Clone()
				}
			}
			attemptReq = (&http.Request{
				Method: method, URL: targetURL, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
				Header: reqHdr, Body: reqBody, ContentLength: contentLength, GetBody: getBody,
			}).WithContext(cc)
		}
		if reqBody != nil && reqBody != http.NoBody && len(attemptReq.Header) > 0 {
			attemptReq.Header.Del("Content-Length")
		}
		var (
			resp  *http.Response
			rtErr error
		)
		if attemptCtx.Err() != nil {
			_ = closeBodyErr(reqBody)
			rtErr = context.Cause(attemptCtx)
		} else {
			chain := c.attemptRT
			if o.transport != nil || chain == nil {
				chain = wire.ApplyMiddlewares(cmp.Or(o.transport, c.Transport()), c.attemptMiddleware)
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
		if cont, rErr := handleRetry(parentCtx, c, policy, budget, method, hasBody, getBody, targetURL, corr, pick.Endpoint, attemptNum, retries, resp, rtErr, af); rErr != nil {
			return nil, nil, "", nil, 0, rErr
		} else if cont {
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
	corr *lazyID, dp wire.Placement, relPath string, hdr http.Header, prepared wire.PreparedBody,
) (Out, error) {
	logURL := cmp.Or(wire.LogicalBaseURL(c.endpoints, c.resolveEndpointURL, relPath, nil, false), &url.URL{Scheme: "https", Host: "defgo.local", Path: "/"})
	logURL.RawQuery = dp.Query
	logicalReq := (&http.Request{
		Method: r.core.static.method, URL: logURL, Header: hdr,
		Body: prepared.First, ContentLength: prepared.ContentLength, GetBody: prepared.GetBody,
	}).WithContext(&callCtx{Context: ctx, lci: lazyCallInfo{shared: corr, static: &r.core.static}})
	type attemptState struct {
		af     *attemptFinalizer
		status int
		ep     string
		u      *url.URL
		att    int
	}
	var (
		mu                       sync.Mutex
		respCleanup              wire.CleanupClosers
		transferred, oneShotUsed bool
		origLogURL               = *logURL
		last                     attemptState
	)
	takeLast := func() attemptState { mu.Lock(); st := last; last.af, last.status = nil, 0; mu.Unlock(); return st }
	defer func() {
		if !transferred {
			if rem := takeLast(); rem.af != nil {
				rem.af.finalize(rem.status, true, wire.ClassifyHTTPStatus(rem.status), nil)
			}
			respCleanup.CloseAll()
		}
	}()
	logicalRT := RoundTripperFunc(func(inReq *http.Request) (*http.Response, error) {
		if prev := takeLast(); prev.af != nil {
			prev.af.finalize(prev.status, true, wire.ClassifyHTTPStatus(prev.status), nil)
		}
		resp, rAF, rEP, rURL, rAtt, rErr := r.runAttempts(
			inReq.Context(), c, o, policy, budget, corr, dp, relPath, inReq.Method,
			nil, inReq.Body, inReq.GetBody, inReq.ContentLength, inReq, &origLogURL, &oneShotUsed, true, &respCleanup,
		)
		if rErr != nil {
			return nil, rErr
		}
		mu.Lock()
		last = attemptState{af: rAF, status: resp.StatusCode, ep: rEP, u: rURL, att: rAtt}
		mu.Unlock()
		return resp, nil
	})
	finalResp, finalErr := wire.ApplyMiddlewares(http.RoundTripper(logicalRT), c.middleware).RoundTrip(logicalReq)
	st := takeLast()
	if finalErr == nil && finalResp != nil && st.att == 0 {
		st.ep, st.u, st.att = "", logURL, 1
		if finalResp.Request != nil && finalResp.Request.URL != nil {
			st.u = finalResp.Request.URL
		}
	}
	if finalErr != nil && st.af != nil && st.status > 0 {
		st.af.finalize(st.status, true, wire.ClassifyHTTPStatus(st.status), finalErr)
	}
	out, err := r.finishSlow(ctx, c, o, finalResp, st.af, st.ep, st.u, corr, st.att, finalErr)
	if r.core.outKind == outStream && err == nil {
		transferred = true
	}
	return out, err
}

func (r *Request[In, Out]) doSlow(ctx context.Context, c *Client, in In, opts []CallOption) (Out, error) {
	var (
		zero    Out
		o       callOptions
		dp      wire.Placement
		err     error
		oneShot bool
		corr    lazyID
	)
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if !r.core.inEmpty {
		dp, err = r.core.build(in)
	}
	if err == nil && r.core.inCanValidate {
		err = wire.ValidateValue(in)
	}
	if err != nil {
		closeUnpreparedStream(dp.Body)
		return zero, err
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
	hdr := c.headers
	if c.hasMiddleware || c.hasHeaders || dp.Headers != nil || len(o.headers) > 0 || prepared.ContentType != "" {
		hdr = buildHeaders(c.headers, dp.Headers, o.headers, prepared.ContentType)
	}
	policy, budget := cmp.Or(o.retry, c.retry), cmp.Or(o.budget, c.budget)
	if budget == nil {
		budget = wire.NewRetryBudget(nil)
	}
	if c.hasMiddleware {
		return r.doSlowMiddleware(ctx, c, &o, policy, budget, &corr, dp, relPath, hdr, prepared)
	}
	finalResp, af, ep, u, att, finalErr := r.runAttempts(
		ctx, c, &o, policy, budget, &corr, dp, relPath, r.core.static.method,
		hdr, prepared.First, prepared.GetBody, prepared.ContentLength, nil, nil, &oneShot, false, nil,
	)
	return r.finishSlow(ctx, c, &o, finalResp, af, ep, u, &corr, att, finalErr)
}
