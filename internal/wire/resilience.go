package wire

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ecospec/defgo/balancer"
)

const budgetCost int64 = 1_000_000

var (
	ErrBufferExceeded = errors.New("defgo: buffer limit exceeded")
	chunkPool         = sync.Pool{New: func() any { return new([32 << 10]byte) }}
	ExtractClient     func(client any) *ClientRuntime
	PeekCallInfo      func(context.Context) (CallInfoView, bool)
)

type (
	Placement struct {
		Path, Query string
		RawPath     bool
		Headers     http.Header
		Body        any
	}
	RetryDecisionInput struct {
		Kind, Method, Endpoint string
		Attempt, Status        int
		Cause                  error
		Retryable              bool
		Headers                http.Header
		RetryAfter             time.Duration
		HasRetryAfter          bool
	}
	RetryPolicy struct {
		MaxRetries                                         int
		NoRetries, IgnoreRetryAfter                        bool
		BaseDelay, MaxDelay, MaxRetryAfter, AttemptTimeout time.Duration
		Factor, Jitter                                     float64
		Methods                                            []string
		StatusCodes                                        []int
		ShouldRetry                                        func(RetryDecisionInput) (bool, error)
		Budget                                             *RetryBudgetConfig
	}
	ClientRuntime struct {
		Transport                       http.RoundTripper
		BaseHeaders                     http.Header
		JSONOptions                     jsonv2.Options
		Retry                           *RetryPolicy
		RetryBudget                     *RetryBudget
		MaxResponseBytes, MaxDrainBytes int64
		Middleware, AttemptMiddleware   []func(http.RoundTripper) http.RoundTripper
		Endpoints                       []string
		PickEndpoint                    func(meta map[string]any, method, path string, attempt int) (balancer.PickResult, *url.URL, error)
		ResolveEndpointURL              func(baseEndpoint, path string, query url.Values, websocket bool) (*url.URL, error)
	}
	CallInfoView struct {
		Kind, Method, Path, Endpoint, CorrelationID string
		Attempt                                     int
		Meta                                        map[string]any
	}
	RetryBudgetConfig struct {
		Disabled            bool
		PercentCanRetry     float64
		MinRetriesPerSecond int64
		TTL                 time.Duration
		Now                 func() time.Duration
	}
	retryBucket struct {
		sliceID, delta int64
		used           bool
	}
	RetryBudget struct {
		mu               sync.Mutex
		disabled         bool
		now              func() time.Duration
		slice            time.Duration
		reserve, deposit int64
		depositFraction  float64
		buckets          [10]retryBucket
		fractions        [10]float64
	}
	StreamBody struct {
		Reader        io.ReadCloser
		ContentType   string
		ContentLength int64
		Rewind        func() (io.ReadCloser, error)
	}
	MultipartBody struct{ Build func(*multipart.Writer) error }
	PreparedBody  struct {
		ContentType   string
		ContentLength int64
		First         io.ReadCloser
		GetBody       func() (io.ReadCloser, error)
	}
	ByteCountReader struct {
		R             io.ReadCloser
		MaxBytes, N   int64
		Err           error
		EOF, exceeded bool
	}
	CleanupClosers struct {
		mu      sync.Mutex
		closers []io.Closer
	}
	OnceCloseTracker struct {
		io.ReadCloser
		closed atomic.Bool
	}
	nopBytesReader     struct{ bytes.Reader }
	ProgressPanicError struct{ Err error }
	ProgressReader     struct {
		io.ReadCloser
		Fn          func(int64, int64)
		Total, read int64
	}
	redirectHopCtxKey         struct{}
	crossOriginRedirectCtxKey struct{}
)

func NewCorrelationID() string {
	const hex = "0123456789abcdef"
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:8], rand.Uint64())
	binary.LittleEndian.PutUint64(b[8:], rand.Uint64())
	b[6], b[8] = (b[6]&0x0f)|0x40, (b[8]&0x3f)|0x80
	out := [36]byte{
		hex[b[0]>>4], hex[b[0]&15], hex[b[1]>>4], hex[b[1]&15], hex[b[2]>>4], hex[b[2]&15], hex[b[3]>>4], hex[b[3]&15], '-',
		hex[b[4]>>4], hex[b[4]&15], hex[b[5]>>4], hex[b[5]&15], '-',
		hex[b[6]>>4], hex[b[6]&15], hex[b[7]>>4], hex[b[7]&15], '-',
		hex[b[8]>>4], hex[b[8]&15], hex[b[9]>>4], hex[b[9]&15], '-',
		hex[b[10]>>4], hex[b[10]&15], hex[b[11]>>4], hex[b[11]&15], hex[b[12]>>4], hex[b[12]&15],
		hex[b[13]>>4], hex[b[13]&15], hex[b[14]>>4], hex[b[14]&15], hex[b[15]>>4], hex[b[15]&15],
	}
	return string(out[:])
}

func CloneRetryPolicy(r *RetryPolicy) *RetryPolicy {
	if r == nil {
		return nil
	}
	c := *r
	c.Methods, c.StatusCodes = slices.Clone(r.Methods), slices.Clone(r.StatusCodes)
	if r.Budget != nil {
		c.Budget = new(*r.Budget)
	}
	return &c
}

func NormalizeRetryPolicy(r RetryPolicy) *RetryPolicy {
	p := CloneRetryPolicy(&r)
	if p.NoRetries || p.MaxRetries < 0 {
		p.MaxRetries = 0
	} else {
		p.MaxRetries = cmp.Or(p.MaxRetries, 3)
	}
	p.BaseDelay, p.MaxDelay, p.MaxRetryAfter = cmp.Or(max(0, p.BaseDelay), time.Second), cmp.Or(max(0, p.MaxDelay), 30*time.Second), cmp.Or(max(0, p.MaxRetryAfter), time.Minute)
	if p.Factor <= 0 {
		p.Factor = 2
	}
	if p.Jitter == 0 {
		p.Jitter = .2
	} else if p.Jitter < 0 {
		p.Jitter = 0
	}
	if p.Methods == nil {
		p.Methods = []string{http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete}
	}
	for i := range p.Methods {
		p.Methods[i] = strings.ToUpper(p.Methods[i])
	}
	if p.StatusCodes == nil {
		p.StatusCodes = []int{429, 502, 503, 504}
	}
	p.Budget = cmp.Or(p.Budget, &RetryBudgetConfig{PercentCanRetry: .2, MinRetriesPerSecond: 10, TTL: 10 * time.Second})
	return p
}

func BuildRetryPolicy(r RetryPolicy, panicPrefix string) (*RetryPolicy, *RetryBudget) {
	if fn := r.ShouldRetry; fn != nil {
		r.ShouldRetry = func(in RetryDecisionInput) (ok bool, err error) {
			defer func() {
				if p := recover(); p != nil {
					ok, err = false, fmt.Errorf("%s: %v", panicPrefix, p)
				}
			}()
			return fn(in)
		}
	}
	hasBudget := r.Budget != nil
	p := NormalizeRetryPolicy(r)
	var b *RetryBudget
	if hasBudget {
		b = NewRetryBudget(p.Budget)
	}
	return p, b
}

func EligibleForRetry(p *RetryPolicy, method string) bool {
	return p != nil && !p.NoRetries && p.MaxRetries > 0 && (method == "" || slices.Contains(p.Methods, method))
}

func ApplyMiddlewares[H any, MW ~func(H) H](base H, list []MW) H {
	for _, mw := range slices.Backward(list) {
		base = mw(base)
	}
	return base
}

func MergeHeaders(dst, src http.Header) {
	for k, v := range src {
		dst[http.CanonicalHeaderKey(k)] = slices.Clone(v)
	}
}

func FinishPick(pick balancer.PickResult, d balancer.DoneInfo) {
	if pick.End != nil {
		pick.End(d)
	}
	if pick.Done != nil {
		pick.Done(d)
	}
}

func HTTPErrorResponse(status int, header http.Header, body []byte, req *http.Request) *http.Response {
	return &http.Response{StatusCode: status, Header: header.Clone(), Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: req}
}

func boundedDur(v float64, limit time.Duration) time.Duration {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if limit > 0 && v >= float64(limit) {
		return limit
	}
	if v >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(v)
}

func randUnit(rng func() float64) float64 {
	if rng == nil {
		rng = rand.Float64
	}
	if r := rng(); !math.IsNaN(r) {
		return min(math.Nextafter(1, 0), max(0, r))
	}
	return 0
}

func BackoffDelay(attempt int, base, maxDelay time.Duration, factor, jitter float64, rngFloat func() float64) time.Duration {
	if base <= 0 {
		return 0
	}
	if factor <= 0 || math.IsNaN(factor) {
		factor = 2
	}
	delay := boundedDur(float64(base)*math.Pow(factor, float64(max(attempt, 0))), maxDelay)
	if !math.IsNaN(jitter) && jitter > 0 {
		j := min(1, jitter)
		return boundedDur(float64(delay)*(1-j+2*j*randUnit(rngFloat)), maxDelay)
	}
	return delay
}

func ParseRetryAfter(val string, now time.Time, maxRetryAfter time.Duration, jitter float64, rngFloat func() float64) (delay time.Duration, ok, exceedsMax bool) {
	if val = strings.TrimSpace(val); val == "" {
		return 0, false, false
	}
	if !strings.ContainsFunc(val, func(r rune) bool { return r < '0' || r > '9' }) {
		if secs, err := strconv.ParseUint(val, 10, 64); err != nil || secs > uint64(math.MaxInt64/int64(time.Second)) {
			return time.Duration(math.MaxInt64), true, true
		} else {
			delay = time.Duration(secs) * time.Second
		}
	} else if date, err := http.ParseTime(val); err != nil {
		return 0, false, false
	} else if delay = max(date.Sub(now), 0); date.After(now.Add(time.Duration(math.MaxInt64))) {
		return delay, true, true
	}
	if maxRetryAfter > 0 && delay > maxRetryAfter {
		return delay, true, true
	}
	if !math.IsNaN(jitter) && jitter > 0 && delay > 0 {
		delay = max(delay, boundedDur(float64(delay)*(1+min(1, jitter)*randUnit(rngFloat)), maxRetryAfter))
	}
	return delay, true, false
}

func EvalRetryDelay(p *RetryPolicy, retries, status int, headers http.Header) (delay, retryAfter time.Duration, hasRA, exceedsRA bool) {
	delay = BackoffDelay(retries, p.BaseDelay, p.MaxDelay, p.Factor, p.Jitter, rand.Float64)
	if !p.IgnoreRetryAfter && headers != nil && (status == 429 || status == 503 || slices.Contains(p.StatusCodes, status)) {
		if val := headers.Get("Retry-After"); val != "" {
			if retryAfter, hasRA, exceedsRA = ParseRetryAfter(val, time.Now(), p.MaxRetryAfter, p.Jitter, rand.Float64); hasRA {
				delay = retryAfter
			}
		}
	}
	return
}

func SleepContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-t.C:
		return nil
	}
}

func IsTimeoutErr(err error) bool {
	var te interface{ Timeout() bool }
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &te) && te.Timeout())
}

func ClassifyAttempt(parentCtx context.Context, err error) (bool, balancer.PickFaultCode) {
	if parentCtx.Err() != nil {
		return false, balancer.PickFaultOK
	}
	if IsTimeoutErr(err) {
		return true, balancer.PickFaultTimeout
	}
	return true, balancer.PickFaultUnreachable
}

func ClassifyHTTPStatus(status int) balancer.PickFaultCode {
	if status == 429 || status == 502 || status == 503 || status == 504 {
		return balancer.PickFaultUnavailable
	}
	if status >= 500 {
		return balancer.PickFaultHTTP
	}
	return balancer.PickFaultOK
}

func DrainAndClose(r io.ReadCloser, maxBytes int64) error {
	if r == nil || r == http.NoBody {
		return nil
	}
	if maxBytes <= 0 {
		return r.Close()
	}
	_, err := io.Copy(io.Discard, io.LimitReader(r, maxBytes))
	return errors.Join(err, r.Close())
}

func NewByteCountReader(r io.ReadCloser, maxBytes int64) *ByteCountReader {
	return &ByteCountReader{R: r, MaxBytes: maxBytes}
}

func (r *ByteCountReader) Read(p []byte) (n int, err error) {
	if r.exceeded {
		return 0, ErrBufferExceeded
	}
	if len(p) == 0 || r.R == nil {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	if r.MaxBytes > 0 && r.N >= r.MaxBytes {
		var probe [1]byte
		if n, err = r.R.Read(probe[:]); n > 0 {
			r.exceeded = true
			return 0, ErrBufferExceeded
		}
	} else {
		if r.MaxBytes > 0 {
			p = p[:min(int64(len(p)), r.MaxBytes-r.N)]
		}
		n, err = r.R.Read(p)
		r.N += int64(n)
	}
	if errors.Is(err, io.EOF) {
		r.EOF = true
	} else if err != nil && r.Err == nil {
		r.Err = err
	}
	return n, err
}

func (r *ByteCountReader) Close() error {
	if r.R == nil {
		return nil
	}
	return r.R.Close()
}
func (c *CleanupClosers) Add(cl io.Closer) {
	c.mu.Lock()
	c.closers = append(c.closers, cl)
	c.mu.Unlock()
}
func (c *CleanupClosers) Track(r io.ReadCloser) io.ReadCloser {
	t := &OnceCloseTracker{ReadCloser: r}
	c.Add(t)
	return t
}
func (c *CleanupClosers) CloseAll() {
	c.mu.Lock()
	list := c.closers
	c.closers = nil
	c.mu.Unlock()
	for _, cl := range list {
		_ = cl.Close()
	}
}
func (t *OnceCloseTracker) Close() error {
	if t.closed.Swap(true) {
		return nil
	}
	return t.ReadCloser.Close()
}
func (nopBytesReader) Close() error { return nil }
func newBytesCloser(data []byte) io.ReadCloser {
	r := new(nopBytesReader)
	r.Reset(data)
	return r
}
func bytesBody(ct string, data []byte, replay bool) PreparedBody {
	pb := PreparedBody{ContentType: ct, ContentLength: int64(len(data)), First: newBytesCloser(data)}
	if replay {
		pb.GetBody = func() (io.ReadCloser, error) { return newBytesCloser(data), nil }
	}
	return pb
}

func WithRedirectHop(ctx context.Context) context.Context {
	return context.WithValue(ctx, redirectHopCtxKey{}, true)
}
func IsRedirectHop(ctx context.Context) bool {
	v, _ := ctx.Value(redirectHopCtxKey{}).(bool)
	return v
}
func WithCrossOriginRedirect(ctx context.Context) context.Context {
	return context.WithValue(ctx, crossOriginRedirectCtxKey{}, true)
}
func IsCrossOriginRedirect(ctx context.Context) bool {
	v, _ := ctx.Value(crossOriginRedirectCtxKey{}).(bool)
	return v
}

func buildMultipart(build func(*multipart.Writer) error, boundary string) ([]byte, string, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	if boundary != "" {
		_ = w.SetBoundary(boundary)
	}
	if err := build(w); err != nil {
		return nil, "", "", fmt.Errorf("defgo: multipart build failed: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, "", "", fmt.Errorf("defgo: multipart close failed: %w", err)
	}
	return buf.Bytes(), w.FormDataContentType(), w.Boundary(), nil
}

func PrepareBody(body any, jsonOpts jsonv2.Options, cleanup *CleanupClosers, notSeekableErr error) (PreparedBody, error) {
	return PrepareBodyMode(body, jsonOpts, cleanup, notSeekableErr, true)
}

func PrepareBodyMode(body any, jsonOpts jsonv2.Options, cleanup *CleanupClosers, notSeekableErr error, replay bool) (PreparedBody, error) {
	var ct string
	var data []byte
	switch v := body.(type) {
	case nil:
		return PreparedBody{}, nil
	case string:
		ct, data = "text/plain; charset=utf-8", []byte(v)
	case []byte:
		ct, data = "application/octet-stream", bytes.Clone(v)
	case url.Values:
		ct, data = "application/x-www-form-urlencoded", []byte(v.Encode())
	case jsontext.Value:
		ct, data = "application/json", []byte(v)
		if replay {
			data = bytes.Clone(data)
		}
	case MultipartBody:
		if v.Build == nil {
			return PreparedBody{}, errors.New("defgo: multipart builder cannot be nil")
		}
		b, mct, boundary, err := buildMultipart(v.Build, "")
		if err != nil {
			return PreparedBody{}, err
		}
		pb := bytesBody(mct, b, false)
		if replay {
			pb.GetBody = func() (io.ReadCloser, error) {
				b, _, _, err := buildMultipart(v.Build, boundary)
				if err != nil {
					return nil, err
				}
				return newBytesCloser(b), nil
			}
		}
		return pb, nil
	case StreamBody:
		return prepareStream(v, cleanup, notSeekableErr, replay)
	default:
		var err error
		if jsonOpts == nil {
			data, err = jsonv2.Marshal(body)
		} else {
			data, err = jsonv2.Marshal(body, jsonOpts)
		}
		if err != nil {
			return PreparedBody{}, fmt.Errorf("defgo: marshal request JSON: %w", err)
		}
		ct = "application/json"
	}
	return bytesBody(ct, data, replay), nil
}

func prepareStream(v StreamBody, cleanup *CleanupClosers, notSeekableErr error, replay bool) (PreparedBody, error) {
	if v.Reader == nil && v.Rewind == nil {
		return PreparedBody{}, errors.New("defgo: StreamBody requires Reader or Rewind")
	}
	pb := PreparedBody{ContentType: v.ContentType, ContentLength: v.ContentLength}
	if v.Rewind != nil {
		open := func() (io.ReadCloser, error) {
			r, err := v.Rewind()
			if r != nil {
				r = cleanup.Track(r)
			}
			if err != nil {
				return nil, fmt.Errorf("defgo: StreamBody.Rewind failed: %w", err)
			}
			if r == nil {
				return nil, errors.New("defgo: StreamBody.Rewind returned nil reader")
			}
			return r, nil
		}
		pb.GetBody = open
		if v.Reader != nil {
			pb.First = cleanup.Track(v.Reader)
			return pb, nil
		}
		var err error
		pb.First, err = open()
		return pb, err
	}
	pb.First = cleanup.Track(v.Reader)
	if seeker, ok := v.Reader.(io.Seeker); ok && replay {
		if offset, err := seeker.Seek(0, io.SeekCurrent); err == nil {
			pb.First = io.NopCloser(v.Reader)
			pb.GetBody = func() (io.ReadCloser, error) {
				if _, err := seeker.Seek(offset, io.SeekStart); err != nil {
					return nil, fmt.Errorf("%w: %w", notSeekableErr, err)
				}
				return io.NopCloser(v.Reader), nil
			}
		}
	}
	return pb, nil
}

func (e ProgressPanicError) Error() string { return e.Err.Error() }
func (e ProgressPanicError) Unwrap() error { return e.Err }

func (r *ProgressReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.read += int64(n)
		var pErr error
		func() {
			defer func() {
				if p := recover(); p != nil {
					pErr = ProgressPanicError{Err: fmt.Errorf("defgo: progress observer panic: %v", p)}
				}
			}()
			r.Fn(r.read, r.Total)
		}()
		if pErr != nil {
			return n, pErr
		}
	}
	return n, err
}

func WrapBodyReadError(err error, limited *ByteCountReader, length int64, tooLargeErr error) error {
	if errors.Is(err, ErrBufferExceeded) {
		return fmt.Errorf("%w: %w", tooLargeErr, err)
	}
	if _, ok := errors.AsType[ProgressPanicError](err); ok {
		return err
	}
	if limited.Err != nil {
		return limited.Err
	}
	if (limited.EOF || errors.Is(err, io.EOF)) && length > 0 && limited.N < length {
		return io.ErrUnexpectedEOF
	}
	return err
}

func ReadBoundedBytes(body io.ReadCloser, length, limit int64, progress func(int64, int64), tooLargeErr error) ([]byte, error) {
	if progress != nil {
		body = &ProgressReader{ReadCloser: body, Fn: progress, Total: length}
	}
	limited, chunk := NewByteCountReader(body, limit), chunkPool.Get().(*[32 << 10]byte)
	defer chunkPool.Put(chunk)
	var buf bytes.Buffer
	if length > 0 && (limit <= 0 || length <= limit) {
		buf.Grow(int(min(length, 64<<10)))
	}
	for {
		n, err := limited.Read(chunk[:])
		buf.Write(chunk[:n])
		if err != nil {
			if errors.Is(err, io.EOF) && (length <= 0 || limited.N >= length) {
				return buf.Bytes(), nil
			}
			return nil, WrapBodyReadError(err, limited, length, tooLargeErr)
		}
		if n == 0 {
			return nil, io.ErrNoProgress
		}
	}
}

func NewRetryBudget(cfg *RetryBudgetConfig) *RetryBudget {
	var c RetryBudgetConfig
	if cfg != nil {
		c = *cfg
	}
	if c.PercentCanRetry == 0 || math.IsNaN(c.PercentCanRetry) || math.IsInf(c.PercentCanRetry, 0) {
		c.PercentCanRetry = .2
	}
	c.MinRetriesPerSecond, c.TTL = cmp.Or(max(0, c.MinRetriesPerSecond), 10), cmp.Or(max(0, c.TTL), 10*time.Second)
	if c.Now == nil {
		t0 := time.Now()
		c.Now = func() time.Duration { return time.Since(t0) }
	}
	clamp := func(v float64) int64 {
		if v >= float64(math.MaxInt64) {
			return math.MaxInt64
		}
		return int64(v)
	}
	rb := &RetryBudget{disabled: c.Disabled, now: c.Now, slice: max(time.Nanosecond, c.TTL/10), reserve: clamp(float64(c.MinRetriesPerSecond) * c.TTL.Seconds() * float64(budgetCost))}
	if c.PercentCanRetry > 0 {
		tokens := c.PercentCanRetry * float64(budgetCost)
		if rb.deposit = clamp(tokens); rb.deposit < math.MaxInt64 {
			rb.depositFraction = tokens - float64(rb.deposit)
		}
	}
	return rb
}

func addBudgetTokens(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func (rb *RetryBudget) balance() (*retryBucket, int64) {
	id, bal, frac := int64(max(0, rb.now())/rb.slice), rb.reserve, 0.0
	for i := range rb.buckets {
		if b := &rb.buckets[i]; b.used && (b.sliceID > id || id-b.sliceID >= 10) {
			*b, rb.fractions[i] = retryBucket{}, 0
		}
		bal, frac = addBudgetTokens(bal, rb.buckets[i].delta), frac+rb.fractions[i]
	}
	b := &rb.buckets[id%10]
	if !b.used {
		*b = retryBucket{sliceID: id, used: true}
	}
	return b, addBudgetTokens(bal, int64(frac))
}

func (rb *RetryBudget) RecordRequest() {
	if rb == nil || rb.disabled {
		return
	}
	rb.mu.Lock()
	b, _ := rb.balance()
	frac := rb.fractions[b.sliceID%10] + rb.depositFraction
	whole := int64(frac)
	b.delta, rb.fractions[b.sliceID%10] = addBudgetTokens(addBudgetTokens(b.delta, rb.deposit), whole), frac-float64(whole)
	rb.mu.Unlock()
}

func (rb *RetryBudget) AllowRetry() bool {
	if rb == nil || rb.disabled {
		return true
	}
	rb.mu.Lock()
	b, bal := rb.balance()
	ok := bal >= budgetCost
	if ok {
		b.delta = addBudgetTokens(b.delta, -budgetCost)
	}
	rb.mu.Unlock()
	return ok
}
