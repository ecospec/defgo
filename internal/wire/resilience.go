package wire

import (
	"bytes"
	"context"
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

var (
	ErrBufferExceeded = errors.New("defgo: buffer limit exceeded")
	chunkPool         = sync.Pool{New: func() any { return new([32 << 10]byte) }}
)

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

func hasRetryStatusCode(codes []int, status int) bool {
	return slices.Contains(codes, status)
}

func EvalRetryDelay(p *RetryPolicy, retries, status int, headers http.Header) (delay, retryAfter time.Duration, hasRA, exceedsRA bool) {
	delay = BackoffDelay(retries, p.BaseDelay, p.MaxDelay, p.Factor, p.Jitter, rand.Float64)
	if !p.IgnoreRetryAfter && (status == 429 || status == 503 || hasRetryStatusCode(p.StatusCodes, status)) && headers != nil {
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

type ByteCountReader struct {
	R             io.ReadCloser
	MaxBytes, N   int64
	Err           error
	EOF, exceeded bool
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

type CleanupClosers struct {
	mu      sync.Mutex
	closers []io.Closer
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

type OnceCloseTracker struct {
	io.ReadCloser
	closed atomic.Bool
}

func (t *OnceCloseTracker) Close() error {
	if t.closed.Swap(true) {
		return nil
	}
	return t.ReadCloser.Close()
}

type StreamBody struct {
	Reader        io.ReadCloser
	ContentType   string
	ContentLength int64
	Rewind        func() (io.ReadCloser, error)
}

type MultipartBody struct{ Build func(*multipart.Writer) error }

type PreparedBody struct {
	ContentType   string
	ContentLength int64
	First         io.ReadCloser
	GetBody       func() (io.ReadCloser, error)
}

type nopBytesReader struct{ bytes.Reader }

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

type redirectHopCtxKey struct{}

type crossOriginRedirectCtxKey struct{}

// WithRedirectHop marks ctx as a redirect hop initiated by middleware.Redirects.
func WithRedirectHop(ctx context.Context) context.Context {
	return context.WithValue(ctx, redirectHopCtxKey{}, true)
}

// IsRedirectHop reports whether ctx carries a redirect-hop marker.
func IsRedirectHop(ctx context.Context) bool {
	v, _ := ctx.Value(redirectHopCtxKey{}).(bool)
	return v
}

// WithCrossOriginRedirect marks ctx as having crossed origins or downgraded schemes during a redirect chain.
func WithCrossOriginRedirect(ctx context.Context) context.Context {
	return context.WithValue(ctx, crossOriginRedirectCtxKey{}, true)
}

// IsCrossOriginRedirect reports whether ctx carries a cross-origin or scheme-downgrade redirect marker.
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

type ProgressPanicError struct{ Err error }

func (e ProgressPanicError) Error() string { return e.Err.Error() }
func (e ProgressPanicError) Unwrap() error { return e.Err }

type ProgressReader struct {
	io.ReadCloser
	Fn          func(int64, int64)
	Total, read int64
}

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
