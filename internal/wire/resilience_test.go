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
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ecospec/defgo/balancer"
)

func TestBackoffDelay(t *testing.T) {
	for _, tt := range []struct {
		name                   string
		attempt                int
		base, limit            time.Duration
		factor, jitter, random float64
		want                   time.Duration
	}{
		{"initial", 0, time.Second, 0, 2, 0, 0, time.Second},
		{"exponential", 3, time.Second, 0, 2, 0, 0, 8 * time.Second},
		{"cap", 3, time.Second, 5 * time.Second, 2, 0, 0, 5 * time.Second},
		{"negative attempt", -3, time.Second, 0, 2, 0, 0, time.Second},
		{"zero base", 3, 0, 0, 2, 0, 0, 0},
		{"negative base", 3, -1, 0, 2, 0, 0, 0},
		{"default factor", 2, time.Second, 0, 0, 0, 0, 4 * time.Second},
		{"negative factor", 2, time.Second, 0, -1, 0, 0, 4 * time.Second},
		{"NaN factor", 2, time.Second, 0, math.NaN(), 0, 0, 4 * time.Second},
		{"lower jitter", 0, time.Second, 0, 2, .5, 0, 500 * time.Millisecond},
		{"middle jitter", 0, time.Second, 0, 2, .5, .5, time.Second},
		{"upper jitter", 0, time.Second, 0, 2, .5, .75, 1250 * time.Millisecond},
		{"jitter cap", 0, time.Second, time.Second, 2, 1, .99, time.Second},
		{"negative jitter", 0, time.Second, 0, 2, -1, .5, time.Second},
		{"NaN jitter", 0, time.Second, 0, 2, math.NaN(), .5, time.Second},
		{"clamped jitter", 0, time.Second, 0, 2, 5, 0, 0},
		{"negative RNG", 0, time.Second, 0, 2, .5, -10, 500 * time.Millisecond},
		{"NaN RNG", 0, time.Second, 0, 2, .5, math.NaN(), 500 * time.Millisecond},
		{"overflow", 10000, time.Second, 0, 2, 0, 0, time.Duration(math.MaxInt64)},
		{"overflow cap", 10000, time.Second, time.Minute, 2, 0, 0, time.Minute},
		{"infinite factor", 1, time.Second, time.Minute, math.Inf(1), 0, 0, time.Minute},
		{"decay", 2, time.Second, 0, .5, 0, 0, 250 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := BackoffDelay(tt.attempt, tt.base, tt.limit, tt.factor, tt.jitter, func() float64 { return tt.random })
			if got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
	for _, random := range []float64{-1, 0, .5, 1, 2, math.NaN(), math.Inf(1), math.Inf(-1)} {
		got := BackoffDelay(10000, time.Second, time.Minute, 2, 1, func() float64 { return random })
		if got < 0 || got > time.Minute {
			t.Fatalf("unbounded result: %v", got)
		}
	}
	for range 100 {
		if got := BackoffDelay(1, time.Second, 3*time.Second, 2, 1, nil); got < 0 || got > 3*time.Second {
			t.Fatal(got)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		input       string
		want        time.Duration
		ok, exceeds bool
	}{
		{"", 0, false, false}, {"  ", 0, false, false},
		{"0", 0, true, false}, {" 5 ", 5 * time.Second, true, false}, {"0005", 5 * time.Second, true, false},
		{"-1", 0, false, false}, {"+1", 0, false, false}, {"1.5", 0, false, false}, {"1e2", 0, false, false}, {"５", 0, false, false}, {"abc", 0, false, false},
		{"9223372037", time.Duration(math.MaxInt64), true, true},
		{"9223372036854775808", time.Duration(math.MaxInt64), true, true},
		{"9999999999999999999999999999999", time.Duration(math.MaxInt64), true, true},
		{now.Add(5 * time.Second).Format(http.TimeFormat), 5 * time.Second, true, false},
		{now.Add(5 * time.Second).Format(time.RFC850), 5 * time.Second, true, false},
		{now.Add(5 * time.Second).Format(time.ANSIC), 5 * time.Second, true, false},
		{now.Add(-time.Second).Format(http.TimeFormat), 0, true, false},
		{"Tue, 01 Dec 9999 12:00:00 GMT", time.Duration(math.MaxInt64), true, true},
	} {
		t.Run(tt.input, func(t *testing.T) {
			delay, ok, exceeds := ParseRetryAfter(tt.input, now, 0, 0, nil)
			if delay != tt.want || ok != tt.ok || exceeds != tt.exceeds {
				t.Fatalf("got (%v,%v,%v), want (%v,%v,%v)", delay, ok, exceeds, tt.want, tt.ok, tt.exceeds)
			}
		})
	}
	for _, input := range []string{"5", now.Add(5 * time.Second).Format(http.TimeFormat)} {
		delay, ok, exceeds := ParseRetryAfter(input, now, 4*time.Second, 1, func() float64 { t.Fatal("jitter called for rejected delay"); return 0 })
		if delay != 5*time.Second || !ok || !exceeds {
			t.Fatal(delay, ok, exceeds)
		}
	}
	for _, random := range []float64{-1, 0, .5, 1, 2, math.NaN(), math.Inf(1)} {
		delay, ok, exceeds := ParseRetryAfter("5", now, 6*time.Second, 1, func() float64 { return random })
		if delay < 5*time.Second || delay > 6*time.Second || !ok || exceeds {
			t.Fatal(delay, ok, exceeds)
		}
	}
	delay, ok, exceeds := ParseRetryAfter("5", now, 0, .5, func() float64 { return .5 })
	if delay != 6250*time.Millisecond || !ok || exceeds {
		t.Fatal(delay, ok, exceeds)
	}
	delay, ok, exceeds = ParseRetryAfter("5", now, 5*time.Second, 1, nil)
	if delay != 5*time.Second || !ok || exceeds {
		t.Fatal(delay, ok, exceeds)
	}
}

type trackedReader struct {
	reader            io.Reader
	readErr, closeErr error
	read, calls       int
	closed            bool
}

func (r *trackedReader) Read(p []byte) (int, error) {
	r.calls++
	if r.readErr != nil {
		return 0, r.readErr
	}
	n, err := r.reader.Read(p)
	r.read += n
	return n, err
}
func (r *trackedReader) Close() error { r.closed = true; return r.closeErr }

func TestDrainAndClose(t *testing.T) {
	if err := DrainAndClose(nil, 100); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int64{-1, 0, 3, 100} {
		r := &trackedReader{reader: strings.NewReader("abcdef")}
		if err := DrainAndClose(r, limit); err != nil || !r.closed {
			t.Fatalf("close: %v", err)
		}
		want := int(min(max(limit, 0), 6))
		if r.read != want || (limit <= 0 && r.calls != 0) {
			t.Fatalf("limit %d read %d bytes in %d calls", limit, r.read, r.calls)
		}
	}
	readErr, closeErr := errors.New("read"), errors.New("close")
	r := &trackedReader{readErr: readErr, closeErr: closeErr}
	err := DrainAndClose(r, 10)
	if !r.closed || !errors.Is(err, readErr) || !errors.Is(err, closeErr) {
		t.Fatalf("joined error: %v", err)
	}
	r = &trackedReader{closeErr: closeErr}
	if err := DrainAndClose(r, 0); !errors.Is(err, closeErr) || r.calls != 0 {
		t.Fatal(err)
	}
}

func TestByteCountReader(t *testing.T) {
	for _, tt := range []struct {
		input    string
		limit    int64
		want     string
		exceeded bool
	}{
		{"abc", 3, "abc", false}, {"abcd", 3, "abc", true}, {"ab", 3, "ab", false},
		{"", 3, "", false}, {"abcd", 0, "abcd", false}, {"abcd", -1, "abcd", false},
	} {
		t.Run(fmt.Sprintf("%s/%d", tt.input, tt.limit), func(t *testing.T) {
			underlying := &trackedReader{reader: strings.NewReader(tt.input)}
			r := NewByteCountReader(underlying, tt.limit)
			var out strings.Builder
			_, err := io.Copy(&out, r)
			if out.String() != tt.want || errors.Is(err, ErrBufferExceeded) != tt.exceeded || (!tt.exceeded && err != nil) || r.N != int64(len(tt.want)) {
				t.Fatalf("got %q, N=%d, err=%v", out.String(), r.N, err)
			}
			if tt.exceeded {
				calls := underlying.calls
				for range 2 {
					n, err := r.Read(make([]byte, 8))
					if n != 0 || !errors.Is(err, ErrBufferExceeded) || underlying.calls != calls {
						t.Fatal("limit did not latch")
					}
				}
			}
			if err := r.Close(); err != nil || !underlying.closed {
				t.Fatal("underlying not closed")
			}
		})
	}
	r := NewByteCountReader(nil, 0)
	if n, err := r.Read(nil); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := r.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatal(n, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("IO failure")
	r = &ByteCountReader{R: &trackedReader{readErr: boom, closeErr: boom}, MaxBytes: 1, N: 1}
	if n, err := r.Read(make([]byte, 1)); n != 0 || !errors.Is(err, boom) {
		t.Fatal(n, err)
	}
	if err := r.Close(); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

type timeoutNetErr struct{ timeout bool }

func (e timeoutNetErr) Error() string   { return "timeout" }
func (e timeoutNetErr) Timeout() bool   { return e.timeout }
func (e timeoutNetErr) Temporary() bool { return false }

type errReadSeeker struct {
	*strings.Reader
	closed  bool
	seekErr error
}

func (s *errReadSeeker) Close() error { s.closed = true; return nil }
func (s *errReadSeeker) Seek(off int64, whence int) (int64, error) {
	if s.seekErr != nil && whence == io.SeekStart {
		return 0, s.seekErr
	}
	return s.Reader.Seek(off, whence)
}

type failWriter struct{ err error }

func (f failWriter) Write([]byte) (int, error) { return 0, f.err }

type closeCountReader struct {
	io.Reader
	closes int
}

func (c *closeCountReader) Close() error { c.closes++; return nil }

type zeroProgressReader struct{}

func (z *zeroProgressReader) Read([]byte) (int, error) { return 0, nil }
func (z *zeroProgressReader) Close() error             { return nil }

func TestResilienceHelpers(t *testing.T) {
	p := NormalizeRetryPolicy(RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: time.Second, MaxRetryAfter: time.Second, Jitter: -1})
	d, ra, hasRA, exceedsRA := EvalRetryDelay(p, 0, 503, http.Header{"Retry-After": {"0"}})
	if d != 0 || ra != 0 || !hasRA || exceedsRA {
		t.Fatalf("EvalRetryDelay = %v, %v, %v, %v", d, ra, hasRA, exceedsRA)
	}
	for _, hdr := range []http.Header{nil, {}, {"Retry-After": {""}}, {"Retry-After": {"   "}}} {
		d, ra, hasRA, exceedsRA = EvalRetryDelay(p, 0, 503, hdr)
		if d != time.Millisecond || ra != 0 || hasRA || exceedsRA {
			t.Fatalf("EvalRetryDelay(%v) = %v, %v, %v, %v", hdr, d, ra, hasRA, exceedsRA)
		}
	}
	if err := SleepContext(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	for range 16 {
		if err := SleepContext(t.Context(), time.Microsecond); err != nil {
			t.Fatal(err)
		}
	}
	canceled, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("stop")
	cancel(cause)
	if err := SleepContext(canceled, time.Second); !errors.Is(err, cause) {
		t.Fatalf("SleepContext canceled = %v", err)
	}
	dlCtx, dlCancel := context.WithTimeout(t.Context(), 2*time.Millisecond)
	defer dlCancel()
	if err := SleepContext(dlCtx, time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SleepContext timeout = %v", err)
	}

	if !IsTimeoutErr(context.DeadlineExceeded) || !IsTimeoutErr(timeoutNetErr{true}) || IsTimeoutErr(errors.New("other")) {
		t.Fatal("IsTimeoutErr mismatch")
	}
	if att, code := ClassifyAttempt(canceled, errors.New("x")); att || code != balancer.PickFaultOK {
		t.Fatalf("ClassifyAttempt canceled = %v, %v", att, code)
	}
	if att, code := ClassifyAttempt(t.Context(), timeoutNetErr{true}); !att || code != balancer.PickFaultTimeout {
		t.Fatalf("ClassifyAttempt timeout = %v, %v", att, code)
	}
	if att, code := ClassifyAttempt(t.Context(), errors.New("conn")); !att || code != balancer.PickFaultUnreachable {
		t.Fatalf("ClassifyAttempt unreachable = %v, %v", att, code)
	}

	var cl CleanupClosers
	tr := &closeCountReader{Reader: strings.NewReader("a")}
	wrapped := cl.Track(tr)
	_ = wrapped.Close()
	_ = wrapped.Close()
	cl.CloseAll()
	if tr.closes != 1 {
		t.Fatalf("OnceCloseTracker closes = %d", tr.closes)
	}

	notSeek := errors.New("not seekable")
	var cl2 CleanupClosers
	defer cl2.CloseAll()
	var noJSONOpts jsonv2.Options
	if pb, err := PrepareBody(nil, noJSONOpts, &cl2, notSeek); err != nil || pb.First != nil {
		t.Fatal(pb, err)
	}
	for _, in := range []any{"hi", []byte("ab"), url.Values{"k": {"v"}}, jsontext.Value(`{"a":1}`), map[string]int{"x": 1}} {
		pb, err := PrepareBody(in, noJSONOpts, &cl2, notSeek)
		if err != nil {
			t.Fatal(err)
		}
		if r, err := pb.GetBody(); err != nil {
			t.Fatal(err)
		} else {
			_ = r.Close()
		}
		_ = pb.First.Close()
	}
	if _, err := PrepareBody(make(chan int), noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected JSON marshal error")
	}
	if _, err := PrepareBody(MultipartBody{}, noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected nil multipart error")
	}
	if _, err := PrepareBody(MultipartBody{Build: func(*multipart.Writer) error { return errors.New("fail") }}, noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected multipart build error")
	}
	if _, err := PrepareBody(MultipartBody{Build: func(w *multipart.Writer) error {
		*w = *multipart.NewWriter(failWriter{errors.New("close fail")})
		return nil
	}}, noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected multipart close error")
	}
	mp, err := PrepareBody(MultipartBody{Build: func(w *multipart.Writer) error { return w.WriteField("k", "v") }}, noJSONOpts, &cl2, notSeek)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := mp.GetBody(); err != nil {
		t.Fatal(err)
	} else {
		_ = r.Close()
	}
	if _, err := PrepareBody(StreamBody{}, noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected empty StreamBody error")
	}
	if _, err := PrepareBody(StreamBody{Rewind: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("ok")), nil }}, noJSONOpts, &cl2, notSeek); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareBody(StreamBody{Rewind: func() (io.ReadCloser, error) { return &trackedReader{}, errors.New("rw") }}, noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected Rewind error")
	}
	if _, err := PrepareBody(StreamBody{Rewind: func() (io.ReadCloser, error) { return nil, nil }}, noJSONOpts, &cl2, notSeek); err == nil {
		t.Fatal("expected nil rewind reader error")
	}
	if pb, err := PrepareBody(StreamBody{Reader: io.NopCloser(strings.NewReader("first")), Rewind: func() (io.ReadCloser, error) { return nil, nil }}, noJSONOpts, &cl2, notSeek); err != nil || pb.First == nil {
		t.Fatal(pb, err)
	}
	rs := &errReadSeeker{Reader: strings.NewReader("seek")}
	pbSeek, err := PrepareBody(StreamBody{Reader: rs}, noJSONOpts, &cl2, notSeek)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := pbSeek.GetBody(); err != nil {
		t.Fatal(err)
	} else {
		_ = r.Close()
	}
	rs.seekErr = errors.New("seek fail")
	if _, err := pbSeek.GetBody(); !errors.Is(err, notSeek) {
		t.Fatalf("expected notSeek err, got %v", err)
	}
	if pbNonSeek, err := PrepareBody(StreamBody{Reader: &trackedReader{reader: strings.NewReader("plain")}}, jsonv2.Deterministic(true), &cl2, notSeek); err != nil || pbNonSeek.GetBody != nil {
		t.Fatal(pbNonSeek, err)
	}
	if pbOpt, err := PrepareBody(struct{ A, B int }{1, 2}, jsonv2.Deterministic(true), &cl2, notSeek); err != nil || pbOpt.First == nil {
		t.Fatal(pbOpt, err)
	} else {
		_ = pbOpt.First.Close()
	}
	// Cover buildMultipart w.Close error with failing Write or closed buffer? Wait: w.Close only errors if boundary write fails (unused buffer can't fail on Close), let's check coverage.

	var gotRead int64
	data, err := ReadBoundedBytes(io.NopCloser(strings.NewReader("hello")), 5, 10, func(n, total int64) { gotRead = n }, ErrBufferExceeded)
	if err != nil || string(data) != "hello" || gotRead != 5 {
		t.Fatalf("ReadBoundedBytes = %q, %d, %v", data, gotRead, err)
	}
	if _, err := ReadBoundedBytes(io.NopCloser(strings.NewReader("hello")), 5, 2, nil, errors.New("too large")); !strings.Contains(err.Error(), "too large") {
		t.Fatalf("expected too large, got %v", err)
	}
	if _, err := ReadBoundedBytes(io.NopCloser(strings.NewReader("hi")), 5, 10, nil, errors.New("too large")); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected unexpected EOF, got %v", err)
	}
	if _, err := ReadBoundedBytes(&zeroProgressReader{}, 0, 10, nil, errors.New("too large")); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("expected ErrNoProgress, got %v", err)
	}
	if _, err := ReadBoundedBytes(&trackedReader{reader: strings.NewReader("hi"), readErr: errors.New("rd")}, 0, 10, nil, errors.New("too large")); err == nil {
		t.Fatal("expected read err")
	}
	_, err = ReadBoundedBytes(io.NopCloser(strings.NewReader("hi")), 2, 10, func(int64, int64) { panic("boom") }, errors.New("too large"))
	var pErr ProgressPanicError
	if !errors.As(err, &pErr) || pErr.Error() != err.Error() || errors.Unwrap(pErr) == nil {
		t.Fatalf("expected ProgressPanicError, got %v", err)
	}
	lim := NewByteCountReader(nil, 10)
	lim.Err = ProgressPanicError{Err: errors.New("wrapped panic")}
	if err := WrapBodyReadError(fmt.Errorf("outer: %w", errors.New("other")), lim, 0, errors.New("too large")); !errors.Is(err, lim.Err) {
		t.Fatalf("WrapBodyReadError = %v", err)
	}
	if err := WrapBodyReadError(io.ErrClosedPipe, NewByteCountReader(nil, 10), 0, errors.New("too large")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("WrapBodyReadError fallthrough = %v", err)
	}
	_ = (&trackedReader{reader: bytes.NewReader(nil)})
}
