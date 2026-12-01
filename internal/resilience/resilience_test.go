package resilience

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"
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
			r := &ByteCountReader{R: underlying, MaxBytes: tt.limit}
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
	r := &ByteCountReader{}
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

func TestClassifyJSONError(t *testing.T) {
	for _, tt := range []struct{ input, want string }{
		{"", "RES_DECODE_FAILED"}, {"{bad", "RES_DECODE_FAILED"},
		{`{"n":1,"n":2}`, "RES_DECODE_FAILED"}, {`{"n":"text"}`, "RES_STRUCT_MISMATCH"},
		{`{"n":1}`, ""},
	} {
		var out struct {
			N int `json:"n"`
		}
		err := jsonv2.UnmarshalRead(strings.NewReader(tt.input), &out)
		if got := ClassifyJSONError(err); got != tt.want {
			t.Fatalf("%q: %q from %v", tt.input, got, err)
		}
	}
	var out any
	r := &ByteCountReader{R: io.NopCloser(strings.NewReader(`{"number":123456}`)), MaxBytes: 5}
	err := jsonv2.UnmarshalRead(r, &out)
	if got := ClassifyJSONError(err); got != "CAP_BUFFER_EXCEEDED" {
		t.Fatalf("bounded JSON: %q %v", got, err)
	}
	for _, tt := range []struct {
		err  error
		want string
	}{
		{ErrBufferExceeded, "CAP_BUFFER_EXCEEDED"}, {io.EOF, "RES_DECODE_FAILED"},
		{io.ErrUnexpectedEOF, "RES_DECODE_FAILED"}, {errors.New("other"), ""},
	} {
		if got := ClassifyJSONError(fmt.Errorf("wrapped: %w", tt.err)); got != tt.want {
			t.Fatalf("%v: %q", tt.err, got)
		}
	}
}
