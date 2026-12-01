package resilience

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

var ErrBufferExceeded = errors.New("resilience: buffer limit exceeded")

type RetryPolicy struct {
	MaxAttempts    int
	BaseDelay      time.Duration
	MaxDelay       time.Duration
	Factor         float64
	Jitter         float64
	MaxRetryAfter  time.Duration
	AttemptTimeout time.Duration
}

func jitterFraction(jitter float64) float64 {
	if math.IsNaN(jitter) {
		return 0
	}
	return min(1, max(0, jitter))
}

func randomFraction(rngFloat func() float64) float64 {
	if rngFloat == nil {
		rngFloat = rand.Float64
	}
	r := rngFloat()
	if math.IsNaN(r) {
		return 0
	}
	return min(math.Nextafter(1, 0), max(0, r))
}

func boundedDuration(value float64, limit time.Duration) time.Duration {
	if math.IsNaN(value) || value <= 0 {
		return 0
	}
	if limit > 0 && value >= float64(limit) {
		return limit
	}
	if value >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(value)
}

// BackoffDelay uses min(base*factor^max(attempt,0), max), then symmetric jitter
// d*(1-jitter+2*jitter*r), with jitter in [0,1], r in [0,1), and a final cap.
func BackoffDelay(attempt int, base, max time.Duration, factor, jitter float64, rngFloat func() float64) time.Duration {
	if base <= 0 {
		return 0
	}
	if factor <= 0 || math.IsNaN(factor) {
		factor = 2
	}
	if attempt < 0 {
		attempt = 0
	}
	delay := boundedDuration(float64(base)*math.Pow(factor, float64(attempt)), max)
	if j := jitterFraction(jitter); j > 0 {
		return boundedDuration(float64(delay)*(1-j+2*j*randomFraction(rngFloat)), max)
	}
	return delay
}

func ParseRetryAfter(val string, now time.Time, maxRetryAfter time.Duration, jitter float64, rngFloat func() float64) (delay time.Duration, ok bool, exceedsMax bool) {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0, false, false
	}
	digits := true
	for _, c := range val {
		if c < '0' || c > '9' {
			digits = false
			break
		}
	}
	if digits {
		seconds, err := strconv.ParseUint(val, 10, 64)
		if err != nil || seconds > uint64(math.MaxInt64/int64(time.Second)) {
			return time.Duration(math.MaxInt64), true, true
		}
		delay = time.Duration(seconds) * time.Second
	} else {
		date, err := http.ParseTime(val)
		if err != nil {
			return 0, false, false
		}
		delay = date.Sub(now)
		if delay < 0 {
			delay = 0
		}
		if date.After(now.Add(time.Duration(math.MaxInt64))) {
			return delay, true, true
		}
	}
	if maxRetryAfter > 0 && delay > maxRetryAfter {
		return delay, true, true
	}
	if j := jitterFraction(jitter); j > 0 && delay > 0 {
		// Positive-only jitter never retries before the server's minimum delay.
		delay = max(delay, boundedDuration(float64(delay)*(1+j*randomFraction(rngFloat)), maxRetryAfter))
	}
	return delay, true, false
}

func DrainAndClose(r io.ReadCloser, maxBytes int64) error {
	if r == nil {
		return nil
	}
	if maxBytes <= 0 {
		return r.Close()
	}
	_, err := io.Copy(io.Discard, io.LimitReader(r, maxBytes))
	return errors.Join(err, r.Close())
}

type ByteCountReader struct {
	R        io.ReadCloser
	MaxBytes int64
	N        int64
	exceeded bool
}

func (r *ByteCountReader) Read(p []byte) (int, error) {
	if r.exceeded {
		return 0, ErrBufferExceeded
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.R == nil {
		return 0, io.EOF
	}
	if r.MaxBytes > 0 {
		remaining := r.MaxBytes - r.N
		if remaining <= 0 {
			var probe [1]byte
			n, err := r.R.Read(probe[:])
			if n > 0 {
				r.exceeded = true
				return 0, ErrBufferExceeded
			}
			return 0, err
		}
		if int64(len(p)) > remaining {
			p = p[:remaining]
		}
	}
	n, err := r.R.Read(p)
	r.N += int64(n)
	return n, err
}

func (r *ByteCountReader) Close() error {
	if r.R == nil {
		return nil
	}
	return r.R.Close()
}

var _ io.ReadCloser = (*ByteCountReader)(nil)

func ClassifyJSONError(err error) string {
	if errors.Is(err, ErrBufferExceeded) {
		return "CAP_BUFFER_EXCEEDED"
	}
	var synErr *jsontext.SyntacticError
	if errors.As(err, &synErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "RES_DECODE_FAILED"
	}
	var semErr *jsonv2.SemanticError
	if errors.As(err, &semErr) {
		return "RES_STRUCT_MISMATCH"
	}
	return ""
}
