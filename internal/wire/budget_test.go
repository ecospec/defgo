package wire

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo/balancer"
)

func TestRetryBudgetReserveAndDeposits(t *testing.T) {
	rb := NewRetryBudget(&RetryBudgetConfig{Now: func() time.Duration { return 0 }})
	for i := range 100 {
		if !rb.AllowRetry() {
			t.Fatalf("reserve exhausted at %d", i)
		}
	}
	if rb.AllowRetry() {
		t.Fatal("overdrawn reserve")
	}
	for range 4 {
		rb.RecordRequest()
	}
	if rb.AllowRetry() {
		t.Fatal("fractional retry allowed")
	}
	rb.RecordRequest()
	if !rb.AllowRetry() || rb.AllowRetry() {
		t.Fatal("percentage deposit math")
	}
	if !rb.buckets[0].used || rb.buckets[0].sliceID != 0 {
		t.Fatal("t=0 bucket lost")
	}
	if n := testing.AllocsPerRun(1000, func() { rb.RecordRequest(); rb.AllowRetry() }); n != 0 {
		t.Fatalf("allocations: %g", n)
	}
}

func TestRetryBudgetExpiry(t *testing.T) {
	var elapsed time.Duration
	now := func() time.Duration { return elapsed }
	rb := NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: 10 * time.Second, Now: now})
	for range 10 {
		if !rb.AllowRetry() {
			t.Fatal("missing initial reserve")
		}
	}
	for range 100 {
		rb.RecordRequest()
	}
	if rb.AllowRetry() {
		t.Fatal("negative percentage deposited")
	}
	elapsed += 10*time.Second - time.Nanosecond
	if rb.AllowRetry() {
		t.Fatal("bucket expired early")
	}
	elapsed += time.Nanosecond
	for range 10 {
		if !rb.AllowRetry() {
			t.Fatal("reserve not restored at TTL")
		}
	}
	if rb.AllowRetry() {
		t.Fatal("expired negative bucket counted twice")
	}
	elapsed += 100 * time.Second
	if !rb.AllowRetry() {
		t.Fatal("large clock jump")
	}
	// Positive credits expire too, including a deposit made in slice zero.
	elapsed = 0
	rb = NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: 1, MinRetriesPerSecond: 1, TTL: time.Second, Now: now})
	for range 10 {
		rb.RecordRequest()
	}
	elapsed += time.Second
	if !rb.AllowRetry() || rb.AllowRetry() {
		t.Fatal("positive credits survived TTL")
	}
	// Different buckets expire independently.
	elapsed = 0
	rb = NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: 1, MinRetriesPerSecond: 1, TTL: time.Second, Now: now})
	rb.AllowRetry()
	elapsed += 500 * time.Millisecond
	rb.RecordRequest()
	elapsed += 500 * time.Millisecond
	if !rb.AllowRetry() || !rb.AllowRetry() || rb.AllowRetry() {
		t.Fatal("independent slice accounting")
	}
}

func TestRetryBudgetFractionalTokens(t *testing.T) {
	var elapsed time.Duration
	rb := NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: 0.0000005, Now: func() time.Duration { return elapsed }})
	rb.RecordRequest()
	rb.RecordRequest()
	if rb.buckets[0].delta != 1 {
		t.Fatal("small positive percentage lost its deposits")
	}
	rb.RecordRequest()
	elapsed += 10 * time.Second
	rb.RecordRequest()
	if rb.buckets[0].delta != 0 || rb.fractions[0] != 0.5 {
		t.Fatal("expired fractional deposit survived")
	}
}

func TestRetryBudgetDefaultsDisabledAndBounds(t *testing.T) {
	var nilBudget *RetryBudget
	for _, rb := range []*RetryBudget{nilBudget, NewRetryBudget(&RetryBudgetConfig{Disabled: true})} {
		for range 200 {
			rb.RecordRequest()
			if !rb.AllowRetry() {
				t.Fatal("disabled/nil budget blocked")
			}
		}
	}
	for _, percent := range []float64{0, math.NaN(), math.Inf(1), math.Inf(-1)} {
		rb := NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: percent})
		if rb.deposit != 200_000 || rb.reserve != 100_000_000 || rb.slice != time.Second {
			t.Fatal("defaults")
		}
	}
	rb := NewRetryBudget(nil)
	rb.RecordRequest()
	if !rb.AllowRetry() {
		t.Fatal("nil config")
	}
	rb = NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: math.MaxFloat64, MinRetriesPerSecond: math.MaxInt64, TTL: time.Duration(math.MaxInt64)})
	for range 20 {
		rb.RecordRequest()
		if !rb.AllowRetry() {
			t.Fatal("overflowed budget")
		}
	}
	rb = NewRetryBudget(&RetryBudgetConfig{TTL: time.Nanosecond})
	rb.RecordRequest()
	rb.AllowRetry()
}

func TestAddBudgetTokensSaturates(t *testing.T) {
	for _, tc := range []struct{ a, b, want int64 }{
		{math.MinInt64, -1, math.MinInt64}, {math.MinInt64 + 1, -1, math.MinInt64},
		{math.MaxInt64, 1, math.MaxInt64}, {math.MaxInt64 - 1, 1, math.MaxInt64},
		{4, -3, 1}, {-4, 3, -1}, {0, 0, 0},
	} {
		if got := addBudgetTokens(tc.a, tc.b); got != tc.want {
			t.Fatalf("add(%d, %d) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestRetryBudgetConcurrent(t *testing.T) {
	rb := NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: -1, Now: func() time.Duration { return 0 }})
	var allowed atomic.Int64
	var workers sync.WaitGroup
	for range 64 {
		workers.Go(func() {
			for range 1000 {
				rb.RecordRequest()
				if rb.AllowRetry() {
					allowed.Add(1)
				}
			}
		})
	}
	workers.Wait()
	if got := allowed.Load(); got != 100 {
		t.Fatalf("allowed %d retries, want 100", got)
	}
}

func TestClassifyHTTPStatus(t *testing.T) {
	for _, tt := range []struct {
		status int
		want   balancer.PickFaultCode
	}{
		{0, balancer.PickFaultOK}, {200, balancer.PickFaultOK}, {400, balancer.PickFaultOK}, {404, balancer.PickFaultOK},
		{429, balancer.PickFaultUnavailable}, {499, balancer.PickFaultOK}, {500, balancer.PickFaultHTTP},
		{501, balancer.PickFaultHTTP}, {502, balancer.PickFaultUnavailable}, {503, balancer.PickFaultUnavailable},
		{504, balancer.PickFaultUnavailable}, {505, balancer.PickFaultHTTP}, {599, balancer.PickFaultHTTP},
	} {
		if got := ClassifyHTTPStatus(tt.status); got != tt.want {
			t.Errorf("status %d: %q, want %q", tt.status, got, tt.want)
		}
	}
}

func BenchmarkRetryBudget(b *testing.B) {
	for _, operation := range []string{"RecordRequest", "AllowRetry"} {
		b.Run(operation, func(b *testing.B) {
			rb := NewRetryBudget(nil)
			b.ReportAllocs()
			if operation == "RecordRequest" {
				for b.Loop() {
					rb.RecordRequest()
				}
			} else {
				for b.Loop() {
					rb.AllowRetry()
				}
			}
		})
	}
}
