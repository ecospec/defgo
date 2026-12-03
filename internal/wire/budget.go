package wire

import (
	"cmp"
	"math"
	"sync"
	"time"

	"github.com/ecospec/defgo/balancer"
)

const budgetCost int64 = 1_000_000

type RetryBudgetConfig struct {
	Disabled            bool
	PercentCanRetry     float64
	MinRetriesPerSecond int64
	TTL                 time.Duration
	Now                 func() time.Duration
}

type retryBucket struct {
	sliceID, delta int64
	used           bool
}

type RetryBudget struct {
	mu               sync.Mutex
	disabled         bool
	now              func() time.Duration
	slice            time.Duration
	reserve, deposit int64
	depositFraction  float64
	buckets          [10]retryBucket
	fractions        [10]float64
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

func ClassifyHTTPStatus(status int) balancer.PickFaultCode {
	if status == 429 || status == 502 || status == 503 || status == 504 {
		return balancer.PickFaultUnavailable
	}
	if status >= 500 {
		return balancer.PickFaultHTTP
	}
	return balancer.PickFaultOK
}
