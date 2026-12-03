package wire

import (
	"math"
	"sync"
	"time"

	"github.com/ecospec/defgo/balancer"
)

type RetryBudgetConfig struct {
	Disabled            bool
	PercentCanRetry     float64
	MinRetriesPerSecond int64
	TTL                 time.Duration
	Now                 func() time.Duration
}

type retryBucket struct {
	sliceID int64
	delta   int64
	used    bool
}

type RetryBudget struct {
	mu              sync.Mutex
	disabled        bool
	now             func() time.Duration
	slice           time.Duration
	reserve         int64
	deposit         int64
	depositFraction float64
	withdrawCost    int64
	buckets         [10]retryBucket
	fractions       [10]float64
}

func NewRetryBudget(cfg *RetryBudgetConfig) *RetryBudget {
	c := RetryBudgetConfig{}
	if cfg != nil {
		c = *cfg
	}
	if c.PercentCanRetry == 0 || math.IsNaN(c.PercentCanRetry) || math.IsInf(c.PercentCanRetry, 0) {
		c.PercentCanRetry = 0.2
	}
	if c.MinRetriesPerSecond <= 0 {
		c.MinRetriesPerSecond = 10
	}
	if c.TTL <= 0 {
		c.TTL = 10 * time.Second
	}
	if c.Now == nil {
		createdAt := time.Now()
		c.Now = func() time.Duration { return time.Since(createdAt) }
	}
	// Fixed-point tokens keep request and retry accounting allocation-free.
	const cost int64 = 1_000_000
	rb := &RetryBudget{disabled: c.Disabled, now: c.Now, slice: max(time.Nanosecond, c.TTL/10), withdrawCost: cost}
	rb.reserve = budgetTokens(float64(c.MinRetriesPerSecond) * c.TTL.Seconds() * float64(cost))
	if c.PercentCanRetry > 0 {
		tokens := c.PercentCanRetry * float64(cost)
		rb.deposit = budgetTokens(tokens)
		if rb.deposit < math.MaxInt64 {
			rb.depositFraction = tokens - float64(rb.deposit)
		}
	}
	return rb
}

func budgetTokens(value float64) int64 {
	if value >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(value)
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
	id := int64(max(0, rb.now()) / rb.slice)
	balance := rb.reserve
	fraction := 0.0
	for i := range rb.buckets {
		bucket := &rb.buckets[i]
		if bucket.used && (bucket.sliceID > id || id-bucket.sliceID >= 10) {
			*bucket = retryBucket{}
			rb.fractions[i] = 0
		}
		balance = addBudgetTokens(balance, bucket.delta)
		fraction += rb.fractions[i]
	}
	bucket := &rb.buckets[id%10]
	if !bucket.used {
		*bucket = retryBucket{sliceID: id, used: true}
	}
	return bucket, addBudgetTokens(balance, int64(fraction))
}

func (rb *RetryBudget) RecordRequest() {
	if rb == nil || rb.disabled {
		return
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()
	bucket, _ := rb.balance()
	bucket.delta = addBudgetTokens(bucket.delta, rb.deposit)
	// Carry sub-token deposits within their TTL slice instead of discarding them.
	fraction := rb.fractions[bucket.sliceID%10] + rb.depositFraction
	whole := int64(fraction)
	bucket.delta = addBudgetTokens(bucket.delta, whole)
	rb.fractions[bucket.sliceID%10] = fraction - float64(whole)
}

func (rb *RetryBudget) AllowRetry() bool {
	if rb == nil || rb.disabled {
		return true
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()
	bucket, balance := rb.balance()
	if balance < rb.withdrawCost {
		return false
	}
	bucket.delta = addBudgetTokens(bucket.delta, -rb.withdrawCost)
	return true
}

func ClassifyHTTPStatus(status int) balancer.PickFaultCode {
	switch status {
	case 429, 502, 503, 504:
		return balancer.PickFaultUnavailable
	}
	if status >= 500 {
		return balancer.PickFaultHTTP
	}
	return balancer.PickFaultOK
}
