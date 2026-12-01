package bench

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
)

func TestChaos3UpstreamResilience(t *testing.T) {
	defer assertNoGoroutineLeaks(t)()
	started := time.Now()
	const logicalCalls, workers = 200, 10
	rng := rand.New(rand.NewPCG(20261201, 42))
	var outages [logicalCalls * 4]int
	for i := range outages {
		outages[i] = http.StatusOK
		// Eight failing requests followed by two recoveries form repeatable bursts.
		if i%10 < 8 {
			outages[i] = []int{http.StatusTooManyRequests, http.StatusServiceUnavailable}[rng.IntN(2)]
		}
	}
	op := defgo.GET0[defgo.NoBody, defgo.NoBody]("chaos", defgo.QuerySpec0[defgo.NoBody, defgo.NoBody]{Path: "/orders"})
	for _, resilient := range []bool{false, true} {
		name := "naive"
		if resilient {
			name = "defgo"
		}
		t.Run(name, func(t *testing.T) {
			var nodeCalls [3]atomic.Int64
			rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				status, delay := http.StatusOK, time.Duration(0)
				switch req.URL.Host {
				case "node-a.example.com":
					nodeCalls[0].Add(1)
					delay = 500 * time.Microsecond
				case "node-b.example.com":
					nodeCalls[1].Add(1)
					delay = 300 * time.Millisecond
				case "node-c.example.com":
					i := nodeCalls[2].Add(1) - 1
					status = outages[i%int64(len(outages))]
				default:
					return nil, fmt.Errorf("unexpected upstream: %s", req.URL.Host)
				}
				if delay > 0 {
					timer := time.NewTimer(delay)
					defer timer.Stop()
					select {
					case <-req.Context().Done():
						return nil, req.Context().Err()
					case <-timer.C:
					}
				}
				if err := req.Context().Err(); err != nil {
					return nil, err
				}
				header := make(http.Header)
				if status == http.StatusTooManyRequests {
					header.Set("Retry-After", "0")
				}
				return &http.Response{StatusCode: status, Header: header, Body: http.NoBody, Request: req}, nil
			})
			opts := []defgo.ClientOption{
				defgo.WithEndpoints("https://node-a.example.com", "https://node-b.example.com", "https://node-c.example.com"),
				defgo.WithTransport(rt),
				defgo.WithBalancer(balancer.NewRoundRobin(nil)),
			}
			if resilient {
				opts = append(opts,
					defgo.WithBalancer(balancer.NewP2C(&balancer.P2COptions{Outlier: &balancer.OutlierOptions{
						ConsecutiveFailures: 3, BaseEjectionTime: 500 * time.Millisecond,
						MaxPenalty: 2 * time.Second, HalfOpen: true,
					}})),
					defgo.WithRetry(defgo.RetryOptions{MaxRetries: 3, BaseDelay: 5 * time.Millisecond, MaxDelay: 25 * time.Millisecond}),
				)
			}
			client := defgo.NewClient(opts...)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var next atomic.Int64
			var wg sync.WaitGroup
			latencies := make([]time.Duration, logicalCalls)
			errs := make([]error, logicalCalls)
			for range workers {
				wg.Go(func() {
					for {
						i := int(next.Add(1) - 1)
						if i >= logicalCalls {
							return
						}
						start := time.Now()
						_, errs[i] = op.Do(ctx, client)
						latencies[i] = time.Since(start)
					}
				})
			}
			wg.Wait()
			successes := 0
			var firstError error
			for _, err := range errs {
				if err == nil {
					successes++
				} else if firstError == nil {
					firstError = err
				}
			}
			slices.Sort(latencies)
			// Nearest-rank percentiles include failures and retries in logical-call latency.
			p50, p95 := latencies[(logicalCalls*50+99)/100-1], latencies[(logicalCalls*95+99)/100-1]
			attempts := nodeCalls[0].Load() + nodeCalls[1].Load() + nodeCalls[2].Load()
			amplification := float64(attempts) / logicalCalls
			t.Logf("success=%d/%d (%.2f%%), p50=%v, p95=%v, attempts=%d, retry amplification=%.3fx, NodeA/B/C=%d/%d/%d",
				successes, logicalCalls, 100*float64(successes)/logicalCalls, p50, p95, attempts, amplification,
				nodeCalls[0].Load(), nodeCalls[1].Load(), nodeCalls[2].Load())
			if resilient {
				if successes != logicalCalls || p95 >= 100*time.Millisecond || amplification > 1.20 {
					t.Errorf("resilience target missed: success=%d, p95=%v, amplification=%.3fx, first error=%v", successes, p95, amplification, firstError)
				}
			} else if p95 < 250*time.Millisecond || attempts != logicalCalls || successes == logicalCalls {
				t.Errorf("naive baseline did not exercise the outage/slow tail: success=%d, p95=%v, attempts=%d", successes, p95, attempts)
			}
		})
	}
	if elapsed := time.Since(started); elapsed >= 4*time.Second {
		t.Errorf("chaos test took %v, want <4s", elapsed)
	}
}

// Capture IDs before the test so unrelated, already-running harness goroutines are excluded.
func assertNoGoroutineLeaks(t *testing.T) func() {
	t.Helper()
	before := goroutineStacks()
	return func() {
		t.Helper()
		deadline := time.Now().Add(200 * time.Millisecond)
		for {
			var leaks []string
			for id, stack := range goroutineStacks() {
				if _, existed := before[id]; !existed {
					leaks = append(leaks, stack)
				}
			}
			if len(leaks) == 0 {
				return
			}
			if !time.Now().Before(deadline) {
				t.Errorf("leaked goroutines:\n%s", strings.Join(leaks, "\n\n"))
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func goroutineStacks() map[string]string {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, len(buf)*2)
	}
	stacks := make(map[string]string)
	for stack := range strings.SplitSeq(strings.TrimSpace(string(buf)), "\n\n") {
		fields := strings.Fields(stack)
		if len(fields) >= 2 {
			stacks[fields[1]] = stack
		}
	}
	return stacks
}
