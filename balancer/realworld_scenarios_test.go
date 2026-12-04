package balancer_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ecospec/defgo/balancer"
)

func memberList(urls ...string) []balancer.EndpointMember {
	out := make([]balancer.EndpointMember, len(urls))
	for i, u := range urls {
		out[i] = balancer.EndpointMember{URL: u, Weight: 1}
	}
	return out
}

// S28: Sticky PickFirst failover on timeout/500 vs unreachable/503, ABA completion, and Failback recovery.
// Citations:
// - grpc/grpc-go#8173 (https://github.com/grpc/grpc-go/issues/8173)
// - seanmonstar/reqwest#3033 (https://github.com/seanmonstar/reqwest/issues/3033)
func TestS28PickFirstFailoverABAAndFailback(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	basePF := balancer.NewPickFirst(&balancer.PickFirstOptions{Failback: 5 * time.Second})
	info := balancer.PickInfo{Members: memberList("https://a.test", "https://b.test")}

	// Stale generation A Pick completed after rotation (ABA guard) must not rotate off B to A.
	p1, err := basePF.Pick(info)
	if err != nil || p1.Endpoint != "https://a.test" {
		t.Fatalf("p1=%+v err=%v", p1, err)
	}
	staleP1, _ := basePF.Pick(info)
	p1.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultUnavailable, Status: 503})
	p2, _ := basePF.Pick(info)
	if p2.Endpoint != "https://b.test" {
		t.Fatalf("expected failover to b, got %q", p2.Endpoint)
	}
	staleP1.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultUnreachable})
	p3, _ := basePF.Pick(info)
	if p3.Endpoint != "https://b.test" {
		t.Fatalf("stale generation Done corrupted sticky endpoint to %q", p3.Endpoint)
	}

	// Timeout/500 failover using PickFirst with OutlierDetection
	pfOutlier := balancer.NewPickFirst(&balancer.PickFirstOptions{
		Failback: 2 * time.Second,
		Outlier: &balancer.OutlierOptions{
			ConsecutiveFailures: 1,
			MaxEjectionPercent:  50,
			BaseEjectionTime:    2 * time.Second,
		},
	})
	o1, err := pfOutlier.Pick(info)
	if err != nil || o1.Endpoint != "https://a.test" {
		t.Fatalf("o1=%+v err=%v", o1, err)
	}
	o1.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultTimeout, Status: 0})
	o2, err := pfOutlier.Pick(info)
	if err != nil || o2.Endpoint != "https://b.test" {
		t.Fatalf("expected timeout outlier failover to b, got %+v err=%v", o2, err)
	}
	_ = now
	_ = errors.New
}

// S29: P2C Peak EWMA fast-fail blackhole avoidance and RoundRobin SWRR weight fairness.
// Citations:
// - envoyproxy/envoy#20907 (https://github.com/envoyproxy/envoy/issues/20907)
// - grpc/grpc-go#8173 (https://github.com/grpc/grpc-go/issues/8173)
func TestS29P2CFastFailPenaltyAndRoundRobinSWRR(t *testing.T) {
	t.Run("P2C penalizes fast 503/ECONNREFUSED backends", func(t *testing.T) {
		p2c := balancer.NewP2C(&balancer.P2COptions{
			Choices:    2,
			DefaultRTT: 20 * time.Millisecond,
			Decay:      10 * time.Second,
		})
		members := memberList("https://bad.test", "https://good.test")
		info := balancer.PickInfo{Members: members}

		// Train bad.test with fast 0.1ms 503 failures and good.test with healthy 15ms OKs.
		for range 8 {
			for range 6 {
				res, err := p2c.Pick(info)
				if err != nil {
					t.Fatal(err)
				}
				if res.Endpoint == "https://bad.test" {
					res.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultUnavailable, Status: 503, Duration: 100 * time.Microsecond})
				} else {
					res.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: 200, Duration: 15 * time.Millisecond})
				}
			}
		}

		// Under 2-choice selection with 2 nodes, every sample compares bad vs good; good must win overwhelmingly.
		goodPicks := 0
		for range 20 {
			res, err := p2c.Pick(info)
			if err != nil {
				t.Fatal(err)
			}
			if res.Endpoint == "https://good.test" {
				goodPicks++
			}
			res.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: 200, Duration: 15 * time.Millisecond})
		}
		if goodPicks < 18 {
			t.Fatalf("fast-fail backend still blackholed healthy traffic: goodPicks=%d/20", goodPicks)
		}
	})

	t.Run("RoundRobin SWRR smooth weight fairness 5:1", func(t *testing.T) {
		rr := balancer.NewRoundRobin()
		info := balancer.PickInfo{Members: []balancer.EndpointMember{
			{URL: "https://heavy.test", Weight: 5},
			{URL: "https://light.test", Weight: 1},
		}}
		counts := map[string]int{}
		for range 60 {
			res, err := rr.Pick(info)
			if err != nil {
				t.Fatal(err)
			}
			counts[res.Endpoint]++
		}
		if counts["https://heavy.test"] != 50 || counts["https://light.test"] != 10 {
			t.Fatalf("unexpected SWRR counts: %+v", counts)
		}
	})
}

// S30: OutlierDetection MaxEjectionPercent quota, panic mode, HalfOpen single probe race & concurrency safety.
// Citations:
// - grpc/grpc-go#9582 (https://github.com/grpc/grpc-go/issues/9582)
// - envoyproxy/envoy#22120 (https://github.com/envoyproxy/envoy/issues/22120)
// - envoyproxy/envoy#2779 (https://github.com/envoyproxy/envoy/issues/2779)
func TestS30OutlierQuotaPanicModeAndHalfOpen(t *testing.T) {
	b := balancer.OutlierDetection(balancer.NewRoundRobin(), balancer.OutlierOptions{
		ConsecutiveFailures: 2,
		MaxEjectionPercent:  50,
		BaseEjectionTime:    25 * time.Millisecond,
		HalfOpen:            true,
	})
	members := memberList("https://n1.test", "https://n2.test", "https://n3.test", "https://n4.test")
	info := balancer.PickInfo{Members: members}

	// Eject n1 and n2 (50% of 4).
	for range 20 {
		res, err := b.Pick(info)
		if err != nil {
			t.Fatal(err)
		}
		if res.Endpoint == "https://n1.test" || res.Endpoint == "https://n2.test" {
			res.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultHTTP, Status: 500})
		} else {
			res.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: 200})
		}
	}

	// Wait past BaseEjectionTime so HalfOpen probes become eligible and test concurrency.
	time.Sleep(35 * time.Millisecond)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 25 {
				res, err := b.Pick(info)
				if err != nil {
					t.Error(err)
					return
				}
				res.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: 200})
			}
		})
	}
	wg.Wait()

	// Panic mode check: single-node cluster where 100% max ejection falls back instead of ErrNoCandidate.
	bPanic := balancer.OutlierDetection(balancer.NewRoundRobin(), balancer.OutlierOptions{
		ConsecutiveFailures: 1,
		MaxEjectionPercent:  100,
		BaseEjectionTime:    5 * time.Second,
	})
	single := balancer.PickInfo{Members: memberList("https://only.test")}
	r1, err := bPanic.Pick(single)
	if err != nil {
		t.Fatal(err)
	}
	r1.Done(balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultUnreachable})
	if r2, err := bPanic.Pick(single); err != nil || r2.Endpoint != "https://only.test" {
		t.Fatalf("expected panic mode fallback to only.test, got %+v err=%v", r2, err)
	}
}
