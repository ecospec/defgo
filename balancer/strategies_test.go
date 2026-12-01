package balancer

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type strategyClock struct{ elapsed atomic.Int64 }

func (c *strategyClock) now() time.Time          { return time.Unix(0, 0).Add(c.duration()) }
func (c *strategyClock) duration() time.Duration { return time.Duration(c.elapsed.Load()) }
func (c *strategyClock) advance(d time.Duration) { c.elapsed.Add(int64(d)) }

func memberInfo(urls ...string) PickInfo {
	members := make([]EndpointMember, len(urls))
	for i, url := range urls {
		members[i].URL = url
	}
	return PickInfo{Members: members}
}

func requirePick(t *testing.T, b Balancer, info PickInfo, want string) PickResult {
	t.Helper()
	r, err := b.Pick(info)
	if err != nil || (want != "" && r.Endpoint != want) || r.Endpoint == "" {
		t.Fatalf("Pick = %q, %v; want %q", r.Endpoint, err, want)
	}
	return r
}

func finishPick(r PickResult, report DoneInfo) {
	if r.Start != nil {
		r.Start()
	}
	if r.End != nil {
		r.End(report)
	}
	if r.Done != nil {
		r.Done(report)
	}
}

var unavailable = DoneInfo{Attempted: true, Code: PickFaultUnavailable}

func TestStrategiesEmptyMembers(t *testing.T) {
	strategies := []Balancer{NewPickFirst(nil), NewRoundRobin(nil), NewWeightedRoundRobin(nil, nil), NewP2C(nil), OutlierDetection(NewRoundRobin(nil), OutlierOptions{})}
	for _, b := range strategies {
		for _, info := range []PickInfo{{}, memberInfo("", "")} {
			if _, err := b.Pick(info); !errors.Is(err, ErrNoCandidate) {
				t.Fatalf("%T: %v", b, err)
			}
		}
		r := requirePick(t, b, memberInfo("", "a", ""), "a")
		finishPick(r, DoneInfo{Attempted: true})
	}
}

func TestPickFirstSticky(t *testing.T) {
	p := NewPickFirst(nil)
	info := memberInfo("a", "b", "c")
	for _, d := range []DoneInfo{{}, {Code: PickFaultUnreachable}, {Code: PickFaultUnavailable}, {Attempted: true}, {Attempted: true, Code: PickFaultHTTP}, {Attempted: true, Code: PickFaultTimeout}} {
		requirePick(t, p, info, "a").Done(d)
	}
	a1 := requirePick(t, p, info, "a")
	a2 := requirePick(t, p, info, "a")
	a1.Done(unavailable)
	a2.Done(unavailable)
	requirePick(t, p, info, "b").Done(DoneInfo{Attempted: true, Code: PickFaultUnreachable})
	requirePick(t, p, info, "c").Done(unavailable)
	requirePick(t, p, info, "a")
	a2.Done(unavailable) // Even an ABA return to a must ignore the old failure.
	requirePick(t, p, info, "a")
	requirePick(t, p, memberInfo("c", "b"), "c")
}

func TestPickFirstFailbackAndFilteredCandidates(t *testing.T) {
	clock := &strategyClock{}
	p := NewPickFirst(&PickFirstOptions{Failback: time.Second, Now: clock.now}).(*pickFirst)
	info := memberInfo("a", "b", "c")
	requirePick(t, p, info, "a").Done(unavailable)
	clock.advance(time.Second - time.Nanosecond)
	requirePick(t, p, info, "b")
	clock.advance(time.Nanosecond)
	r, err := p.pickCandidates(memberInfo("c"), info.Members)
	if err != nil || r.Endpoint != "c" || p.sticky != "b" {
		t.Fatalf("temporary exclusion reset sticky: %+v %v", r, err)
	}
	requirePick(t, p, info, "a")
	if p.away {
		t.Fatal("failback did not reset clock")
	}
	if _, err := p.pickCandidates(PickInfo{}, info.Members); !errors.Is(err, ErrNoCandidate) {
		t.Fatal(err)
	}
	if p.sticky != "a" {
		t.Fatal("empty candidates reset sticky")
	}
	// Filtered membership must preserve the original order, even if shuffled externally.
	r, err = p.pickCandidates(memberInfo("c", "b"), info.Members)
	if err != nil || r.Endpoint != "b" || p.sticky != "a" {
		t.Fatalf("order: %+v %v", r, err)
	}
}

func TestPickFirstShuffleAndLRU(t *testing.T) {
	p := NewPickFirst(&PickFirstOptions{Shuffle: true}).(*pickFirst)
	info := memberInfo("a", "b", "c")
	requirePick(t, p, info, "")
	order := slices.Clone(p.order)
	for range 10 {
		requirePick(t, p, info, order[0])
		if !slices.Equal(order, p.order) {
			t.Fatal("shuffle changed")
		}
	}
	for _, entry := range p.keys {
		st := entry.Value.(firstMember)
		st.key = 1
		entry.Value = st
	}
	requirePick(t, p, info, "")
	if !slices.Equal(p.order, []string{"a", "b", "c"}) {
		t.Fatal("shuffle ties unstable")
	}
	for i := range 300 {
		requirePick(t, p, memberInfo(fmt.Sprint(i)), "")
	}
	if len(p.keys) != 256 || p.keys["a"] != nil || p.keys["299"] == nil {
		t.Fatal("unbounded or incorrect LRU")
	}
}

func TestRoundRobinDistributionAndAllocations(t *testing.T) {
	r := NewRoundRobin(nil)
	info := memberInfo("a", "b", "c")
	counts := map[string]int{}
	for range 300 {
		counts[requirePick(t, r, info, "").Endpoint]++
	}
	for _, endpoint := range []string{"a", "b", "c"} {
		if counts[endpoint] != 100 {
			t.Fatal(counts)
		}
	}
	if allocs := testing.AllocsPerRun(1000, func() { _, _ = r.Pick(info) }); allocs != 0 {
		t.Fatalf("allocations: %g", allocs)
	}
	counts = map[string]int{}
	for range 200 {
		counts[requirePick(t, r, memberInfo("", "a", "", "b"), "").Endpoint]++
	}
	if counts["a"] != 100 || counts["b"] != 100 {
		t.Fatal(counts)
	}
}

func TestWeightedRoundRobin(t *testing.T) {
	info := memberInfo("a", "b", "c")
	for _, r := range []Balancer{
		NewWeightedRoundRobin([]WeightedEndpoint{{"a", 5}, {"b", 1}, {"c", 1}}, nil),
		NewRoundRobin(&RoundRobinOptions{Weights: []WeightedEndpoint{{"a", 5}}}),
	} {
		for _, want := range []string{"a", "a", "b", "a", "c", "a", "a"} {
			requirePick(t, r, info, want)
		}
	}
	r := NewWeightedRoundRobin(nil, nil)
	info.Members[0].Weight = 5
	for _, want := range []string{"a", "a", "b", "a", "c", "a", "a"} {
		requirePick(t, r, info, want)
	}
	for _, weight := range []float64{-1, 0, math.NaN(), math.Inf(1), math.Inf(-1)} {
		r := NewWeightedRoundRobin([]WeightedEndpoint{{"a", weight}}, nil)
		for _, want := range []string{"a", "b", "c"} {
			requirePick(t, r, info, want)
		}
	}
}

func TestWeightedRoundRobinNormalization(t *testing.T) {
	for _, weights := range [][]float64{
		{1e300, 1e300, 1e300},
		{math.MaxFloat64, math.MaxFloat64, math.MaxFloat64},
		{0.1, 0.2, 0.7},
		{math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64},
	} {
		info := memberInfo("a", "b", "c")
		endpoints := []WeightedEndpoint{{"a", weights[0]}, {"b", weights[1]}, {"c", weights[2]}}
		r := NewWeightedRoundRobin(endpoints, nil).(*weightedRoundRobin)
		// Exact rational arithmetic independently checks floating-point tie handling.
		currents := [3]big.Rat{}
		for range 100 {
			winner := 0
			var sum big.Rat
			for i, weight := range weights {
				rational := new(big.Rat).SetFloat64(weight)
				currents[i].Add(&currents[i], rational)
				sum.Add(&sum, rational)
				if currents[i].Cmp(&currents[winner]) > 0 {
					winner = i
				}
			}
			currents[winner].Sub(&currents[winner], &sum)
			requirePick(t, r, info, info.Members[winner].URL)
			for _, current := range r.current {
				if math.IsInf(current.value, 0) || math.IsNaN(current.value) {
					t.Fatal("nonfinite credit")
				}
			}
		}
	}
	r := NewWeightedRoundRobin([]WeightedEndpoint{{"a", math.MaxFloat64}, {"b", math.SmallestNonzeroFloat64}}, nil).(*weightedRoundRobin)
	requirePick(t, r, memberInfo("a", "b"), "a")
	requirePick(t, r, memberInfo("b"), "b")
	if math.IsInf(r.current["b"].value, 0) || math.IsNaN(r.current["b"].value) {
		t.Fatal("scale change overflow")
	}
}

func TestWeightedRoundRobinCarriedCredit(t *testing.T) {
	r := NewWeightedRoundRobin([]WeightedEndpoint{{"a", 5}}, nil).(*weightedRoundRobin)
	full := memberInfo("a", "b", "c")
	requirePick(t, r, full, "a")
	credit := r.current["a"]
	if _, err := r.pickCandidates(memberInfo("b", "c"), full.Members); err != nil {
		t.Fatal(err)
	}
	if r.current["a"] != credit {
		t.Fatal("filtered member lost credit")
	}
	requirePick(t, r, full, "a")
	requirePick(t, r, memberInfo("b", "c"), "")
	if _, ok := r.current["a"]; ok {
		t.Fatal("removed member retained credit")
	}
}

func TestP2CDrawsAndDefaults(t *testing.T) {
	for n := 1; n <= 15; n++ {
		for choices := 2; choices <= 10; choices++ {
			for range 100 {
				var indices [10]int
				k := drawChoices(n, choices, &indices)
				if k != min(n, choices) {
					t.Fatal(k)
				}
				seen := map[int]bool{}
				for _, i := range indices[:k] {
					if i < 0 || i >= n || seen[i] {
						t.Fatalf("invalid draw: %v", indices[:k])
					}
					seen[i] = true
				}
			}
		}
	}
	var indices [10]int
	if drawChoices(0, 2, &indices) != 0 {
		t.Fatal("empty draw")
	}
	if n := testing.AllocsPerRun(1000, func() { drawChoices(20, 10, &indices) }); n != 0 {
		t.Fatal(n)
	}
	for _, choices := range []int{-1, 0, 1, 2, 5, 10, 11} {
		p := NewP2C(&P2COptions{Choices: choices}).(*p2c)
		if p.opts.Choices != max(2, min(10, choices)) || p.opts.DefaultRTT != 30*time.Millisecond || p.opts.Decay != 10*time.Second {
			t.Fatal(p.opts)
		}
	}
}

func TestP2CPendingReservationAndRelease(t *testing.T) {
	p := NewP2C(&P2COptions{PendingOnly: true}).(*p2c)
	info := memberInfo("a", "b")
	first := requirePick(t, p, info, "")
	second := requirePick(t, p, info, "")
	if first.Endpoint == second.Endpoint {
		t.Fatal("burst ignored pending reservations")
	}
	st := p.states[first.Endpoint].Value.(*p2cState)
	if st.pending.Load() != 1 {
		t.Fatal("pending not reserved at Pick")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			first.Start()
			first.End(DoneInfo{Attempted: true, Duration: time.Millisecond})
			first.Done(unavailable)
		})
	}
	wg.Wait()
	if st.pending.Load() != 0 {
		t.Fatal("pending released more than once")
	}
	second.Done(DoneInfo{})
	second.End(unavailable)
	if p.states[second.Endpoint].Value.(*p2cState).pending.Load() != 0 {
		t.Fatal("Done then End double released")
	}
}

func TestP2CPeakEWMA(t *testing.T) {
	clock := &strategyClock{}
	p := NewP2C(&P2COptions{Now: clock.now, Decay: time.Second}).(*p2c)
	info := memberInfo("a")
	r := requirePick(t, p, info, "a")
	r.Start()
	clock.advance(100 * time.Millisecond)
	r.End(DoneInfo{Attempted: true})
	r.Done(DoneInfo{Attempted: true})
	st := p.states["a"].Value.(*p2cState)
	if st.rtt != float64(100*time.Millisecond) {
		t.Fatalf("spike: %g", st.rtt)
	}
	r = requirePick(t, p, info, "a")
	r.Start()
	clock.advance(time.Second)
	r.End(DoneInfo{Attempted: true, Duration: 10 * time.Millisecond})
	want := float64(100*time.Millisecond)*math.Exp(-1) + float64(10*time.Millisecond)*(1-math.Exp(-1))
	if math.Abs(st.rtt-want) > 0.001 {
		t.Fatalf("decay: %g want %g", st.rtt, want)
	}
	clock.advance(time.Second)
	if got := p.cost(st, clock.now()); math.Abs(got-want*math.Exp(-1)) > 0.001 {
		t.Fatalf("idle decay: %g", got)
	}
	clock.advance(time.Hour)
	if p.cost(st, clock.now()) != math.SmallestNonzeroFloat64 {
		t.Fatal("idle floor")
	}
	r = requirePick(t, p, info, "a")
	r.End(DoneInfo{})
	if st.rtt != want {
		t.Fatal("unattempted request updated latency")
	}
}

func TestP2CLRU(t *testing.T) {
	p := NewP2C(nil).(*p2c)
	busy := requirePick(t, p, memberInfo("busy"), "busy")
	for i := range 300 {
		r := requirePick(t, p, memberInfo(fmt.Sprint(i)), "")
		r.Done(DoneInfo{})
	}
	if len(p.states) != 256 || p.states["busy"] == nil || p.states["0"] != nil {
		t.Fatal("idle eviction priority")
	}
	busy.Done(DoneInfo{})
	for i := range 300 {
		requirePick(t, p, memberInfo(fmt.Sprintf("busy-%d", i)), "")
	}
	if len(p.states) != 256 {
		t.Fatal("in-flight churn exceeded bound")
	}
}

func TestStrategyCacheShrinksAfterEmptyMembership(t *testing.T) {
	info := PickInfo{Members: make([]EndpointMember, 300)}
	for i := range info.Members {
		info.Members[i].URL = fmt.Sprint(i)
	}
	for _, strategy := range []Balancer{NewPickFirst(nil), NewP2C(nil), OutlierDetection(NewRoundRobin(nil), OutlierOptions{})} {
		finishPick(requirePick(t, strategy, info, ""), DoneInfo{})
		if _, err := strategy.Pick(PickInfo{}); !errors.Is(err, ErrNoCandidate) {
			t.Fatal(err)
		}
		switch s := strategy.(type) {
		case *pickFirst:
			if len(s.keys) != 256 {
				t.Fatal("PickFirst cache did not shrink")
			}
		case *p2c:
			if len(s.states) != 256 {
				t.Fatal("P2C cache did not shrink")
			}
		case *outlierDetection:
			if len(s.states) != 256 {
				t.Fatal("outlier cache did not shrink")
			}
		}
	}
}

func firstCandidate(info PickInfo) (PickResult, error) {
	if len(info.Members) == 0 {
		return PickResult{}, ErrNoCandidate
	}
	return PickResult{Endpoint: info.Members[0].URL}, nil
}

func newTestOutlier(clock *strategyClock, mutate func(*OutlierOptions)) *outlierDetection {
	opts := OutlierOptions{ConsecutiveFailures: 1, JitterRatio: -1, Now: clock.now}
	if mutate != nil {
		mutate(&opts)
	}
	return OutlierDetection(BalancerFunc(firstCandidate), opts).(*outlierDetection)
}

func TestOutlierConsecutiveAndDisabled(t *testing.T) {
	clock := &strategyClock{}
	o := newTestOutlier(clock, func(opts *OutlierOptions) { opts.ConsecutiveFailures = 2 })
	info := memberInfo("a", "b")
	requirePick(t, o, info, "a").Done(unavailable)
	requirePick(t, o, info, "a").Done(DoneInfo{Attempted: true})
	requirePick(t, o, info, "a").Done(unavailable)
	requirePick(t, o, info, "a").Done(DoneInfo{Code: PickFaultHTTP})
	requirePick(t, o, info, "a").Done(unavailable)
	requirePick(t, o, info, "b")
	clock.advance(time.Second)
	requirePick(t, o, info, "a")
	for _, configure := range []func(*OutlierOptions){
		func(opts *OutlierOptions) { opts.ConsecutiveFailures = -1 },
		func(opts *OutlierOptions) { opts.MaxEjectionPercent = -1 },
	} {
		o := newTestOutlier(clock, configure)
		for range 20 {
			requirePick(t, o, info, "a").Done(unavailable)
		}
		if o.states["a"].Value.(*outlierState).ejections != 0 {
			t.Fatal("disabled ejection")
		}
	}
}

func TestOutlierPenaltyDecayAndJitter(t *testing.T) {
	clock := &strategyClock{}
	o := newTestOutlier(clock, func(opts *OutlierOptions) { opts.MaxPenalty = 3 * time.Second })
	info := memberInfo("a", "b")
	for _, penalty := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second} {
		requirePick(t, o, info, "a").Done(unavailable)
		st := o.states["a"].Value.(*outlierState)
		if st.until.Sub(clock.now()) != penalty {
			t.Fatalf("penalty: %v want %v", st.until.Sub(clock.now()), penalty)
		}
		clock.advance(penalty)
	}
	st := o.states["a"].Value.(*outlierState)
	clock.advance(20 * time.Second)
	requirePick(t, o, info, "a")
	if st.level != 2 {
		t.Fatalf("decayed level: %d", st.level)
	}
	clock.advance(30 * time.Second)
	requirePick(t, o, info, "a").Done(unavailable)
	if st.level != 1 || st.until.Sub(clock.now()) != time.Second {
		t.Fatal("level did not decay to zero")
	}
	j := newTestOutlier(clock, func(opts *OutlierOptions) {
		opts.JitterRatio, opts.RandFloat = 0.5, func() float64 { return 0.5 }
		opts.MaxPenalty = 1500 * time.Millisecond
	})
	requirePick(t, j, info, "a").Done(unavailable)
	js := j.states["a"].Value.(*outlierState)
	if js.until.Sub(clock.now()) != 1250*time.Millisecond {
		t.Fatal("positive jitter")
	}
	clock.advance(1250 * time.Millisecond)
	requirePick(t, j, info, "a").Done(unavailable)
	if js.until.Sub(clock.now()) != 1500*time.Millisecond {
		t.Fatal("jitter exceeded max")
	}
}

func TestOutlierHalfOpen(t *testing.T) {
	clock := &strategyClock{}
	o := newTestOutlier(clock, func(opts *OutlierOptions) { opts.HalfOpen = true })
	info := memberInfo("a", "b")
	requirePick(t, o, info, "a").Done(unavailable)
	clock.advance(time.Second)
	var probes atomic.Int64
	var wg sync.WaitGroup
	results := make(chan PickResult, 64)
	for range 64 {
		wg.Go(func() {
			r, err := o.Pick(info)
			if err != nil {
				t.Error(err)
				return
			}
			if r.Endpoint == "a" {
				probes.Add(1)
			}
			results <- r
		})
	}
	wg.Wait()
	close(results)
	if probes.Load() != 1 {
		t.Fatalf("probes: %d", probes.Load())
	}
	for r := range results {
		r.Done(DoneInfo{Attempted: true})
	}
	requirePick(t, o, info, "a").Done(unavailable)
	clock.advance(2 * time.Second)
	probe := requirePick(t, o, info, "a")
	requirePick(t, o, info, "b")
	probe.Done(unavailable)
	st := o.states["a"].Value.(*outlierState)
	if st.probing.Load() || st.until.Sub(clock.now()) != 3*time.Second {
		t.Fatal("probe did not re-eject")
	}
	clock.advance(3 * time.Second)
	probe = requirePick(t, o, info, "a")
	probe.Done(DoneInfo{})
	if st.probing.Load() || !st.awaitingProbe {
		t.Fatal("abandoned probe lock")
	}
	probe = requirePick(t, o, info, "a")
	probe.Done(DoneInfo{Attempted: true})
	if st.awaitingProbe || st.consecutive != 0 {
		t.Fatal("successful probe did not restore")
	}
}

func TestOutlierProbePanicAndPanicMode(t *testing.T) {
	clock := &strategyClock{}
	panicFailure := false
	o := newTestOutlier(clock, func(opts *OutlierOptions) {
		opts.HalfOpen = true
		opts.IsFailure = func(d DoneInfo) bool {
			if panicFailure {
				panic("application classifier")
			}
			return d.Code != PickFaultOK
		}
	})
	info := memberInfo("a")
	requirePick(t, o, info, "a").Done(unavailable)
	st := o.states["a"].Value.(*outlierState)
	requirePick(t, o, info, "a").Done(unavailable)
	if st.ejections != 1 {
		t.Fatal("panic mode counted ejected attempt")
	}
	clock.advance(time.Second)
	probe := requirePick(t, o, info, "a")
	fallback := requirePick(t, o, info, "a")
	fallback.Done(unavailable)
	if !st.probing.Load() {
		t.Fatal("fallback released another probe")
	}
	panicFailure = true
	func() {
		defer func() {
			if recover() == nil {
				t.Error("expected classifier panic")
			}
		}()
		probe.Done(unavailable)
	}()
	if st.probing.Load() {
		t.Fatal("panic leaked probe lock")
	}
	panicFailure = false
	requirePick(t, o, info, "a").Done(DoneInfo{Attempted: true})
	if st.awaitingProbe {
		t.Fatal("panic prevented recovery")
	}
}

func TestOutlierStaleCompletion(t *testing.T) {
	clock := &strategyClock{}
	o := newTestOutlier(clock, func(opts *OutlierOptions) { opts.HalfOpen = true })
	info := memberInfo("a", "b")
	old := requirePick(t, o, info, "a")
	requirePick(t, o, info, "a").Done(unavailable)
	clock.advance(time.Second)
	requirePick(t, o, info, "a").Done(DoneInfo{Attempted: true})
	old.Done(unavailable)
	st := o.states["a"].Value.(*outlierState)
	if st.ejections != 1 || st.awaitingProbe {
		t.Fatal("stale attempt re-ejected recovered member")
	}
	requirePick(t, o, info, "a")
}

func TestOutlierQuotaAndHealth(t *testing.T) {
	clock := &strategyClock{}
	o := newTestOutlier(clock, func(opts *OutlierOptions) { opts.MaxEjectionPercent = 50 })
	info := memberInfo("a", "b", "c", "d")
	requirePick(t, o, info, "a").Done(unavailable)
	requirePick(t, o, info, "b").Done(unavailable)
	for range 5 {
		requirePick(t, o, info, "c").Done(unavailable)
	}
	if o.states["c"].Value.(*outlierState).ejections != 0 {
		t.Fatal("quota exceeded")
	}
	// Shrinking the membership reduces the existing quota from two to one.
	requirePick(t, o, memberInfo("a", "b"), "b")
	if clock.now().Before(o.states["b"].Value.(*outlierState).until) {
		t.Fatal("filter did not enforce reduced quota")
	}
	all := newTestOutlier(clock, nil)
	requirePick(t, all, memberInfo("a", "b"), "a").Done(unavailable)
	requirePick(t, all, memberInfo("a", "b"), "b").Done(unavailable)
	requirePick(t, all, memberInfo("a", "b"), "a")
	for _, accept := range []string{"b", "none"} {
		h := newTestOutlier(clock, func(opts *OutlierOptions) { opts.IsHealthy = func(endpoint string) bool { return endpoint == accept } })
		want := "a"
		if accept == "b" {
			want = "b"
		}
		requirePick(t, h, memberInfo("a", "b"), want).Done(unavailable)
		if accept == "b" {
			requirePick(t, h, memberInfo("a", "b"), "a")
		}
	}
}

func TestOutlierLRUPriorities(t *testing.T) {
	clock := &strategyClock{}
	o := newTestOutlier(clock, func(opts *OutlierOptions) { opts.ConsecutiveFailures = 2 })
	requirePick(t, o, memberInfo("ejected"), "ejected").Done(unavailable)
	requirePick(t, o, memberInfo("ejected"), "ejected").Done(unavailable)
	requirePick(t, o, memberInfo("partial"), "partial").Done(unavailable)
	for i := range 300 {
		requirePick(t, o, memberInfo(fmt.Sprint(i)), "")
	}
	if len(o.states) != 256 || o.states["ejected"] == nil || o.states["partial"] == nil || o.states["0"] != nil {
		t.Fatal("clean eviction priority")
	}
	// Fill all remaining slots with partial failures, leaving ejected state oldest.
	for i := range 300 {
		requirePick(t, o, memberInfo(fmt.Sprintf("partial-%d", i)), "").Done(unavailable)
	}
	if len(o.states) != 256 || o.states["ejected"] == nil {
		t.Fatal("partial eviction priority")
	}
	clock.advance(time.Second)
	for i := range 300 {
		requirePick(t, o, memberInfo(fmt.Sprintf("clean-%d", i)), "")
	}
	if o.states["ejected"] != nil {
		t.Fatal("expired ejection not evicted")
	}
}

func TestOutlierChildContractsAndMembership(t *testing.T) {
	clock := &strategyClock{}
	info := memberInfo("a", "b", "c")
	info.Method, info.Path, info.Attempt, info.Meta = "GET", "/x", 3, map[string]any{"k": "v"}
	started, ended, done := false, false, false
	o := OutlierDetection(BalancerFunc(func(got PickInfo) (PickResult, error) {
		if got.Method != info.Method || got.Path != info.Path || got.Attempt != info.Attempt || !reflect.DeepEqual(got.Meta, info.Meta) || len(got.Members) != 1 {
			t.Fatal("child PickInfo contract")
		}
		return PickResult{Endpoint: got.Members[0].URL, Start: func() { started = true }, End: func(DoneInfo) { ended = true }, Done: func(DoneInfo) { done = true }}, nil
	}), OutlierOptions{IsHealthy: func(url string) bool { return url == "b" }})
	finishPick(requirePick(t, o, info, "b"), DoneInfo{Attempted: true})
	if !started || !ended || !done {
		t.Fatal("child callbacks lost")
	}
	allowA := true
	p := NewPickFirst(nil).(*pickFirst)
	o = OutlierDetection(p, OutlierOptions{Now: clock.now, IsHealthy: func(url string) bool { return allowA || url != "a" }})
	requirePick(t, o, info, "a")
	allowA = false
	requirePick(t, o, info, "b")
	if p.sticky != "a" {
		t.Fatal("filtered PickFirst forgot sticky")
	}
	allowA = true
	requirePick(t, o, info, "a")
	w := NewWeightedRoundRobin([]WeightedEndpoint{{"a", 5}}, nil).(*weightedRoundRobin)
	o = OutlierDetection(w, OutlierOptions{IsHealthy: func(url string) bool { return allowA || url != "a" }})
	requirePick(t, o, info, "a")
	credit := w.current["a"]
	allowA = false
	requirePick(t, o, info, "b")
	if w.current["a"] != credit {
		t.Fatal("wrapper lost carried credit")
	}
	full := PickInfo{Members: make([]EndpointMember, 300)}
	for i := range full.Members {
		full.Members[i] = EndpointMember{URL: fmt.Sprint(i), Weight: i + 1}
	}
	for _, child := range []Balancer{NewPickFirst(nil), NewP2C(nil)} {
		o := OutlierDetection(child, OutlierOptions{IsHealthy: func(url string) bool { return url == "0" }})
		finishPick(requirePick(t, o, full, "0"), DoneInfo{})
		switch c := child.(type) {
		case *pickFirst:
			if len(c.keys) != 300 {
				t.Fatal("PickFirst full membership capacity")
			}
		case *p2c:
			if len(c.states) != 300 {
				t.Fatal("P2C full membership capacity")
			}
		}
	}
	for _, child := range []Balancer{
		NewPickFirst(&PickFirstOptions{Outlier: &OutlierOptions{}}),
		NewRoundRobin(&RoundRobinOptions{Outlier: &OutlierOptions{}}),
		NewWeightedRoundRobin(nil, &OutlierOptions{}),
		NewP2C(&P2COptions{Outlier: &OutlierOptions{}}),
	} {
		if _, ok := child.(*outlierDetection); !ok {
			t.Fatalf("%T not wrapped", child)
		}
		finishPick(requirePick(t, child, info, ""), DoneInfo{Attempted: true})
	}
	broken := OutlierDetection(BalancerFunc(func(PickInfo) (PickResult, error) { return PickResult{}, ErrNoCandidate }), OutlierOptions{})
	if _, err := broken.Pick(info); !errors.Is(err, ErrNoCandidate) {
		t.Fatal("child error lost")
	}
}

func TestRetryBudgetReserveAndDeposits(t *testing.T) {
	clock := &strategyClock{}
	rb := NewRetryBudget(&RetryBudgetConfig{Now: clock.duration})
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
	clock := &strategyClock{}
	rb := NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: 10 * time.Second, Now: clock.duration})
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
	clock.advance(10*time.Second - time.Nanosecond)
	if rb.AllowRetry() {
		t.Fatal("bucket expired early")
	}
	clock.advance(time.Nanosecond)
	for range 10 {
		if !rb.AllowRetry() {
			t.Fatal("reserve not restored at TTL")
		}
	}
	if rb.AllowRetry() {
		t.Fatal("expired negative bucket counted twice")
	}
	clock.advance(100 * time.Second)
	if !rb.AllowRetry() {
		t.Fatal("large clock jump")
	}
	// Positive credits expire too, including a deposit made in slice zero.
	clock = &strategyClock{}
	rb = NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: 1, MinRetriesPerSecond: 1, TTL: time.Second, Now: clock.duration})
	for range 10 {
		rb.RecordRequest()
	}
	clock.advance(time.Second)
	if !rb.AllowRetry() || rb.AllowRetry() {
		t.Fatal("positive credits survived TTL")
	}
	// Different buckets expire independently.
	clock = &strategyClock{}
	rb = NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: 1, MinRetriesPerSecond: 1, TTL: time.Second, Now: clock.duration})
	rb.AllowRetry()
	clock.advance(500 * time.Millisecond)
	rb.RecordRequest()
	clock.advance(500 * time.Millisecond)
	if !rb.AllowRetry() || !rb.AllowRetry() || rb.AllowRetry() {
		t.Fatal("independent slice accounting")
	}
}

func TestRetryBudgetFractionalTokens(t *testing.T) {
	clock := &strategyClock{}
	rb := NewRetryBudget(&RetryBudgetConfig{PercentCanRetry: 0.0000005, Now: clock.duration})
	rb.RecordRequest()
	rb.RecordRequest()
	if rb.buckets[0].delta != 1 {
		t.Fatal("small positive percentage lost its deposits")
	}
	rb.RecordRequest()
	clock.advance(10 * time.Second)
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

func TestStrategiesConcurrentTorture(t *testing.T) {
	clock := &strategyClock{}
	strategies := []Balancer{
		NewPickFirst(&PickFirstOptions{Failback: time.Millisecond, Shuffle: true, Now: clock.now}),
		NewRoundRobin(nil),
		NewWeightedRoundRobin([]WeightedEndpoint{{"a", 5}, {"b", 1}}, nil),
		NewP2C(&P2COptions{Now: clock.now}),
		OutlierDetection(NewP2C(&P2COptions{Now: clock.now}), OutlierOptions{HalfOpen: true, Now: clock.now, ConsecutiveFailures: 2, BaseEjectionTime: time.Microsecond}),
	}
	rb := NewRetryBudget(&RetryBudgetConfig{Now: clock.duration})
	infos := []PickInfo{memberInfo("a", "b", "c"), memberInfo("b", "c"), memberInfo("", "a", "c", "d")}
	var wg sync.WaitGroup
	for worker := range 64 {
		wg.Go(func() {
			for i := range 1000 {
				clock.advance(time.Microsecond)
				info := infos[(i+worker)%len(infos)]
				for _, strategy := range strategies {
					r, err := strategy.Pick(info)
					if err != nil {
						t.Errorf("%T: %v", strategy, err)
						return
					}
					if !slices.ContainsFunc(info.Members, func(m EndpointMember) bool { return m.URL == r.Endpoint && m.URL != "" }) {
						t.Errorf("invalid candidate: %q", r.Endpoint)
						return
					}
					report := DoneInfo{Attempted: i%7 != 0, Duration: time.Duration(i+1) * time.Microsecond}
					if i%3 == 0 {
						report.Code = PickFaultUnavailable
					}
					finishPick(r, report)
					if r.Done != nil {
						r.Done(report)
					}
				}
				rb.RecordRequest()
				rb.AllowRetry()
			}
		})
	}
	wg.Wait()
	for _, strategy := range strategies {
		if wrapper, ok := strategy.(*outlierDetection); ok {
			strategy = wrapper.child
		}
		if p, ok := strategy.(*p2c); ok {
			for _, entry := range p.states {
				if pending := entry.Value.(*p2cState).pending.Load(); pending != 0 {
					t.Fatalf("leaked pending: %d", pending)
				}
			}
		}
	}
}

func BenchmarkRoundRobin(b *testing.B) {
	r := NewRoundRobin(nil)
	info := memberInfo("a", "b", "c")
	b.ReportAllocs()
	for b.Loop() {
		_, _ = r.Pick(info)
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

func BenchmarkP2C(b *testing.B) {
	for _, choices := range []int{2, 10} {
		b.Run(fmt.Sprint(choices), func(b *testing.B) {
			p := NewP2C(&P2COptions{Choices: choices})
			info := memberInfo("a", "b", "c", "d", "e", "f", "g", "h", "i", "j")
			b.ReportAllocs()
			for b.Loop() {
				r, _ := p.Pick(info)
				finishPick(r, DoneInfo{Attempted: true, Duration: time.Millisecond})
			}
		})
	}
}

func TestPickFirstDuplicateMembers(t *testing.T) {
	p := NewPickFirst(nil).(*pickFirst)
	info := memberInfo("a", "a", "b", "b")
	requirePick(t, p, info, "a").Done(unavailable)
	requirePick(t, p, info, "b").Done(unavailable)
	requirePick(t, p, info, "a")
	if !slices.Equal(p.order, []string{"a", "b"}) || len(p.keys) != 2 {
		t.Fatal(p.order, len(p.keys))
	}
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

func TestOutlierJitterBounds(t *testing.T) {
	for _, tc := range []struct {
		name          string
		ratio, random float64
		want          time.Duration
	}{
		{"NaN draw", .5, math.NaN(), time.Second},
		{"negative draw", .5, -1, time.Second},
		{"clamped penalty", 2, 2, 1500 * time.Millisecond},
		{"NaN ratio", math.NaN(), .5, 1250 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &strategyClock{}
			o := newTestOutlier(clock, func(opts *OutlierOptions) {
				opts.JitterRatio, opts.RandFloat = tc.ratio, func() float64 { return tc.random }
				opts.MaxPenalty = 1500 * time.Millisecond
			})
			requirePick(t, o, memberInfo("a", "b"), "a").Done(unavailable)
			if got := o.states["a"].Value.(*outlierState).until.Sub(clock.now()); got != tc.want {
				t.Fatalf("penalty = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOutlierNonMemberChild(t *testing.T) {
	var events []string
	o := OutlierDetection(BalancerFunc(func(PickInfo) (PickResult, error) {
		return PickResult{Endpoint: "external", Start: func() { events = append(events, "start") }, End: func(DoneInfo) { events = append(events, "end") }, Done: func(DoneInfo) { events = append(events, "done") }}, nil
	}), OutlierOptions{}).(*outlierDetection)
	finishPick(requirePick(t, o, memberInfo("a"), "external"), unavailable)
	if !slices.Equal(events, []string{"start", "end", "done"}) || len(o.states) != 1 || o.states["external"] != nil {
		t.Fatal(events, o.states)
	}
}

func TestP2CMissingCandidateState(t *testing.T) {
	p := NewP2C(nil).(*p2c)
	if _, err := p.pickCandidates(memberInfo("missing"), memberInfo("a").Members); !errors.Is(err, ErrNoCandidate) {
		t.Fatal(err)
	}
	r, err := p.pickCandidates(memberInfo("missing", "a"), memberInfo("a").Members)
	if err != nil || r.Endpoint != "a" {
		t.Fatal(r, err)
	}
	finishPick(r, DoneInfo{})
	if p.states["a"].Value.(*p2cState).pending.Load() != 0 {
		t.Fatal("reservation leaked")
	}
}

func TestWeightedRoundRobinScaleOverflow(t *testing.T) {
	// Two minimum credits overflow when removing the large member changes scale.
	r := NewWeightedRoundRobin([]WeightedEndpoint{{"large", math.MaxFloat64}, {"tiny", math.SmallestNonzeroFloat64}}, nil).(*weightedRoundRobin)
	full := memberInfo("large", "tiny")
	for range 2 {
		requirePick(t, r, full, "large")
	}
	if r.current["tiny"].value != 2*math.SmallestNonzeroFloat64 {
		t.Fatal("tiny member lost carried credit", r.current["tiny"])
	}
	for range 3 {
		requirePick(t, r, memberInfo("tiny"), "tiny")
		credit := r.current["tiny"]
		if credit.value != math.MaxFloat64 || math.IsNaN(credit.residual) || math.IsInf(credit.residual, 0) {
			t.Fatalf("unbounded credit: %+v", credit)
		}
	}
}

func TestPickFirstReorderedPrimaryStartsFailback(t *testing.T) {
	clock := &strategyClock{}
	p := NewPickFirst(&PickFirstOptions{Now: clock.now, Failback: time.Second}).(*pickFirst)
	requirePick(t, p, memberInfo("a", "b"), "a")
	clock.advance(time.Second)
	reordered := memberInfo("b", "a")
	requirePick(t, p, reordered, "a")
	if !p.away || !p.leftPrimaryAt.Equal(clock.now()) {
		t.Fatal(p.away, p.leftPrimaryAt)
	}
	clock.advance(time.Second - time.Nanosecond)
	requirePick(t, p, reordered, "a")
	clock.advance(time.Nanosecond)
	requirePick(t, p, reordered, "b")
	if p.away {
		t.Fatal("failback did not clear away state")
	}
}
