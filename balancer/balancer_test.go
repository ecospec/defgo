package balancer

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type strategyClock struct{ elapsed atomic.Int64 }

func (c *strategyClock) now() time.Time          { return time.Unix(0, c.elapsed.Load()) }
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

func TestPickFaultCodeContract(t *testing.T) {
	want := []PickFaultCode{"", "NET_UNREACHABLE", "NET_UNAVAILABLE", "NET_TIMEOUT", "HTTP_STATUS"}
	got := []PickFaultCode{PickFaultOK, PickFaultUnreachable, PickFaultUnavailable, PickFaultTimeout, PickFaultHTTP}
	if !reflect.DeepEqual(got, want) || ErrNoCandidate.Error() != "defgo/balancer: no candidate endpoint available" {
		t.Fatal("contract constants")
	}
}

func TestBalancerFunc(t *testing.T) {
	info := PickInfo{Members: []EndpointMember{{URL: "https://api.test/", Weight: 2}}, Method: "GET", Path: "/orders", Attempt: 1, Meta: map[string]any{"key": "value"}}
	done := DoneInfo{Attempted: true, Code: PickFaultTimeout, Status: 504, Duration: time.Second, Err: ErrNoCandidate}
	started, ended, finished := false, false, false
	var b Balancer = BalancerFunc(func(got PickInfo) (PickResult, error) {
		if !reflect.DeepEqual(got, info) {
			t.Fatal("PickInfo not forwarded")
		}
		return PickResult{Endpoint: info.Members[0].URL, Start: func() { started = true }, End: func(got DoneInfo) { ended = reflect.DeepEqual(got, done) }, Done: func(got DoneInfo) { finished = reflect.DeepEqual(got, done) }}, nil
	})
	result, err := b.Pick(info)
	if err != nil || result.Endpoint != info.Members[0].URL {
		t.Fatalf("Pick: %+v %v", result, err)
	}
	result.Start()
	result.End(done)
	result.Done(done)
	if !started || !ended || !finished {
		t.Fatal("callback contract")
	}
	_, err = BalancerFunc(func(PickInfo) (PickResult, error) { return PickResult{}, ErrNoCandidate }).Pick(info)
	if !errors.Is(err, ErrNoCandidate) {
		t.Fatal("error not forwarded")
	}
}

func TestStrategiesEmptyMembers(t *testing.T) {
	strategies := []Balancer{NewPickFirst(nil), NewRoundRobin(), NewP2C(nil), OutlierDetection(NewRoundRobin(), OutlierOptions{})}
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

func TestStrategyCacheShrinksAfterEmptyMembership(t *testing.T) {
	info := PickInfo{Members: make([]EndpointMember, 300)}
	for i := range info.Members {
		info.Members[i].URL = fmt.Sprint(i)
	}
	for _, strategy := range []Balancer{NewPickFirst(nil), NewP2C(nil), OutlierDetection(NewRoundRobin(), OutlierOptions{})} {
		finishPick(requirePick(t, strategy, info, ""), DoneInfo{})
		if _, err := strategy.Pick(PickInfo{}); !errors.Is(err, ErrNoCandidate) {
			t.Fatal(err)
		}
		switch s := strategy.(type) {
		case *pickFirst:
			if len(s.keys.m) != 256 {
				t.Fatal("PickFirst cache did not shrink")
			}
		case *p2c:
			if len(s.states.m) != 256 {
				t.Fatal("P2C cache did not shrink")
			}
		case *outlierDetection:
			if len(s.states.m) != 256 {
				t.Fatal("outlier cache did not shrink")
			}
		}
	}
}

func TestStrategiesConcurrentTorture(t *testing.T) {
	clock := &strategyClock{}
	first := NewPickFirst(&PickFirstOptions{Failback: time.Millisecond, Shuffle: true}).(*pickFirst)
	first.now = clock.now
	peak := NewP2C(nil).(*p2c)
	peak.now = clock.now
	child := NewP2C(nil).(*p2c)
	child.now = clock.now
	outlier := OutlierDetection(child, OutlierOptions{HalfOpen: true, ConsecutiveFailures: 2, BaseEjectionTime: time.Microsecond}).(*outlierDetection)
	outlier.now = clock.now
	strategies := []Balancer{first, NewRoundRobin(), peak, outlier}
	infos := []PickInfo{memberInfo("a", "b", "c"), memberInfo("b", "c"), memberInfo("", "a", "c", "d")}
	infos[0].Members[0].Weight = 5
	infos[2].Members[1].Weight = 5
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
			}
		})
	}
	wg.Wait()
	for _, strategy := range strategies {
		if wrapper, ok := strategy.(*outlierDetection); ok {
			strategy = wrapper.child
		}
		if p, ok := strategy.(*p2c); ok {
			for _, entry := range p.states.m {
				if pending := entry.val.pending.Load(); pending != 0 {
					t.Fatalf("leaked pending: %d", pending)
				}
			}
		}
	}
}

func TestPickFirstSticky(t *testing.T) {
	p := NewPickFirst(nil)
	single := memberInfo("a")
	if allocs := testing.AllocsPerRun(100, func() {
		r, err := p.Pick(single)
		if err != nil || r.Endpoint != "a" {
			t.Fatal(r, err)
		}
		r.Done(DoneInfo{})
	}); allocs != 0 {
		t.Fatalf("single-endpoint fast path allocs = %g", allocs)
	}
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
	p := NewPickFirst(&PickFirstOptions{Failback: time.Second}).(*pickFirst)
	p.now = clock.now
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
	for _, entry := range p.keys.m {
		entry.val = 1
	}
	p.keys.rawFull = nil
	requirePick(t, p, info, "")
	if !slices.Equal(p.order, []string{"a", "b", "c"}) {
		t.Fatal("shuffle ties unstable")
	}
	for i := range 300 {
		requirePick(t, p, memberInfo(fmt.Sprint(i)), "")
	}
	if len(p.keys.m) != 256 || p.keys.m["a"] != nil || p.keys.m["299"] == nil {
		t.Fatal("unbounded or incorrect LRU")
	}
}

func TestPickFirstDuplicateMembers(t *testing.T) {
	p := NewPickFirst(nil).(*pickFirst)
	info := memberInfo("a", "a", "b", "b")
	requirePick(t, p, info, "a").Done(unavailable)
	requirePick(t, p, info, "b").Done(unavailable)
	requirePick(t, p, info, "a")
	if !slices.Equal(p.order, []string{"a", "b"}) || len(p.keys.m) != 2 {
		t.Fatal(p.order, len(p.keys.m))
	}
}

func TestPickFirstReorderedPrimaryStartsFailback(t *testing.T) {
	clock := &strategyClock{}
	p := NewPickFirst(&PickFirstOptions{Failback: time.Second}).(*pickFirst)
	p.now = clock.now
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

func TestRoundRobinDistributionAndAllocations(t *testing.T) {
	r := NewRoundRobin().(*roundRobin)
	r.next.Store(0)
	info := memberInfo("a", "b", "c")
	info.Members[0].Weight = -1
	info.Members[1].Weight = 1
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
	info = memberInfo("", "a", "", "b")
	info.Members[0].Weight = 5
	for range 200 {
		counts[requirePick(t, r, info, "").Endpoint]++
	}
	if counts["a"] != 100 || counts["b"] != 100 {
		t.Fatal(counts)
	}
	if r.slots != nil {
		t.Fatal("unweighted picks allocated weighted state")
	}
}

func TestRoundRobinWeighted(t *testing.T) {
	r := NewRoundRobin()
	info := memberInfo("", "a", "b", "c")
	info.Members[1].Weight = 5
	info.Members[2].Weight = -1
	for range 2 {
		for _, want := range []string{"a", "a", "b", "a", "c", "a", "a"} {
			requirePick(t, r, info, want)
		}
	}
}

func TestRoundRobinLargeWeights(t *testing.T) {
	r := NewRoundRobin()
	small := memberInfo("a", "b")
	small.Members[0].Weight = 2
	requirePick(t, r, small, "a")
	info := memberInfo("", "a", "b")
	info.Members[1].Weight = math.MaxInt - 1
	info.Members[2].Weight = math.MaxInt
	for _, want := range []string{"b", "a", "b", "a"} {
		requirePick(t, r, info, want)
	}
	info2 := memberInfo("a", "b", "c")
	info2.Members[0].Weight = math.MaxInt - 1
	info2.Members[1].Weight = math.MaxInt
	info2.Members[2].Weight = 2
	requirePick(t, r, info2, "b")

	rDup := NewRoundRobin()
	dup := memberInfo("a", "a", "b")
	dup.Members[0].Weight = 2
	dup.Members[1].Weight = 5
	requirePick(t, rDup, dup, "a")

	r2 := NewRoundRobin().(*roundRobin)
	wInfo := memberInfo("a", "b", "c")
	wInfo.Members[0].Weight = 5
	if allocs := testing.AllocsPerRun(100, func() { _, _ = r2.Pick(wInfo) }); allocs != 0 {
		t.Fatalf("weighted int64 fast path allocs = %g", allocs)
	}
	_, _ = r2.pickCandidates(memberInfo("b", "a", "c"), wInfo.Members)
}

func rrCredit(r *roundRobin, url string) (int64, bool) {
	for _, s := range r.slots {
		if s.url == url {
			return int64(s.curLo), true
		}
	}
	return 0, false
}

func TestRoundRobinWeightedMembership(t *testing.T) {
	r := NewRoundRobin().(*roundRobin)
	full := memberInfo("a", "b", "c")
	full.Members[0].Weight = 5
	requirePick(t, r, full, "a")
	credit, _ := rrCredit(r, "a")
	if _, err := r.pickCandidates(PickInfo{}, full.Members); !errors.Is(err, ErrNoCandidate) {
		t.Fatal(err)
	}
	if got, _ := rrCredit(r, "a"); got != credit {
		t.Fatal("empty candidates changed carried credit")
	}
	remaining := memberInfo("b", "c")
	remaining.Members[0].Weight = 2
	requirePick(t, r, remaining, "b")
	if _, ok := rrCredit(r, "a"); ok {
		t.Fatal("removed member retained credit")
	}
	remaining.Members[0].Weight = 1
	requirePick(t, r, remaining, "")
	if r.slots != nil {
		t.Fatal("unweighted membership retained weighted state")
	}
	requirePick(t, r, full, "a")
}

func BenchmarkRoundRobin(b *testing.B) {
	r := NewRoundRobin()
	info := memberInfo("a", "b", "c")
	b.ReportAllocs()
	for b.Loop() {
		_, _ = r.Pick(info)
	}
}

func BenchmarkPickFirst(b *testing.B) {
	for _, info := range []PickInfo{memberInfo("a"), memberInfo("a", "b", "c", "d", "e")} {
		b.Run(fmt.Sprint(len(info.Members)), func(b *testing.B) {
			p := NewPickFirst(nil)
			b.ReportAllocs()
			for b.Loop() {
				r, _ := p.Pick(info)
				r.Done(DoneInfo{})
			}
		})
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
	st := &p.states.m[first.Endpoint].val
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
	if p.states.m[second.Endpoint].val.pending.Load() != 0 {
		t.Fatal("Done then End double released")
	}
}

func TestP2CPeakEWMA(t *testing.T) {
	clock := &strategyClock{}
	p := NewP2C(&P2COptions{Decay: time.Second}).(*p2c)
	p.now = clock.now
	info := memberInfo("a")
	r := requirePick(t, p, info, "a")
	r.Start()
	clock.advance(100 * time.Millisecond)
	r.End(DoneInfo{Attempted: true})
	r.Done(DoneInfo{Attempted: true})
	st := &p.states.m["a"].val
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
	// When clock hasn't advanced past st.updated (dt <= 0) and sample <= st.rtt, math.Exp is skipped and rtt stays unchanged.
	r = requirePick(t, p, info, "a")
	r.End(DoneInfo{Attempted: true, Duration: 2 * time.Millisecond})
	got := st.rtt
	r = requirePick(t, p, info, "a")
	r.Start()
	r.End(DoneInfo{Attempted: true, Duration: time.Millisecond})
	if st.rtt != got {
		t.Fatalf("dt <= 0 altered rtt: %g want %g", st.rtt, got)
	}
}

func TestP2CWallClockAndConcurrentStartEnd(t *testing.T) {
	p := NewP2C(&P2COptions{Decay: time.Second}).(*p2c)
	info := memberInfo("a")
	r := requirePick(t, p, info, "a")
	r.Start()
	r.Start() // idempotent Start on wall-clock path
	p.mu.Lock()
	p.states.m["a"].val.updated = p.states.m["a"].val.updated.Add(-100 * time.Millisecond)
	p.mu.Unlock()
	r.End(DoneInfo{Attempted: true, Duration: 250 * time.Microsecond})
	r.Done(DoneInfo{Attempted: true, Duration: 250 * time.Microsecond})
	st := &p.states.m["a"].val
	if st.pending.Load() != 0 || st.rtt <= 0 || st.rtt >= float64(30*time.Millisecond) {
		t.Fatalf("unexpected wall-clock state: pending=%d rtt=%g", st.pending.Load(), st.rtt)
	}
	r2 := requirePick(t, p, info, "a")
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			r2.Start()
			r2.End(DoneInfo{Attempted: true})
			r2.Done(DoneInfo{Attempted: true})
		})
	}
	wg.Wait()
	if st.pending.Load() != 0 {
		t.Fatalf("leaked pending: %d", st.pending.Load())
	}
}

func TestP2CLRU(t *testing.T) {
	p := NewP2C(nil).(*p2c)
	busy := requirePick(t, p, memberInfo("busy"), "busy")
	for i := range 300 {
		r := requirePick(t, p, memberInfo(fmt.Sprint(i)), "")
		r.Done(DoneInfo{})
	}
	if len(p.states.m) != 256 || p.states.m["busy"] == nil || p.states.m["0"] != nil {
		t.Fatal("idle eviction priority")
	}
	busy.Done(DoneInfo{})
	for i := range 300 {
		requirePick(t, p, memberInfo(fmt.Sprintf("busy-%d", i)), "")
	}
	if len(p.states.m) != 256 {
		t.Fatal("in-flight churn exceeded bound")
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
	if p.states.m["a"].val.pending.Load() != 0 {
		t.Fatal("reservation leaked")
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

func firstCandidate(info PickInfo) (PickResult, error) {
	if len(info.Members) == 0 {
		return PickResult{}, ErrNoCandidate
	}
	return PickResult{Endpoint: info.Members[0].URL}, nil
}

func newTestOutlier(clock *strategyClock, mutate func(*OutlierOptions)) *outlierDetection {
	opts := OutlierOptions{ConsecutiveFailures: 1, JitterRatio: -1}
	if mutate != nil {
		mutate(&opts)
	}
	o := OutlierDetection(BalancerFunc(firstCandidate), opts).(*outlierDetection)
	o.now = clock.now
	return o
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
		if o.states.m["a"].val.ejections != 0 {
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
		st := &o.states.m["a"].val
		if st.until.Sub(clock.now()) != penalty {
			t.Fatalf("penalty: %v want %v", st.until.Sub(clock.now()), penalty)
		}
		clock.advance(penalty)
	}
	st := &o.states.m["a"].val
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
		opts.JitterRatio = 0.5
		opts.MaxPenalty = 1500 * time.Millisecond
	})
	j.randFloat = func() float64 { return 0.5 }
	requirePick(t, j, info, "a").Done(unavailable)
	js := &j.states.m["a"].val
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
	st := &o.states.m["a"].val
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
	st := &o.states.m["a"].val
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
	st := &o.states.m["a"].val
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
	if o.states.m["c"].val.ejections != 0 {
		t.Fatal("quota exceeded")
	}
	// Shrinking the membership reduces the existing quota from two to one.
	requirePick(t, o, memberInfo("a", "b"), "b")
	if clock.now().Before(o.states.m["b"].val.until) {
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
	if len(o.states.m) != 256 || o.states.m["ejected"] == nil || o.states.m["partial"] == nil || o.states.m["0"] != nil {
		t.Fatal("clean eviction priority")
	}
	// Fill all remaining slots with partial failures, leaving ejected state oldest.
	for i := range 300 {
		requirePick(t, o, memberInfo(fmt.Sprintf("partial-%d", i)), "").Done(unavailable)
	}
	if len(o.states.m) != 256 || o.states.m["ejected"] == nil {
		t.Fatal("partial eviction priority")
	}
	clock.advance(time.Second)
	for i := range 300 {
		requirePick(t, o, memberInfo(fmt.Sprintf("clean-%d", i)), "")
	}
	if o.states.m["ejected"] != nil {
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
	sticky := OutlierDetection(p, OutlierOptions{IsHealthy: func(url string) bool { return allowA || url != "a" }}).(*outlierDetection)
	sticky.now = clock.now
	requirePick(t, sticky, info, "a")
	allowA = false
	requirePick(t, sticky, info, "b")
	if p.sticky != "a" {
		t.Fatal("filtered PickFirst forgot sticky")
	}
	allowA = true
	requirePick(t, sticky, info, "a")
	w := NewRoundRobin().(*roundRobin)
	info.Members[0].Weight = 5
	o = OutlierDetection(w, OutlierOptions{IsHealthy: func(url string) bool { return allowA || url != "a" }})
	requirePick(t, o, info, "a")
	credit, _ := rrCredit(w, "a")
	allowA = false
	requirePick(t, o, info, "b")
	requirePick(t, o, info, "c")
	if got, _ := rrCredit(w, "a"); got != credit {
		t.Fatal("wrapper lost carried credit")
	}
	allowA = true
	requirePick(t, o, info, "a")
	full := PickInfo{Members: make([]EndpointMember, 300)}
	for i := range full.Members {
		full.Members[i] = EndpointMember{URL: fmt.Sprint(i), Weight: i + 1}
	}
	for _, child := range []Balancer{NewPickFirst(nil), NewP2C(nil)} {
		o := OutlierDetection(child, OutlierOptions{IsHealthy: func(url string) bool { return url == "0" }})
		finishPick(requirePick(t, o, full, "0"), DoneInfo{})
		switch c := child.(type) {
		case *pickFirst:
			if len(c.keys.m) != 300 {
				t.Fatal("PickFirst full membership capacity")
			}
		case *p2c:
			if len(c.states.m) != 300 {
				t.Fatal("P2C full membership capacity")
			}
		}
	}
	for _, child := range []Balancer{
		NewPickFirst(&PickFirstOptions{Outlier: &OutlierOptions{}}),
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
				opts.JitterRatio = tc.ratio
				opts.MaxPenalty = 1500 * time.Millisecond
			})
			o.randFloat = func() float64 { return tc.random }
			requirePick(t, o, memberInfo("a", "b"), "a").Done(unavailable)
			if got := o.states.m["a"].val.until.Sub(clock.now()); got != tc.want {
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
	extInfo := memberInfo("a")
	finishPick(requirePick(t, o, extInfo, "external"), unavailable)
	finishPick(requirePick(t, o, extInfo, "external"), DoneInfo{Attempted: true})
	if !slices.Equal(events, []string{"start", "end", "done", "start", "end", "done"}) || len(o.states.m) != 1 || o.states.m["external"] != nil {
		t.Fatal(events, o.states.m)
	}
	var calls int
	flaky := OutlierDetection(BalancerFunc(func(info PickInfo) (PickResult, error) {
		calls++
		if calls > 1 {
			return PickResult{}, ErrNoCandidate
		}
		return PickResult{Endpoint: info.Members[0].URL}, nil
	}), OutlierOptions{})
	twenty := make([]EndpointMember, 20)
	for i := range twenty {
		twenty[i] = EndpointMember{URL: fmt.Sprintf("https://n%d.test", i), Weight: 1}
	}
	info20 := PickInfo{Members: twenty}
	rrOut := OutlierDetection(NewRoundRobin(), OutlierOptions{})
	finishPick(requirePick(t, rrOut, info20, ""), DoneInfo{Attempted: true})
	finishPick(requirePick(t, rrOut, info20, ""), DoneInfo{Attempted: true})
	flakyInfo := memberInfo("a", "b")
	finishPick(requirePick(t, flaky, flakyInfo, "a"), DoneInfo{Attempted: true})
	if _, err := flaky.Pick(flakyInfo); !errors.Is(err, ErrNoCandidate) {
		t.Fatalf("expected fast child error, got %v", err)
	}
}
