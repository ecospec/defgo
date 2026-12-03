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
		opts.JitterRatio = 0.5
		opts.MaxPenalty = 1500 * time.Millisecond
	})
	j.randFloat = func() float64 { return 0.5 }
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
	credit := w.current["a"].Int64()
	allowA = false
	requirePick(t, o, info, "b")
	requirePick(t, o, info, "c")
	if w.current["a"].Int64() != credit {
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
