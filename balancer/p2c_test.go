package balancer

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"
)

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
	p := NewP2C(&P2COptions{Decay: time.Second}).(*p2c)
	p.now = clock.now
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
