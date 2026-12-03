package balancer

import (
	"errors"
	"math"
	"testing"
)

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
	if r.current != nil {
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
	info := memberInfo("a", "b")
	info.Members[0].Weight = math.MaxInt - 1
	info.Members[1].Weight = math.MaxInt
	for _, want := range []string{"b", "a", "b", "a"} {
		requirePick(t, r, info, want)
	}
}

func TestRoundRobinWeightedMembership(t *testing.T) {
	r := NewRoundRobin().(*roundRobin)
	full := memberInfo("a", "b", "c")
	full.Members[0].Weight = 5
	requirePick(t, r, full, "a")
	credit := r.current["a"].Int64()
	if _, err := r.pickCandidates(PickInfo{}, full.Members); !errors.Is(err, ErrNoCandidate) {
		t.Fatal(err)
	}
	if r.current["a"].Int64() != credit {
		t.Fatal("empty candidates changed carried credit")
	}
	remaining := memberInfo("b", "c")
	remaining.Members[0].Weight = 2
	requirePick(t, r, remaining, "b")
	if _, ok := r.current["a"]; ok {
		t.Fatal("removed member retained credit")
	}
	remaining.Members[0].Weight = 1
	requirePick(t, r, remaining, "")
	if r.current != nil {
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
