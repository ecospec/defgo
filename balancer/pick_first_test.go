package balancer

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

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
