package balancer

import (
	"maps"
	"math/big"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
)

type roundRobin struct {
	next       atomic.Uint64
	hasCredits atomic.Bool
	mu         sync.Mutex
	current    map[string]*big.Int
}

// NewRoundRobin rotates through endpoints. If any member has a weight greater
// than one, it uses smooth weighted round-robin. Weights below one count as one.
func NewRoundRobin() Balancer {
	r := &roundRobin{}
	r.next.Store(rand.Uint64())
	return r
}

func (r *roundRobin) Pick(info PickInfo) (PickResult, error) {
	return r.pickCandidates(info, info.Members)
}

func (r *roundRobin) pickCandidates(info PickInfo, fullMembers []EndpointMember) (PickResult, error) {
	weighted := slices.ContainsFunc(fullMembers, func(m EndpointMember) bool { return m.URL != "" && m.Weight > 1 })
	if !weighted && r.hasCredits.Load() {
		r.mu.Lock()
		r.current = nil
		r.hasCredits.Store(false)
		r.mu.Unlock()
	}
	n := 0
	for _, member := range info.Members {
		if member.URL != "" {
			n++
		}
	}
	if n == 0 {
		return PickResult{}, ErrNoCandidate
	}
	if weighted {
		return PickResult{Endpoint: r.pickWeighted(info.Members, fullMembers)}, nil
	}
	i := int(r.next.Add(1) % uint64(n))
	if n == len(info.Members) {
		return PickResult{Endpoint: info.Members[i].URL}, nil
	}
	// The selected nonempty member exists because i is in [0, n).
	for j := 0; ; j++ {
		member := info.Members[j]
		if member.URL != "" {
			if i == 0 {
				return PickResult{Endpoint: member.URL}, nil
			}
			i--
		}
	}
}

func (r *roundRobin) pickWeighted(candidates, fullMembers []EndpointMember) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current == nil {
		r.current = make(map[string]*big.Int, len(fullMembers))
		r.hasCredits.Store(true)
	}
	full := make(map[string]int, len(fullMembers))
	for _, member := range fullMembers {
		if member.URL != "" {
			full[member.URL] = max(1, member.Weight)
		}
	}
	maps.DeleteFunc(r.current, func(endpoint string, _ *big.Int) bool { return full[endpoint] == 0 })
	// The sum of valid int weights can exceed the range of a machine integer.
	var total, weight big.Int
	var best *big.Int
	chosen := ""
	for _, member := range candidates {
		if member.URL == "" {
			continue
		}
		weight.SetInt64(int64(full[member.URL]))
		total.Add(&total, &weight)
		current := r.current[member.URL]
		if current == nil {
			current = new(big.Int)
			r.current[member.URL] = current
		}
		current.Add(current, &weight)
		if best == nil || current.Cmp(best) > 0 {
			chosen = member.URL
			best = current
		}
	}
	best.Sub(best, &total)
	return chosen
}
