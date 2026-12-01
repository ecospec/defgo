package balancer

import (
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
)

type WeightedEndpoint struct {
	URL    string
	Weight float64
}

type RoundRobinOptions struct {
	Weights []WeightedEndpoint
	Outlier *OutlierOptions
}

type roundRobin struct {
	next atomic.Uint64
}

type weightedRoundRobin struct {
	mu       sync.Mutex
	weights  map[string]float64
	current  map[string]smoothCredit
	exponent int
}

type smoothCredit struct{ value, residual float64 }

func (c *smoothCredit) add(weight float64) {
	// Keep the addition's roundoff so equal weights retain their tie order.
	sum := c.value + weight
	part := sum - c.value
	c.residual += (c.value - (sum - part)) + (weight - part)
	c.value = sum + c.residual
	c.residual -= c.value - sum
}

func NewRoundRobin(opts *RoundRobinOptions) Balancer {
	if opts != nil && len(opts.Weights) > 0 {
		return NewWeightedRoundRobin(opts.Weights, opts.Outlier)
	}
	r := &roundRobin{}
	r.next.Store(rand.Uint64())
	if opts != nil && opts.Outlier != nil {
		return OutlierDetection(r, *opts.Outlier)
	}
	return r
}

func NewWeightedRoundRobin(endpoints []WeightedEndpoint, opts *OutlierOptions) Balancer {
	r := &weightedRoundRobin{weights: make(map[string]float64, len(endpoints)), current: make(map[string]smoothCredit)}
	for _, endpoint := range endpoints {
		weight := endpoint.Weight
		if weight <= 0 || math.IsNaN(weight) || math.IsInf(weight, 0) {
			weight = 1
		}
		r.weights[endpoint.URL] = weight
	}
	if opts != nil {
		return OutlierDetection(r, *opts)
	}
	return r
}

func (r *roundRobin) Pick(info PickInfo) (PickResult, error) {
	n := 0
	for _, member := range info.Members {
		if member.URL != "" {
			n++
		}
	}
	if n == 0 {
		return PickResult{}, ErrNoCandidate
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

func (r *weightedRoundRobin) Pick(info PickInfo) (PickResult, error) {
	return r.pickCandidates(info, info.Members)
}

func (r *weightedRoundRobin) weight(member EndpointMember) float64 {
	if weight, ok := r.weights[member.URL]; ok {
		return weight
	}
	if member.Weight > 0 {
		return float64(member.Weight)
	}
	return 1
}

func (r *weightedRoundRobin) pickCandidates(info PickInfo, fullMembers []EndpointMember) (PickResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	full := make(map[string]float64, len(fullMembers))
	maxWeight := 0.0
	for _, member := range fullMembers {
		if member.URL != "" {
			weight := r.weight(member)
			full[member.URL] = weight
			maxWeight = max(maxWeight, weight)
		}
	}
	_, exponent := math.Frexp(maxWeight)
	exponent-- // Scaling by a power of two preserves representable weight ratios.
	for endpoint, current := range r.current {
		if _, ok := full[endpoint]; !ok {
			delete(r.current, endpoint)
		} else {
			// Membership changes can change scale by more than the float exponent range.
			current.value = math.Ldexp(current.value, r.exponent-exponent)
			current.residual = math.Ldexp(current.residual, r.exponent-exponent)
			if math.IsInf(current.value, 0) {
				current.value = math.Copysign(math.MaxFloat64, current.value)
				current.residual = 0
			}
			r.current[endpoint] = current
		}
	}
	r.exponent = exponent
	chosen := ""
	var total, best smoothCredit
	for _, member := range info.Members {
		weight, ok := full[member.URL]
		if !ok {
			continue
		}
		weight = max(math.SmallestNonzeroFloat64, math.Ldexp(weight, -exponent))
		total.add(weight)
		current := r.current[member.URL]
		current.add(weight)
		r.current[member.URL] = current
		if chosen == "" || current.value > best.value || (current.value == best.value && current.residual > best.residual) {
			chosen = member.URL
			best = current
		}
	}
	if chosen == "" {
		return PickResult{}, ErrNoCandidate
	}
	best.add(-total.value)
	best.add(-total.residual)
	r.current[chosen] = best
	return PickResult{Endpoint: chosen}, nil
}
