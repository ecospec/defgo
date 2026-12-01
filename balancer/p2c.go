package balancer

import (
	"container/list"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type P2COptions struct {
	Choices     int
	PendingOnly bool
	DefaultRTT  time.Duration
	Decay       time.Duration
	Outlier     *OutlierOptions
	Now         func() time.Time
}

type p2cState struct {
	url     string
	pending atomic.Int64
	rtt     float64
	updated time.Time
}

type p2c struct {
	mu     sync.Mutex
	opts   P2COptions
	states map[string]*list.Element
	lru    list.List
}

func NewP2C(opts *P2COptions) Balancer {
	p := &p2c{states: make(map[string]*list.Element)}
	if opts != nil {
		p.opts = *opts
	}
	p.opts.Choices = max(2, min(10, p.opts.Choices))
	if p.opts.DefaultRTT <= 0 {
		p.opts.DefaultRTT = 30 * time.Millisecond
	}
	if p.opts.Decay <= 0 {
		p.opts.Decay = 10 * time.Second
	}
	if p.opts.Now == nil {
		p.opts.Now = time.Now
	}
	if p.opts.Outlier != nil {
		return OutlierDetection(p, *p.opts.Outlier)
	}
	return p
}

func (p *p2c) Pick(info PickInfo) (PickResult, error) {
	return p.pickCandidates(info, info.Members)
}

// drawChoices uses a fixed buffer because Choices never exceeds ten.
func drawChoices(n, choices int, indices *[10]int) int {
	k := min(n, choices)
	if k == 0 {
		return 0
	}
	indices[0] = rand.IntN(n)
	if k == 2 {
		indices[1] = rand.IntN(n - 1)
		if indices[1] >= indices[0] {
			indices[1]++
		}
		return k
	}
	for i := 1; i < k; i++ {
		// Map a draw in the remaining range past sorted occupied positions.
		draw := rand.IntN(n - i)
		var occupied [10]int
		copy(occupied[:], indices[:i])
		slices.Sort(occupied[:i])
		for _, used := range occupied[:i] {
			if draw >= used {
				draw++
			}
		}
		indices[i] = draw
	}
	return k
}

func (p *p2c) cost(st *p2cState, now time.Time) float64 {
	if p.opts.PendingOnly {
		return float64(st.pending.Load())
	}
	elapsed := max(0, now.Sub(st.updated))
	rtt := max(math.SmallestNonzeroFloat64, st.rtt*math.Exp(-float64(elapsed)/float64(p.opts.Decay)))
	return rtt * (float64(st.pending.Load()) + 1)
}

func (p *p2c) pickCandidates(info PickInfo, fullMembers []EndpointMember) (PickResult, error) {
	members := validMembers(info.Members)
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.opts.Now()
	for _, member := range fullMembers {
		if member.URL == "" {
			continue
		}
		entry := p.states[member.URL]
		if entry == nil {
			entry = p.lru.PushFront(&p2cState{url: member.URL, rtt: float64(p.opts.DefaultRTT), updated: now})
			p.states[member.URL] = entry
		} else {
			p.lru.MoveToFront(entry)
		}
	}
	var indices [10]int
	k := drawChoices(len(members), p.opts.Choices, &indices)
	var chosen *p2cState
	for _, i := range indices[:k] {
		entry := p.states[members[i].URL]
		if entry == nil {
			continue
		}
		st := entry.Value.(*p2cState)
		if chosen == nil || p.cost(st, now) < p.cost(chosen, now) {
			chosen = st
		}
	}
	if chosen == nil {
		p.trim(max(256, len(fullMembers)))
		return PickResult{}, ErrNoCandidate
	}
	chosen.pending.Add(1)
	p.trim(max(256, len(fullMembers)))
	var released atomic.Bool
	var started time.Time
	var hasStarted bool
	return PickResult{
		Endpoint: chosen.url,
		Start: func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			if !released.Load() && !hasStarted {
				started, hasStarted = p.opts.Now(), true
			}
		},
		End: func(report DoneInfo) {
			if !released.CompareAndSwap(false, true) {
				return
			}
			chosen.pending.Add(-1)
			if !report.Attempted {
				return
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			now := p.opts.Now()
			sample := float64(report.Duration)
			if report.Duration <= 0 && hasStarted {
				sample = float64(max(0, now.Sub(started)))
			}
			sample = max(math.SmallestNonzeroFloat64, sample)
			if sample > chosen.rtt {
				chosen.rtt = sample
			} else {
				d := math.Exp(-float64(max(0, now.Sub(chosen.updated))) / float64(p.opts.Decay))
				chosen.rtt = max(math.SmallestNonzeroFloat64, chosen.rtt*d+sample*(1-d))
			}
			chosen.updated = now
		},
		Done: func(DoneInfo) {
			if released.CompareAndSwap(false, true) {
				chosen.pending.Add(-1)
			}
		},
	}, nil
}

func (p *p2c) trim(capacity int) {
	for p.lru.Len() > capacity {
		victim := p.lru.Back()
		for entry := p.lru.Back(); entry != nil; entry = entry.Prev() {
			if entry.Value.(*p2cState).pending.Load() == 0 {
				victim = entry
				break
			}
		}
		delete(p.states, victim.Value.(*p2cState).url)
		p.lru.Remove(victim)
	}
}
