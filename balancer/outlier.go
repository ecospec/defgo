package balancer

import (
	"container/list"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

type OutlierOptions struct {
	ConsecutiveFailures int
	BaseEjectionTime    time.Duration
	MaxPenalty          time.Duration
	JitterRatio         float64
	HalfOpen            bool
	MaxEjectionPercent  int
	IsFailure           func(DoneInfo) bool
	IsHealthy           func(string) bool
	Now                 func() time.Time
	RandFloat           func() float64
}

type outlierState struct {
	url           string
	consecutive   int
	level         int64
	until         time.Time
	decayedAt     time.Time
	awaitingProbe bool
	probing       atomic.Bool
	ejections     uint64
}

type outlierDetection struct {
	mu      sync.Mutex
	child   Balancer
	opts    OutlierOptions
	states  map[string]*list.Element
	lru     list.List
	members map[string]bool
}

func OutlierDetection(child Balancer, opts OutlierOptions) Balancer {
	if opts.ConsecutiveFailures == 0 {
		opts.ConsecutiveFailures = 5
	}
	if opts.BaseEjectionTime <= 0 {
		opts.BaseEjectionTime = time.Second
	}
	if opts.MaxPenalty <= 0 {
		opts.MaxPenalty = 60 * time.Second
	}
	opts.MaxPenalty = max(opts.MaxPenalty, opts.BaseEjectionTime)
	if opts.JitterRatio == 0 || math.IsNaN(opts.JitterRatio) {
		opts.JitterRatio = 0.5
	}
	opts.JitterRatio = max(0, min(1, opts.JitterRatio))
	if opts.MaxEjectionPercent == 0 {
		opts.MaxEjectionPercent = 100
	}
	opts.MaxEjectionPercent = min(100, opts.MaxEjectionPercent)
	if opts.IsFailure == nil {
		opts.IsFailure = func(d DoneInfo) bool { return d.Code != PickFaultOK }
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.RandFloat == nil {
		opts.RandFloat = rand.Float64
	}
	return &outlierDetection{child: child, opts: opts, states: make(map[string]*list.Element)}
}

func (o *outlierDetection) decay(st *outlierState, now time.Time) {
	if now.Before(st.until) {
		return
	}
	steps := int64(now.Sub(st.decayedAt) / (10 * time.Second))
	if steps > 0 {
		st.level = max(0, st.level-steps)
		st.decayedAt = st.decayedAt.Add(time.Duration(steps) * 10 * time.Second)
	}
}

func (o *outlierDetection) quota() int {
	return len(o.members) * max(0, o.opts.MaxEjectionPercent) / 100
}

func (o *outlierDetection) eject(st *outlierState, now time.Time) {
	ejected := 0
	for endpoint := range o.members {
		if entry := o.states[endpoint]; entry != nil && now.Before(entry.Value.(*outlierState).until) {
			ejected++
		}
	}
	if !o.members[st.url] || ejected >= o.quota() {
		return
	}
	if st.level < math.MaxInt64 {
		st.level++
	}
	penalty := o.opts.MaxPenalty
	if st.level <= int64(o.opts.MaxPenalty/o.opts.BaseEjectionTime) {
		penalty = o.opts.BaseEjectionTime * time.Duration(st.level)
	}
	if o.opts.JitterRatio > 0 && penalty < o.opts.MaxPenalty {
		random := o.opts.RandFloat()
		if math.IsNaN(random) {
			random = 0
		}
		jitter := float64(penalty) * o.opts.JitterRatio * max(0, min(1, random))
		room := o.opts.MaxPenalty - penalty
		if jitter >= float64(room) {
			penalty = o.opts.MaxPenalty
		} else {
			penalty += time.Duration(jitter)
		}
	}
	st.until = now.Add(penalty)
	st.decayedAt = st.until
	st.awaitingProbe = o.opts.HalfOpen
	st.consecutive = 0
	st.ejections++
}

func (o *outlierDetection) Pick(info PickInfo) (PickResult, error) {
	return o.pickCandidates(info, info.Members)
}

func (o *outlierDetection) pickCandidates(info PickInfo, fullMembers []EndpointMember) (PickResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.opts.Now()
	o.members = make(map[string]bool, len(fullMembers))
	for _, member := range fullMembers {
		if member.URL == "" || o.members[member.URL] {
			continue
		}
		o.members[member.URL] = true
		entry := o.states[member.URL]
		if entry == nil {
			entry = o.lru.PushFront(&outlierState{url: member.URL, decayedAt: now})
			o.states[member.URL] = entry
		} else {
			o.lru.MoveToFront(entry)
		}
		o.decay(entry.Value.(*outlierState), now)
	}
	// A shrinking membership must not leave more nodes ejected than its new quota.
	ejected := 0
	for _, member := range fullMembers {
		entry := o.states[member.URL]
		if entry == nil {
			continue
		}
		st := entry.Value.(*outlierState)
		if now.Before(st.until) {
			ejected++
			if ejected > o.quota() {
				st.until, st.decayedAt = now, now
				st.awaitingProbe, st.consecutive = false, 0
			}
		}
	}
	eligible := make([]EndpointMember, 0, len(info.Members))
	for _, member := range info.Members {
		entry := o.states[member.URL]
		if entry == nil {
			continue
		}
		st := entry.Value.(*outlierState)
		if !now.Before(st.until) && !(st.awaitingProbe && st.probing.Load()) {
			eligible = append(eligible, member)
		}
	}
	if o.opts.IsHealthy != nil && len(eligible) > 0 {
		healthy := make([]EndpointMember, 0, len(eligible))
		for _, member := range eligible {
			if o.opts.IsHealthy(member.URL) {
				healthy = append(healthy, member)
			}
		}
		if len(healthy) > 0 {
			eligible = healthy
		}
	}
	panicMode := len(eligible) == 0
	if panicMode {
		eligible = validMembers(info.Members)
	}
	if len(eligible) == 0 {
		o.trim(now, max(256, len(fullMembers)))
		return PickResult{}, ErrNoCandidate
	}
	filtered := info
	filtered.Members = eligible
	var result PickResult
	var err error
	if child, ok := o.child.(candidatePicker); ok {
		result, err = child.pickCandidates(filtered, fullMembers)
	} else {
		result, err = o.child.Pick(filtered)
	}
	if err != nil {
		o.trim(now, max(256, len(fullMembers)))
		return result, err
	}
	entry := o.states[result.Endpoint]
	if entry == nil {
		o.trim(now, max(256, len(fullMembers)))
		return result, nil
	}
	st := entry.Value.(*outlierState)
	startGen := st.ejections
	countedAtPick := !now.Before(st.until)
	probe := false
	if st.awaitingProbe {
		probe = countedAtPick && !panicMode && st.probing.CompareAndSwap(false, true)
		countedAtPick = probe
	}
	childDone := result.Done
	var done atomic.Bool
	result.Done = func(report DoneInfo) {
		if !done.CompareAndSwap(false, true) {
			return
		}
		if probe {
			defer st.probing.Store(false)
		}
		if childDone != nil {
			childDone(report)
		}
		if !report.Attempted || !countedAtPick {
			return
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		if st.ejections != startGen || o.states[st.url] != entry {
			return
		}
		now := o.opts.Now()
		o.decay(st, now)
		if !o.opts.IsFailure(report) {
			st.consecutive = 0
			if probe {
				st.awaitingProbe = false
			}
			return
		}
		if probe {
			o.eject(st, now)
		} else if o.opts.ConsecutiveFailures > 0 {
			st.consecutive++
			if st.consecutive >= o.opts.ConsecutiveFailures {
				o.eject(st, now)
			}
		}
	}
	o.trim(now, max(256, len(fullMembers)))
	return result, nil
}

func (o *outlierDetection) trim(now time.Time, capacity int) {
	for o.lru.Len() > capacity {
		var victim *list.Element
		best := 3
		for entry := o.lru.Back(); entry != nil; entry = entry.Prev() {
			st := entry.Value.(*outlierState)
			priority := 0
			if now.Before(st.until) || st.probing.Load() {
				priority = 2
			} else if st.consecutive > 0 {
				priority = 1
			}
			if priority < best {
				victim, best = entry, priority
				if best == 0 {
					break
				}
			}
		}
		delete(o.states, victim.Value.(*outlierState).url)
		o.lru.Remove(victim)
	}
}
