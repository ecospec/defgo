// Package balancer implements endpoint selection and outlier ejection for defgo clients.
package balancer

import (
	"cmp"
	"errors"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

var ErrNoCandidate = errors.New("defgo/balancer: no candidate endpoint available")

type PickFaultCode string

const (
	PickFaultOK          PickFaultCode = ""
	PickFaultUnreachable PickFaultCode = "NET_UNREACHABLE"
	PickFaultUnavailable PickFaultCode = "NET_UNAVAILABLE"
	PickFaultTimeout     PickFaultCode = "NET_TIMEOUT"
	PickFaultHTTP        PickFaultCode = "HTTP_STATUS"
)

type EndpointMember struct {
	URL    string
	Weight int
}
type PickInfo struct {
	Members      []EndpointMember
	Method, Path string
	Attempt      int
	Meta         map[string]any
}
type DoneInfo struct {
	Attempted bool
	Code      PickFaultCode
	Status    int
	Duration  time.Duration
	Err       error
}
type PickResult struct {
	Endpoint  string
	Start     func()
	End, Done func(DoneInfo)
}
type Balancer interface {
	Pick(PickInfo) (PickResult, error)
}
type BalancerFunc func(info PickInfo) (PickResult, error)

func (f BalancerFunc) Pick(info PickInfo) (PickResult, error) { return f(info) }

type candidatePicker interface {
	pickCandidates(PickInfo, []EndpointMember) (PickResult, error)
}

func noopStart()        {}
func noopDone(DoneInfo) {}
func validMembers(m []EndpointMember) []EndpointMember {
	if !slices.ContainsFunc(m, func(e EndpointMember) bool { return e.URL == "" }) {
		return m
	}
	return slices.DeleteFunc(slices.Clone(m), func(e EndpointMember) bool { return e.URL == "" })
}
func sameURLs(urls []string, m []EndpointMember) bool {
	if len(urls) != len(m) {
		return false
	}
	for i, u := range urls {
		if m[i].URL != u {
			return false
		}
	}
	return true
}

type lruEntry[V any] struct {
	key string
	seq uint64
	val V
}
type lruCache[V any] struct {
	seq     uint64
	m       map[string]*lruEntry[V]
	rawFull []string
	nodes   []*lruEntry[V]
}

func (c *lruCache[V]) sync(full []EndpointMember, init func() V) bool {
	if sameURLs(c.rawFull, full) {
		return false
	}
	if c.m == nil {
		c.m = map[string]*lruEntry[V]{}
	}
	c.rawFull, c.nodes = make([]string, len(full)), c.nodes[:0]
	start := c.seq
	for i, m := range full {
		if c.rawFull[i] = m.URL; m.URL == "" {
			continue
		}
		e := c.m[m.URL]
		if e != nil && e.seq > start {
			continue
		}
		if e == nil {
			e = &lruEntry[V]{key: m.URL, val: init()}
			c.m[m.URL] = e
		}
		c.seq++
		e.seq = c.seq
		c.nodes = append(c.nodes, e)
	}
	return true
}
func (c *lruCache[V]) trim(limit int, prio func(*V) int) {
	for len(c.m) > limit {
		victim, bestP, bestSeq := "", math.MaxInt, uint64(math.MaxUint64)
		for k, e := range c.m {
			p := 0
			if prio != nil {
				p = prio(&e.val)
			}
			if p < bestP || (p == bestP && e.seq < bestSeq) {
				victim, bestP, bestSeq = k, p, e.seq
			}
		}
		delete(c.m, victim)
	}
}

type PickFirstOptions struct {
	Failback time.Duration
	Shuffle  bool
	Outlier  *OutlierOptions
}
type pfSnap struct {
	rawFull []string
	primary string
	done    func(DoneInfo)
}
type pickFirst struct {
	mu                  sync.Mutex
	opts                PickFirstOptions
	now                 func() time.Time
	keys                lruCache[uint64]
	order               []string
	sticky              string
	generation, doneGen uint64
	leftPrimaryAt       time.Time
	away                bool
	stateful            atomic.Bool
	fast                atomic.Pointer[pfSnap]
	doneFn              func(DoneInfo)
}

func NewPickFirst(opts *PickFirstOptions) Balancer {
	p := &pickFirst{now: time.Now}
	if opts != nil {
		p.opts = *opts
	}
	if p.opts.Outlier != nil {
		return OutlierDetection(p, *p.opts.Outlier)
	}
	return p
}
func (p *pickFirst) Pick(info PickInfo) (PickResult, error) {
	return p.pickCandidates(info, info.Members)
}
func (p *pickFirst) pickCandidates(info PickInfo, full []EndpointMember) (PickResult, error) {
	samePtr := len(info.Members) == len(full) && unsafe.SliceData(info.Members) == unsafe.SliceData(full)
	if !p.opts.Shuffle && !p.stateful.Load() && samePtr && len(full) == 1 && full[0].URL != "" {
		return PickResult{Endpoint: full[0].URL, Done: noopDone}, nil
	}
	if s := p.fast.Load(); s != nil && samePtr && sameURLs(s.rawFull, full) {
		return PickResult{Endpoint: s.primary, Done: s.done}, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.stateful.Load() {
		p.stateful.Store(true)
	}
	if p.keys.sync(full, rand.Uint64) {
		p.fast.Store(nil)
		p.keys.trim(max(256, len(full)), nil)
		if p.opts.Shuffle {
			slices.SortStableFunc(p.keys.nodes, func(a, b *lruEntry[uint64]) int { return cmp.Compare(a.val, b.val) })
		}
		p.order = p.order[:0]
		for _, n := range p.keys.nodes {
			p.order = append(p.order, n.key)
		}
	}
	if len(p.order) == 0 {
		p.sticky, p.away, p.generation = "", false, p.generation+1
		p.fast.Store(nil)
		return PickResult{}, ErrNoCandidate
	}
	allAvail := samePtr || sameURLs(p.keys.rawFull, info.Members)
	if p.sticky != p.order[0] {
		if !slices.Contains(p.order, p.sticky) {
			p.sticky, p.generation = p.order[0], p.generation+1
		} else if p.opts.Failback > 0 {
			now := p.now()
			if !p.away {
				p.leftPrimaryAt, p.away = now, true
			}
			if now.Sub(p.leftPrimaryAt) >= p.opts.Failback && (allAvail || slices.ContainsFunc(info.Members, func(m EndpointMember) bool { return m.URL == p.order[0] })) {
				p.sticky, p.generation = p.order[0], p.generation+1
			}
		}
	}
	p.away = p.sticky != p.order[0]
	chosen := p.sticky
	if !allAvail {
		chosen = ""
		for off, start := 0, slices.Index(p.order, p.sticky); off < len(p.order); off++ {
			if c := p.order[(start+off)%len(p.order)]; slices.ContainsFunc(info.Members, func(m EndpointMember) bool { return m.URL == c }) {
				chosen = c
				break
			}
		}
		if chosen == "" {
			return PickResult{}, ErrNoCandidate
		}
	}
	done := noopDone
	if len(p.order) > 1 && chosen == p.sticky {
		if p.doneFn == nil || p.doneGen != p.generation {
			gen := p.generation
			p.doneGen, p.doneFn = gen, func(d DoneInfo) {
				if !d.Attempted || (d.Code != PickFaultUnreachable && d.Code != PickFaultUnavailable) {
					return
				}
				p.mu.Lock()
				defer p.mu.Unlock()
				if p.sticky == chosen && p.generation == gen && len(p.order) > 0 {
					next := p.order[(slices.Index(p.order, chosen)+1)%len(p.order)]
					if next != p.order[0] && !p.away && p.opts.Failback > 0 {
						p.leftPrimaryAt = p.now()
					}
					p.sticky, p.generation, p.away = next, p.generation+1, next != p.order[0]
					p.fast.Store(nil)
				}
			}
		}
		done = p.doneFn
	}
	if !p.opts.Shuffle && chosen == p.order[0] && p.fast.Load() == nil {
		p.fast.Store(&pfSnap{rawFull: p.keys.rawFull, primary: chosen, done: done})
	}
	return PickResult{Endpoint: chosen, Done: done}, nil
}

type rrSlot struct {
	url           string
	weight, curLo uint64
	curHi         int64
}
type roundRobin struct {
	next       atomic.Uint64
	hasCredits atomic.Bool
	mu         sync.Mutex
	rawFull    []EndpointMember
	slots      []rrSlot
}

func NewRoundRobin() Balancer { r := &roundRobin{}; r.next.Store(rand.Uint64()); return r }
func (r *roundRobin) Pick(info PickInfo) (PickResult, error) {
	return r.pickCandidates(info, info.Members)
}
func (r *roundRobin) pickCandidates(info PickInfo, full []EndpointMember) (PickResult, error) {
	if slices.ContainsFunc(full, func(m EndpointMember) bool { return m.URL != "" && m.Weight > 1 }) {
		return r.pickWeighted(info.Members, full)
	}
	if r.hasCredits.Load() {
		r.mu.Lock()
		r.rawFull, r.slots = nil, nil
		r.hasCredits.Store(false)
		r.mu.Unlock()
	}
	n := 0
	for _, m := range info.Members {
		if m.URL != "" {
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
	for j := 0; ; j++ {
		if m := info.Members[j]; m.URL != "" {
			if i == 0 {
				return PickResult{Endpoint: m.URL}, nil
			}
			i--
		}
	}
}
func (r *roundRobin) pickWeighted(candidates, full []EndpointMember) (PickResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.hasCredits.Load() || !slices.EqualFunc(r.rawFull, full, func(a, b EndpointMember) bool { return a.URL == b.URL && a.Weight == max(1, b.Weight) }) {
		r.hasCredits.Store(true)
		r.rawFull = make([]EndpointMember, len(full))
		slots := make([]rrSlot, 0, len(full))
		for i, m := range full {
			w := max(1, m.Weight)
			if r.rawFull[i] = (EndpointMember{URL: m.URL, Weight: w}); m.URL == "" {
				continue
			}
			if idx := slices.IndexFunc(slots, func(s rrSlot) bool { return s.url == m.URL }); idx >= 0 {
				slots[idx].weight = uint64(w)
				continue
			}
			var prev rrSlot
			if j := slices.IndexFunc(r.slots, func(s rrSlot) bool { return s.url == m.URL }); j >= 0 {
				prev = r.slots[j]
			}
			slots = append(slots, rrSlot{url: m.URL, weight: uint64(w), curLo: prev.curLo, curHi: prev.curHi})
		}
		r.slots = slots
	}
	same := len(candidates) == len(r.slots) && slices.EqualFunc(candidates, r.slots, func(m EndpointMember, s rrSlot) bool { return m.URL == s.url })
	var totLo uint64
	var totHi int64
	best := -1
	for i, m := range candidates {
		idx := i
		if !same {
			if m.URL == "" {
				continue
			}
			idx = slices.IndexFunc(r.slots, func(s rrSlot) bool { return s.url == m.URL })
		}
		s := &r.slots[idx]
		lo, c := bits.Add64(s.curLo, s.weight, 0)
		s.curLo, s.curHi = lo, s.curHi+int64(c)
		totLo, c = bits.Add64(totLo, s.weight, 0)
		totHi += int64(c)
		if best < 0 || s.curHi > r.slots[best].curHi || (s.curHi == r.slots[best].curHi && s.curLo > r.slots[best].curLo) {
			best = idx
		}
	}
	if best < 0 {
		return PickResult{}, ErrNoCandidate
	}
	lo, b := bits.Sub64(r.slots[best].curLo, totLo, 0)
	r.slots[best].curLo, r.slots[best].curHi = lo, r.slots[best].curHi-totHi-int64(b)
	return PickResult{Endpoint: r.slots[best].url}, nil
}

type P2COptions struct {
	Choices           int
	PendingOnly       bool
	DefaultRTT, Decay time.Duration
	Outlier           *OutlierOptions
}
type p2cState struct {
	pending atomic.Int64
	rtt     float64
	updated time.Time
}
type p2c struct {
	mu       sync.Mutex
	opts     P2COptions
	invDecay float64
	epoch    time.Time
	now      func() time.Time
	states   lruCache[p2cState]
}

func NewP2C(opts *P2COptions) Balancer {
	p := &p2c{epoch: time.Now()}
	if opts != nil {
		p.opts = *opts
	}
	p.opts.Choices = max(2, min(10, p.opts.Choices))
	p.opts.DefaultRTT = cmp.Or(max(0, p.opts.DefaultRTT), 30*time.Millisecond)
	p.opts.Decay = cmp.Or(max(0, p.opts.Decay), 10*time.Second)
	p.invDecay = 1 / float64(p.opts.Decay)
	if p.opts.Outlier != nil {
		return OutlierDetection(p, *p.opts.Outlier)
	}
	return p
}
func (p *p2c) Pick(info PickInfo) (PickResult, error) { return p.pickCandidates(info, info.Members) }
func drawChoices(n, choices int, indices *[10]int) int {
	k := min(n, choices)
	if k == 2 && n <= math.MaxInt32 {
		r := rand.Uint64()
		a := int((uint64(uint32(r)) * uint64(n)) >> 32)
		b := int((uint64(uint32(r>>32)) * uint64(n-1)) >> 32)
		if b >= a {
			indices[0], indices[1] = a, b+1
		} else {
			indices[0], indices[1] = b, a
		}
		return 2
	}
	for i := range k {
		draw, pos := rand.IntN(n-i), 0
		for pos < i && draw >= indices[pos] {
			draw, pos = draw+1, pos+1
		}
		copy(indices[pos+1:i+1], indices[pos:i])
		indices[pos] = draw
	}
	return k
}
func (p *p2c) cost(st *p2cState, now time.Time) float64 {
	if p.opts.PendingOnly {
		return float64(st.pending.Load())
	}
	rtt := st.rtt
	if dt := now.Sub(st.updated); dt > 0 {
		rtt = max(math.SmallestNonzeroFloat64, rtt*math.Exp(-float64(dt)*p.invDecay))
	}
	return rtt * (float64(st.pending.Load()) + 1)
}
func (p *p2c) pickCandidates(info PickInfo, full []EndpointMember) (PickResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var now time.Time
	if p.now != nil {
		now = p.now()
	} else {
		now = time.Now()
	}
	if p.states.sync(full, func() p2cState { return p2cState{rtt: float64(p.opts.DefaultRTT), updated: now} }) {
		defer p.states.trim(max(256, len(full)), func(st *p2cState) int { return cmp.Compare(st.pending.Load(), 0) })
	}
	samePtr := len(info.Members) == len(full) && unsafe.SliceData(info.Members) == unsafe.SliceData(full)
	same := len(p.states.nodes) == len(info.Members) && (samePtr || sameURLs(p.states.rawFull, info.Members))
	members, n := info.Members, len(p.states.nodes)
	if !same {
		members = validMembers(info.Members)
		n = len(members)
	}
	var chosen *lruEntry[p2cState]
	var bestCost float64
	var indices [10]int
	for _, i := range indices[:drawChoices(n, p.opts.Choices, &indices)] {
		var e *lruEntry[p2cState]
		if same {
			e = p.states.nodes[i]
		} else {
			e = p.states.m[members[i].URL]
		}
		if e != nil {
			if c := p.cost(&e.val, now); chosen == nil || c < bestCost {
				chosen, bestCost = e, c
			}
		}
	}
	if chosen == nil {
		return PickResult{}, ErrNoCandidate
	}
	chosen.val.pending.Add(1)
	a, startFn := &p2cAttempt{st: &chosen.val}, noopStart
	if !p.opts.PendingOnly {
		a.p, startFn = p, a.start
	}
	endFn := a.end
	return PickResult{Endpoint: chosen.key, Start: startFn, End: endFn, Done: endFn}, nil
}

type p2cAttempt struct {
	p           *p2c
	st          *p2cState
	released    atomic.Bool
	startedNano atomic.Int64
	started     time.Time
	hasStarted  bool
}

func (a *p2cAttempt) start() {
	if a.p.now == nil {
		if !a.released.Load() && a.startedNano.Load() == 0 {
			a.startedNano.CompareAndSwap(0, max(0, int64(time.Since(a.p.epoch)))+1)
		}
		return
	}
	a.p.mu.Lock()
	if !a.released.Load() && !a.hasStarted {
		a.started, a.hasStarted = a.p.now(), true
	}
	a.p.mu.Unlock()
}
func (a *p2cAttempt) end(report DoneInfo) {
	if !a.released.CompareAndSwap(false, true) {
		return
	}
	if a.st.pending.Add(-1); a.p == nil || !report.Attempted {
		return
	}
	var startedNano int64
	if a.p.now == nil && report.Duration <= 0 {
		startedNano = a.startedNano.Load()
	}
	a.p.mu.Lock()
	defer a.p.mu.Unlock()
	var now time.Time
	sample := float64(report.Duration)
	if a.p.now == nil {
		now = time.Now()
		if report.Duration <= 0 && startedNano > 0 {
			sample = float64(max(0, now.Sub(a.p.epoch)-time.Duration(startedNano-1)))
		}
	} else {
		now = a.p.now()
		if report.Duration <= 0 && a.hasStarted {
			sample = float64(max(0, now.Sub(a.started)))
		}
	}
	if report.Code != PickFaultOK {
		penalty := max(float64(a.p.opts.DefaultRTT)*2, a.st.rtt*2)
		if capPenalty := float64(a.p.opts.Decay); capPenalty > 0 && penalty > capPenalty {
			penalty = capPenalty
		}
		if penalty > sample {
			sample = penalty
		}
	}
	if sample = max(math.SmallestNonzeroFloat64, sample); sample > a.st.rtt {
		a.st.rtt = sample
	} else if dt := now.Sub(a.st.updated); dt > 0 {
		d := math.Exp(-float64(dt) * a.p.invDecay)
		a.st.rtt = max(math.SmallestNonzeroFloat64, a.st.rtt*d+sample*(1-d))
	}
	a.st.updated = now
}

type OutlierOptions struct {
	ConsecutiveFailures, MaxEjectionPercent int
	BaseEjectionTime, MaxPenalty            time.Duration
	JitterRatio                             float64
	HalfOpen                                bool
	IsFailure                               func(DoneInfo) bool
	IsHealthy                               func(string) bool
}
type outlierState struct {
	consecutive      int
	level            int64
	until, decayedAt time.Time
	awaitingProbe    bool
	probing          atomic.Bool
	ejections        uint64
}
type outlierDetection struct {
	mu        sync.Mutex
	child     Balancer
	opts      OutlierOptions
	now       func() time.Time
	randFloat func() float64
	states    lruCache[outlierState]
}

func OutlierDetection(child Balancer, opts OutlierOptions) Balancer {
	opts.ConsecutiveFailures = cmp.Or(opts.ConsecutiveFailures, 5)
	opts.BaseEjectionTime = cmp.Or(max(0, opts.BaseEjectionTime), time.Second)
	opts.MaxPenalty = max(cmp.Or(max(0, opts.MaxPenalty), 60*time.Second), opts.BaseEjectionTime)
	if opts.JitterRatio == 0 || math.IsNaN(opts.JitterRatio) {
		opts.JitterRatio = 0.5
	}
	opts.JitterRatio, opts.MaxEjectionPercent = max(0, min(1, opts.JitterRatio)), min(100, cmp.Or(opts.MaxEjectionPercent, 100))
	if opts.IsFailure == nil {
		opts.IsFailure = func(d DoneInfo) bool { return d.Code != PickFaultOK }
	}
	return &outlierDetection{child: child, opts: opts, now: time.Now, randFloat: rand.Float64}
}
func decayOutlier(st *outlierState, now time.Time) {
	if st.level > 0 && !now.Before(st.until) {
		if steps := int64(now.Sub(st.decayedAt) / (10 * time.Second)); steps > 0 {
			st.level, st.decayedAt = max(0, st.level-steps), st.decayedAt.Add(time.Duration(steps)*10*time.Second)
		}
	}
}
func (o *outlierDetection) Pick(info PickInfo) (PickResult, error) {
	return o.pickCandidates(info, info.Members)
}
func (o *outlierDetection) pickCandidates(info PickInfo, full []EndpointMember) (PickResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.now()
	if o.states.sync(full, func() outlierState { return outlierState{decayedAt: now} }) {
		defer o.states.trim(max(256, len(full)), func(st *outlierState) int {
			if now.Before(st.until) || st.probing.Load() {
				return 2
			}
			return min(1, st.consecutive)
		})
	}
	quota, ejected, anyProbing := len(o.states.nodes)*max(0, o.opts.MaxEjectionPercent)/100, 0, false
	for _, n := range o.states.nodes {
		st := &n.val
		decayOutlier(st, now)
		if now.Before(st.until) {
			if ejected++; ejected > quota {
				st.until, st.decayedAt, st.awaitingProbe, st.consecutive = now, now, false, 0
			}
		} else if st.awaitingProbe && st.probing.Load() {
			anyProbing = true
		}
	}
	eligible := info.Members
	if o.opts.IsHealthy != nil || ejected > 0 || anyProbing || len(o.states.nodes) != len(info.Members) || !sameURLs(o.states.rawFull, info.Members) {
		eligible = make([]EndpointMember, 0, len(info.Members))
		var healthy []EndpointMember
		for _, m := range info.Members {
			if e := o.states.m[m.URL]; e != nil && !now.Before(e.val.until) && !(e.val.awaitingProbe && e.val.probing.Load()) {
				if eligible = append(eligible, m); o.opts.IsHealthy != nil && o.opts.IsHealthy(m.URL) {
					healthy = append(healthy, m)
				}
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
		return PickResult{}, ErrNoCandidate
	}
	filtered := info
	filtered.Members = eligible
	var res PickResult
	var err error
	if child, ok := o.child.(candidatePicker); ok {
		res, err = child.pickCandidates(filtered, full)
	} else {
		res, err = o.child.Pick(filtered)
	}
	if err != nil {
		return res, err
	}
	entry := o.states.m[res.Endpoint]
	if entry == nil {
		return res, nil
	}
	st, startGen, counted, probe := &entry.val, entry.val.ejections, !now.Before(entry.val.until), false
	if st.awaitingProbe {
		probe = counted && !panicMode && st.probing.CompareAndSwap(false, true)
		counted = probe
	}
	childDone := res.Done
	var done atomic.Bool
	res.Done = func(report DoneInfo) {
		if !done.CompareAndSwap(false, true) {
			return
		}
		if probe {
			defer st.probing.Store(false)
		}
		if childDone != nil {
			childDone(report)
		}
		if report.Attempted && counted {
			o.finish(entry, startGen, probe, report)
		}
	}
	return res, nil
}
func (o *outlierDetection) finish(entry *lruEntry[outlierState], startGen uint64, probe bool, report DoneInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	st := &entry.val
	if st.ejections != startGen || o.states.m[entry.key] != entry {
		return
	}
	now := o.now()
	decayOutlier(st, now)
	if !o.opts.IsFailure(report) {
		st.consecutive = 0
		if probe {
			st.awaitingProbe = false
		}
		return
	}
	if !probe {
		if st.consecutive++; o.opts.ConsecutiveFailures <= 0 || st.consecutive < o.opts.ConsecutiveFailures {
			return
		}
	}
	ejected := 0
	for _, n := range o.states.nodes {
		if now.Before(n.val.until) {
			ejected++
		}
	}
	if !slices.Contains(o.states.nodes, entry) || ejected >= len(o.states.nodes)*max(0, o.opts.MaxEjectionPercent)/100 {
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
		r := min(1, max(0, o.randFloat()))
		if math.IsNaN(r) {
			r = 0
		}
		if j := float64(penalty) * o.opts.JitterRatio * r; j >= float64(o.opts.MaxPenalty-penalty) {
			penalty = o.opts.MaxPenalty
		} else {
			penalty += time.Duration(j)
		}
	}
	st.until, st.decayedAt, st.awaitingProbe, st.consecutive, st.ejections = now.Add(penalty), now.Add(penalty), o.opts.HalfOpen, 0, st.ejections+1
}
