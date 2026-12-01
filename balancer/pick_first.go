package balancer

import (
	"cmp"
	"container/list"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// candidatePicker preserves membership state when a wrapper filters candidates.
type candidatePicker interface {
	pickCandidates(PickInfo, []EndpointMember) (PickResult, error)
}

func validMembers(members []EndpointMember) []EndpointMember {
	for i, member := range members {
		if member.URL == "" {
			valid := make([]EndpointMember, 0, len(members)-1)
			valid = append(valid, members[:i]...)
			for _, member := range members[i+1:] {
				if member.URL != "" {
					valid = append(valid, member)
				}
			}
			return valid
		}
	}
	return members
}

type PickFirstOptions struct {
	Failback time.Duration
	Shuffle  bool
	Outlier  *OutlierOptions
	Now      func() time.Time
}

type firstMember struct {
	url string
	key uint64
}

type pickFirst struct {
	mu            sync.Mutex
	opts          PickFirstOptions
	keys          map[string]*list.Element
	lru           list.List
	order         []string
	sticky        string
	generation    uint64
	leftPrimaryAt time.Time
	away          bool
}

func NewPickFirst(opts *PickFirstOptions) Balancer {
	p := &pickFirst{keys: make(map[string]*list.Element)}
	if opts != nil {
		p.opts = *opts
	}
	if p.opts.Now == nil {
		p.opts.Now = time.Now
	}
	if p.opts.Outlier != nil {
		return OutlierDetection(p, *p.opts.Outlier)
	}
	return p
}

func (p *pickFirst) Pick(info PickInfo) (PickResult, error) {
	return p.pickCandidates(info, info.Members)
}

func (p *pickFirst) pickCandidates(info PickInfo, fullMembers []EndpointMember) (PickResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	full := validMembers(fullMembers)
	order := make([]string, 0, len(full))
	seen := make(map[string]bool, len(full))
	for _, member := range full {
		if seen[member.URL] {
			continue
		}
		seen[member.URL] = true
		order = append(order, member.URL)
		entry := p.keys[member.URL]
		if entry == nil {
			entry = p.lru.PushFront(firstMember{url: member.URL, key: rand.Uint64()})
			p.keys[member.URL] = entry
		} else {
			p.lru.MoveToFront(entry)
		}
	}
	for p.lru.Len() > max(256, len(fullMembers)) {
		entry := p.lru.Back()
		delete(p.keys, entry.Value.(firstMember).url)
		p.lru.Remove(entry)
	}
	if p.opts.Shuffle {
		slices.SortStableFunc(order, func(a, b string) int {
			return cmp.Compare(p.keys[a].Value.(firstMember).key, p.keys[b].Value.(firstMember).key)
		})
	}
	p.order = order
	if len(order) == 0 {
		p.sticky, p.away = "", false
		p.generation++
		return PickResult{}, ErrNoCandidate
	}
	now := p.opts.Now()
	if !seen[p.sticky] {
		p.move(order[0], now)
	}
	available := make(map[string]bool, len(info.Members))
	for _, member := range info.Members {
		if member.URL != "" {
			available[member.URL] = true
		}
	}
	if p.sticky == order[0] {
		p.away = false
	} else if !p.away {
		p.leftPrimaryAt, p.away = now, true
	}
	if p.opts.Failback > 0 && p.away && now.Sub(p.leftPrimaryAt) >= p.opts.Failback && available[order[0]] {
		p.move(order[0], now)
	}
	start := slices.Index(order, p.sticky)
	for offset := range len(order) {
		chosen := order[(start+offset)%len(order)]
		if !available[chosen] {
			continue
		}
		generation := p.generation
		return PickResult{Endpoint: chosen, Done: func(report DoneInfo) {
			if !report.Attempted || (report.Code != PickFaultUnreachable && report.Code != PickFaultUnavailable) {
				return
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.sticky != chosen || p.generation != generation || len(p.order) == 0 {
				return
			}
			i := slices.Index(p.order, chosen)
			p.move(p.order[(i+1)%len(p.order)], p.opts.Now())
		}}, nil
	}
	return PickResult{}, ErrNoCandidate
}

func (p *pickFirst) move(endpoint string, now time.Time) {
	p.sticky = endpoint
	p.generation++
	if endpoint == p.order[0] {
		p.away = false
	} else if !p.away {
		p.leftPrimaryAt, p.away = now, true
	}
}
