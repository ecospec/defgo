package balancer

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type strategyClock struct{ elapsed atomic.Int64 }

func (c *strategyClock) now() time.Time          { return time.Unix(0, c.elapsed.Load()) }
func (c *strategyClock) advance(d time.Duration) { c.elapsed.Add(int64(d)) }

func memberInfo(urls ...string) PickInfo {
	members := make([]EndpointMember, len(urls))
	for i, url := range urls {
		members[i].URL = url
	}
	return PickInfo{Members: members}
}

func requirePick(t *testing.T, b Balancer, info PickInfo, want string) PickResult {
	t.Helper()
	r, err := b.Pick(info)
	if err != nil || (want != "" && r.Endpoint != want) || r.Endpoint == "" {
		t.Fatalf("Pick = %q, %v; want %q", r.Endpoint, err, want)
	}
	return r
}

func finishPick(r PickResult, report DoneInfo) {
	if r.Start != nil {
		r.Start()
	}
	if r.End != nil {
		r.End(report)
	}
	if r.Done != nil {
		r.Done(report)
	}
}

var unavailable = DoneInfo{Attempted: true, Code: PickFaultUnavailable}

func TestPickFaultCodeContract(t *testing.T) {
	want := []PickFaultCode{"", "NET_UNREACHABLE", "NET_UNAVAILABLE", "NET_TIMEOUT", "HTTP_STATUS"}
	got := []PickFaultCode{PickFaultOK, PickFaultUnreachable, PickFaultUnavailable, PickFaultTimeout, PickFaultHTTP}
	if !reflect.DeepEqual(got, want) || ErrNoCandidate.Error() != "defgo/balancer: no candidate endpoint available" {
		t.Fatal("contract constants")
	}
}

func TestBalancerFunc(t *testing.T) {
	info := PickInfo{Members: []EndpointMember{{URL: "https://api.test/", Weight: 2}}, Method: "GET", Path: "/orders", Attempt: 1, Meta: map[string]any{"key": "value"}}
	done := DoneInfo{Attempted: true, Code: PickFaultTimeout, Status: 504, Duration: time.Second, Err: ErrNoCandidate}
	started, ended, finished := false, false, false
	var b Balancer = BalancerFunc(func(got PickInfo) (PickResult, error) {
		if !reflect.DeepEqual(got, info) {
			t.Fatal("PickInfo not forwarded")
		}
		return PickResult{Endpoint: info.Members[0].URL, Start: func() { started = true }, End: func(got DoneInfo) { ended = reflect.DeepEqual(got, done) }, Done: func(got DoneInfo) { finished = reflect.DeepEqual(got, done) }}, nil
	})
	result, err := b.Pick(info)
	if err != nil || result.Endpoint != info.Members[0].URL {
		t.Fatalf("Pick: %+v %v", result, err)
	}
	result.Start()
	result.End(done)
	result.Done(done)
	if !started || !ended || !finished {
		t.Fatal("callback contract")
	}
	_, err = BalancerFunc(func(PickInfo) (PickResult, error) { return PickResult{}, ErrNoCandidate }).Pick(info)
	if !errors.Is(err, ErrNoCandidate) {
		t.Fatal("error not forwarded")
	}
}

func TestStrategiesEmptyMembers(t *testing.T) {
	strategies := []Balancer{NewPickFirst(nil), NewRoundRobin(), NewP2C(nil), OutlierDetection(NewRoundRobin(), OutlierOptions{})}
	for _, b := range strategies {
		for _, info := range []PickInfo{{}, memberInfo("", "")} {
			if _, err := b.Pick(info); !errors.Is(err, ErrNoCandidate) {
				t.Fatalf("%T: %v", b, err)
			}
		}
		r := requirePick(t, b, memberInfo("", "a", ""), "a")
		finishPick(r, DoneInfo{Attempted: true})
	}
}

func TestStrategyCacheShrinksAfterEmptyMembership(t *testing.T) {
	info := PickInfo{Members: make([]EndpointMember, 300)}
	for i := range info.Members {
		info.Members[i].URL = fmt.Sprint(i)
	}
	for _, strategy := range []Balancer{NewPickFirst(nil), NewP2C(nil), OutlierDetection(NewRoundRobin(), OutlierOptions{})} {
		finishPick(requirePick(t, strategy, info, ""), DoneInfo{})
		if _, err := strategy.Pick(PickInfo{}); !errors.Is(err, ErrNoCandidate) {
			t.Fatal(err)
		}
		switch s := strategy.(type) {
		case *pickFirst:
			if len(s.keys) != 256 {
				t.Fatal("PickFirst cache did not shrink")
			}
		case *p2c:
			if len(s.states) != 256 {
				t.Fatal("P2C cache did not shrink")
			}
		case *outlierDetection:
			if len(s.states) != 256 {
				t.Fatal("outlier cache did not shrink")
			}
		}
	}
}

func TestStrategiesConcurrentTorture(t *testing.T) {
	clock := &strategyClock{}
	first := NewPickFirst(&PickFirstOptions{Failback: time.Millisecond, Shuffle: true}).(*pickFirst)
	first.now = clock.now
	peak := NewP2C(nil).(*p2c)
	peak.now = clock.now
	child := NewP2C(nil).(*p2c)
	child.now = clock.now
	outlier := OutlierDetection(child, OutlierOptions{HalfOpen: true, ConsecutiveFailures: 2, BaseEjectionTime: time.Microsecond}).(*outlierDetection)
	outlier.now = clock.now
	strategies := []Balancer{first, NewRoundRobin(), peak, outlier}
	infos := []PickInfo{memberInfo("a", "b", "c"), memberInfo("b", "c"), memberInfo("", "a", "c", "d")}
	infos[0].Members[0].Weight = 5
	infos[2].Members[1].Weight = 5
	var wg sync.WaitGroup
	for worker := range 64 {
		wg.Go(func() {
			for i := range 1000 {
				clock.advance(time.Microsecond)
				info := infos[(i+worker)%len(infos)]
				for _, strategy := range strategies {
					r, err := strategy.Pick(info)
					if err != nil {
						t.Errorf("%T: %v", strategy, err)
						return
					}
					if !slices.ContainsFunc(info.Members, func(m EndpointMember) bool { return m.URL == r.Endpoint && m.URL != "" }) {
						t.Errorf("invalid candidate: %q", r.Endpoint)
						return
					}
					report := DoneInfo{Attempted: i%7 != 0, Duration: time.Duration(i+1) * time.Microsecond}
					if i%3 == 0 {
						report.Code = PickFaultUnavailable
					}
					finishPick(r, report)
					if r.Done != nil {
						r.Done(report)
					}
				}
			}
		})
	}
	wg.Wait()
	for _, strategy := range strategies {
		if wrapper, ok := strategy.(*outlierDetection); ok {
			strategy = wrapper.child
		}
		if p, ok := strategy.(*p2c); ok {
			for _, entry := range p.states {
				if pending := entry.Value.(*p2cState).pending.Load(); pending != 0 {
					t.Fatalf("leaked pending: %d", pending)
				}
			}
		}
	}
}
