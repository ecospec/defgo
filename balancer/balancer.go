// Package balancer implements endpoint selection and outlier ejection for
// defgo clients.
//
// Strategies implement [Balancer] and include sticky [NewPickFirst],
// weight-aware [NewRoundRobin], and latency/load-aware [NewP2C]. Wrap any
// balancer with [OutlierDetection] to eject failing endpoints.
package balancer

import (
	"errors"
	"time"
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
	Members []EndpointMember
	Method  string
	Path    string
	Attempt int
	Meta    map[string]any
}
type DoneInfo struct {
	Attempted bool
	Code      PickFaultCode
	Status    int
	Duration  time.Duration
	Err       error
}
type PickResult struct {
	Endpoint string
	Start    func()
	End      func(DoneInfo)
	Done     func(DoneInfo)
}

type Balancer interface {
	Pick(info PickInfo) (PickResult, error)
}
type BalancerFunc func(info PickInfo) (PickResult, error)

func (f BalancerFunc) Pick(info PickInfo) (PickResult, error) { return f(info) }

var _ Balancer = BalancerFunc(nil)
