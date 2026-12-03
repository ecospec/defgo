package wire

import (
	"cmp"
	"context"
	"encoding/binary"
	jsonv2 "encoding/json/v2"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ecospec/defgo/balancer"
)

type Placement struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
	Body    any
}

type DirectPlacement struct {
	Path, Query string
	RawPath     bool
	Headers     http.Header
	Body        any
}

type RetryDecisionInput struct {
	Kind, Method, Endpoint string
	Attempt, Status        int
	Cause                  error
	Retryable              bool
	Headers                http.Header
	RetryAfter             time.Duration
	HasRetryAfter          bool
}

type RetryPolicy struct {
	MaxRetries                                         int
	NoRetries, IgnoreRetryAfter                        bool
	BaseDelay, MaxDelay, MaxRetryAfter, AttemptTimeout time.Duration
	Factor, Jitter                                     float64
	Methods                                            []string
	StatusCodes                                        []int
	ShouldRetry                                        func(RetryDecisionInput) (bool, error)
	Budget                                             *RetryBudgetConfig
}

type ClientRuntime struct {
	Transport                       http.RoundTripper
	BaseHeaders                     http.Header
	JSONOptions                     jsonv2.Options
	Retry                           *RetryPolicy
	RetryBudget                     *RetryBudget
	MaxResponseBytes, MaxDrainBytes int64
	Middleware, AttemptMiddleware   []func(http.RoundTripper) http.RoundTripper
	Endpoints                       []string
	PickEndpoint                    func(meta map[string]any, method, path string, attempt int) (balancer.PickResult, *url.URL, error)
	ResolveEndpointURL              func(baseEndpoint, path string, query url.Values, websocket bool) (*url.URL, error)
}

// CallInfoView is a read-only snapshot of call context metadata for internal packages.
// Callers must not mutate Meta.
type CallInfoView struct {
	Kind, Method, Path, Endpoint, CorrelationID string
	Attempt                                     int
	Meta                                        map[string]any
}

var (
	ExtractClient func(client any) *ClientRuntime
	// PeekCallInfo returns a read-only CallInfoView from ctx without cloning Meta.
	PeekCallInfo func(context.Context) (CallInfoView, bool)
)

func NewCorrelationID() string {
	const hex = "0123456789abcdef"
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:8], rand.Uint64())
	binary.LittleEndian.PutUint64(b[8:], rand.Uint64())
	b[6], b[8] = (b[6]&0x0f)|0x40, (b[8]&0x3f)|0x80
	var out [36]byte
	for i, j := 0, 0; i < 16; i, j = i+1, j+2 {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[j], j = '-', j+1
		}
		out[j], out[j+1] = hex[b[i]>>4], hex[b[i]&0x0f]
	}
	return string(out[:])
}

func CloneRetryPolicy(r *RetryPolicy) *RetryPolicy {
	if r == nil {
		return nil
	}
	c := *r
	c.Methods, c.StatusCodes = slices.Clone(r.Methods), slices.Clone(r.StatusCodes)
	if r.Budget != nil {
		c.Budget = new(*r.Budget)
	}
	return &c
}

func NormalizeRetryPolicy(r RetryPolicy) *RetryPolicy {
	p := CloneRetryPolicy(&r)
	if p.NoRetries || p.MaxRetries < 0 {
		p.MaxRetries = 0
	} else {
		p.MaxRetries = cmp.Or(p.MaxRetries, 3)
	}
	p.BaseDelay, p.MaxDelay, p.MaxRetryAfter = cmp.Or(max(0, p.BaseDelay), time.Second), cmp.Or(max(0, p.MaxDelay), 30*time.Second), cmp.Or(max(0, p.MaxRetryAfter), time.Minute)
	if p.Factor <= 0 {
		p.Factor = 2
	}
	if p.Jitter == 0 {
		p.Jitter = .2
	} else if p.Jitter < 0 {
		p.Jitter = 0
	}
	if p.Methods == nil {
		p.Methods = []string{http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete}
	}
	for i := range p.Methods {
		p.Methods[i] = strings.ToUpper(p.Methods[i])
	}
	if p.StatusCodes == nil {
		p.StatusCodes = []int{429, 502, 503, 504}
	}
	p.Budget = cmp.Or(p.Budget, &RetryBudgetConfig{PercentCanRetry: .2, MinRetriesPerSecond: 10, TTL: 10 * time.Second})
	return p
}

func EligibleForRetry(p *RetryPolicy, method string) bool {
	return p != nil && !p.NoRetries && p.MaxRetries > 0 && (method == "" || slices.Contains(p.Methods, method))
}

func ApplyMiddlewares[H any, MW ~func(H) H](base H, list []MW) H {
	for _, mw := range slices.Backward(list) {
		base = mw(base)
	}
	return base
}

func MergeHeaders(dst, src http.Header) {
	for k, v := range src {
		dst[http.CanonicalHeaderKey(k)] = slices.Clone(v)
	}
}
