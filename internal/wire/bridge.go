package wire

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/url"
	"time"
	"uuid"

	"github.com/ecospec/defgo/balancer"
)

// Placement holds serialized wire data derived from an operation input value.
type Placement struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
	Body    any
}

// RetryDecisionInput describes a retry candidate for ShouldRetry callbacks.
type RetryDecisionInput struct {
	Kind          string
	Attempt       int
	Cause         error
	Retryable     bool
	Method        string
	Endpoint      string
	Status        int
	Headers       http.Header
	RetryAfter    time.Duration
	HasRetryAfter bool
}

// RetryPolicy holds normalized retry configuration shared across transports.
type RetryPolicy struct {
	MaxRetries       int
	NoRetries        bool
	BaseDelay        time.Duration
	MaxDelay         time.Duration
	Factor           float64
	Jitter           float64
	MaxRetryAfter    time.Duration
	AttemptTimeout   time.Duration
	Methods          []string
	StatusCodes      []int
	IgnoreRetryAfter bool
	ShouldRetry      func(RetryDecisionInput) (bool, error)
	Budget           *RetryBudgetConfig
}

// ClientRuntime exposes internal Client wiring to sse and ws without cluttering
// package defgo's exported API.
type ClientRuntime struct {
	Transport          http.RoundTripper
	BaseHeaders        http.Header
	JSONOptions        jsonv2.Options
	Retry              *RetryPolicy
	RetryBudget        *RetryBudget
	MaxResponseBytes   int64
	MaxDrainBytes      int64
	Middleware         []func(http.RoundTripper) http.RoundTripper
	AttemptMiddleware  []func(http.RoundTripper) http.RoundTripper
	Endpoints          []string
	PickEndpoint       func(meta map[string]any, method, path string, attempt int) (balancer.PickResult, *url.URL, error)
	ResolveEndpointURL func(baseEndpoint, path string, query url.Values, websocket bool) (*url.URL, error)
}

// ExtractClient is registered by package defgo in init() to extract
// internal runtime state from a *defgo.Client.
var ExtractClient func(client any) *ClientRuntime

// NewCorrelationID returns a new UUIDv4 string for request correlation.
func NewCorrelationID() string { return uuid.New().String() }
