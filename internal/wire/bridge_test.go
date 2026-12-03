package wire

import (
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"
	"uuid"
)

func TestBridgeNewCorrelationID(t *testing.T) {
	seen := make(map[string]struct{}, 32)
	for range 32 {
		id := NewCorrelationID()
		if id == "" {
			t.Fatal("NewCorrelationID() returned empty string")
		}
		parsed, err := uuid.Parse(id)
		if err != nil {
			t.Fatalf("uuid.Parse(%q): %v", id, err)
		}
		if parsed == uuid.Nil() || parsed.String() != id {
			t.Fatalf("unexpected UUID %v for %q", parsed, id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("NewCorrelationID() returned duplicate %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestBridgeStructs(t *testing.T) {
	p := Placement{
		Path:    map[string]string{"id": "42"},
		Query:   url.Values{"filter": {"active"}},
		Headers: http.Header{"X-Trace": {"abc"}},
		Body:    map[string]string{"name": "widget"},
	}
	if p.Path["id"] != "42" || p.Query.Get("filter") != "active" || p.Headers.Get("X-Trace") != "abc" {
		t.Fatalf("unexpected Placement: %+v", p)
	}
	body, ok := p.Body.(map[string]string)
	if !ok || body["name"] != "widget" {
		t.Fatalf("unexpected Placement.Body: %#v", p.Body)
	}

	cause := errors.New("temporary failure")
	input := RetryDecisionInput{
		Kind:          "http",
		Attempt:       2,
		Cause:         cause,
		Retryable:     true,
		Method:        http.MethodGet,
		Endpoint:      "https://api.test",
		Status:        503,
		Headers:       http.Header{"Retry-After": {"1"}},
		RetryAfter:    time.Second,
		HasRetryAfter: true,
	}

	budget := &RetryBudgetConfig{
		PercentCanRetry:     0.2,
		MinRetriesPerSecond: 1,
		TTL:                 10 * time.Second,
	}
	policy := RetryPolicy{
		MaxRetries:       3,
		NoRetries:        false,
		BaseDelay:        100 * time.Millisecond,
		MaxDelay:         2 * time.Second,
		Factor:           2.0,
		Jitter:           0.25,
		MaxRetryAfter:    5 * time.Second,
		AttemptTimeout:   time.Second,
		Methods:          []string{http.MethodGet, http.MethodHead},
		StatusCodes:      []int{http.StatusTooManyRequests, http.StatusServiceUnavailable},
		IgnoreRetryAfter: false,
		ShouldRetry: func(in RetryDecisionInput) (bool, error) {
			if !errors.Is(in.Cause, cause) {
				return false, errors.New("missing cause")
			}
			return in.Retryable && in.HasRetryAfter && in.Status == http.StatusServiceUnavailable, nil
		},
		Budget: budget,
	}

	retry, err := policy.ShouldRetry(input)
	if err != nil || !retry {
		t.Fatalf("ShouldRetry() = (%v, %v), want (true, nil)", retry, err)
	}
	if policy.MaxRetries != 3 || policy.NoRetries || policy.BaseDelay != 100*time.Millisecond || policy.MaxDelay != 2*time.Second ||
		policy.Factor != 2.0 || policy.Jitter != 0.25 || policy.MaxRetryAfter != 5*time.Second || policy.AttemptTimeout != time.Second ||
		len(policy.Methods) != 2 || len(policy.StatusCodes) != 2 || policy.IgnoreRetryAfter || policy.Budget != budget {
		t.Fatalf("unexpected RetryPolicy: %+v", policy)
	}
	if input.Kind != "http" || input.Attempt != 2 || input.Method != http.MethodGet ||
		input.Endpoint != "https://api.test" || input.Headers.Get("Retry-After") != "1" || input.RetryAfter != time.Second {
		t.Fatalf("unexpected RetryDecisionInput: %+v", input)
	}
}
