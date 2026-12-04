package wire

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/ecospec/defgo/balancer"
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
		Path:    "/items/42",
		Query:   "filter=active",
		RawPath: true,
		Headers: http.Header{"X-Trace": {"abc"}},
		Body:    map[string]string{"name": "widget"},
	}
	if p.Path != "/items/42" || p.Query != "filter=active" || !p.RawPath || p.Headers.Get("X-Trace") != "abc" {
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
	view := CallInfoView{
		Kind: "http", Method: http.MethodPost, Path: "/orders", Endpoint: "https://api.test",
		CorrelationID: "cid-1", Attempt: 1, Meta: map[string]any{"op": "create"},
	}
	if view.Kind != "http" || view.Method != http.MethodPost || view.Path != "/orders" ||
		view.Endpoint != "https://api.test" || view.CorrelationID != "cid-1" || view.Attempt != 1 || view.Meta["op"] != "create" {
		t.Fatalf("unexpected CallInfoView: %+v", view)
	}
}

type badValidator struct{ err error }

func (b badValidator) Validate() error { return b.err }

func TestBridgeHelpers(t *testing.T) {
	if CloneRetryPolicy(nil) != nil {
		t.Fatal("CloneRetryPolicy(nil) != nil")
	}
	clonedWithBudget := CloneRetryPolicy(&RetryPolicy{Budget: &RetryBudgetConfig{Disabled: true}})
	if clonedWithBudget == nil || clonedWithBudget.Budget == nil || !clonedWithBudget.Budget.Disabled {
		t.Fatalf("CloneRetryPolicy budget mismatch: %+v", clonedWithBudget)
	}
	orig := RetryPolicy{
		NoRetries: true, MaxRetries: -1, BaseDelay: -1, MaxDelay: 0, Factor: -1, Jitter: -1,
		MaxRetryAfter: 0, Methods: []string{"post"}, StatusCodes: nil,
	}
	norm := NormalizeRetryPolicy(orig)
	if norm.MaxRetries != 0 || norm.BaseDelay != time.Second || norm.MaxDelay != 30*time.Second ||
		norm.Factor != 2 || norm.Jitter != 0 || norm.MaxRetryAfter != time.Minute ||
		norm.Methods[0] != "POST" || len(norm.StatusCodes) != 4 || norm.Budget == nil {
		t.Fatalf("unexpected NormalizeRetryPolicy: %+v", norm)
	}
	normDef := NormalizeRetryPolicy(RetryPolicy{Jitter: 0})
	if normDef.MaxRetries != 3 || normDef.Jitter != .2 || !EligibleForRetry(normDef, "GET") || EligibleForRetry(normDef, "POST") || EligibleForRetry(norm, "POST") {
		t.Fatalf("unexpected default normalized policy: %+v", normDef)
	}
	res := ApplyMiddlewares("base", []func(string) string{
		func(s string) string { return "outer(" + s + ")" },
		func(s string) string { return "inner(" + s + ")" },
	})
	if res != "outer(inner(base))" {
		t.Fatalf("ApplyMiddlewares = %q", res)
	}
	hdr := http.Header{}
	MergeHeaders(hdr, http.Header{"x-test": {"a", "b"}})
	if got := hdr.Values("X-Test"); len(got) != 2 || got[0] != "a" {
		t.Fatalf("MergeHeaders = %v", hdr)
	}
	if err := ValidateValue((*badValidator)(nil)); err != nil {
		t.Fatal(err)
	}
	if err := ValidateValue(badValidator{}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateValue(badValidator{err: errors.New("boom")}); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("ValidateValue err = %v", err)
	}
	resolved := LogicalBaseURL([]string{"://bad", "https://api.test/v1"}, func(ep, rel string, q url.Values, ws bool) (*url.URL, error) {
		b, err := ParseBaseEndpoint(ep)
		if err != nil {
			return nil, err
		}
		return ResolveRequestURL(b, rel, q)
	}, "/items", nil, false)
	if resolved.String() != "https://api.test/v1/items" {
		t.Fatalf("LogicalBaseURL valid = %s", resolved)
	}
	fallback := LogicalBaseURL([]string{"://bad"}, func(string, string, url.Values, bool) (*url.URL, error) {
		return nil, errors.New("fail")
	}, "/items", nil, false)
	if fallback.String() != "https://defgo.local/items" {
		t.Fatalf("LogicalBaseURL fallback = %s", fallback)
	}
	bPolicy, bBudget := BuildRetryPolicy(RetryPolicy{
		Budget: &RetryBudgetConfig{Disabled: true},
		ShouldRetry: func(RetryDecisionInput) (bool, error) {
			panic("boom")
		},
	}, "test: panic")
	if bBudget == nil {
		t.Fatal("expected non-nil budget")
	}
	if _, err := bPolicy.ShouldRetry(RetryDecisionInput{}); err == nil || !strings.Contains(err.Error(), "test: panic: boom") {
		t.Fatalf("BuildRetryPolicy panic err = %v", err)
	}
	var endCalled, doneCalled bool
	FinishPick(balancer.PickResult{
		End:  func(balancer.DoneInfo) { endCalled = true },
		Done: func(balancer.DoneInfo) { doneCalled = true },
	}, balancer.DoneInfo{Attempted: true})
	if !endCalled || !doneCalled {
		t.Fatal("FinishPick missed callbacks")
	}
	synth := HTTPErrorResponse(http.StatusUnauthorized, http.Header{"X-Err": {"1"}}, []byte("nope"), nil)
	if synth.StatusCode != http.StatusUnauthorized || synth.Header.Get("X-Err") != "1" {
		t.Fatalf("HTTPErrorResponse = %+v", synth)
	}
	_ = synth.Body.Close()
}
