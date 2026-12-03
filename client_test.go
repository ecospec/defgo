package defgo

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

func TestClientWithIsolation(t *testing.T) {
	rt := RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 204, Header: make(http.Header), Body: http.NoBody}, nil
	})
	mw := Middleware(func(next http.RoundTripper) http.RoundTripper { return next })
	amw := Middleware(func(next http.RoundTripper) http.RoundTripper { return next })
	base := NewClient(
		WithEndpoints("http://one"),
		WithHeaders(http.Header{"X": {"base"}}),
		WithRetry(RetryOptions{}),
		WithTransport(rt),
		WithMiddleware(mw),
		WithAttemptMiddleware(amw),
		WithJSONOptions(jsonv2.RejectUnknownMembers(true)),
		WithMaxResponseBytes(42),
		WithMaxDrainBytes(0),
	)
	derived := base.With(nil, WithEndpoints("http://two", "http://one"), WithHeaders(http.Header{"X": {"derived"}}))
	if base.headers.Get("X") != "base" || len(base.members) != 1 || len(derived.members) != 2 || derived.headers.Get("X") != "derived" {
		t.Fatal("derived configuration mutated parent")
	}
	if !reflect.DeepEqual(base.Endpoints(), []string{"http://one"}) || !reflect.DeepEqual(derived.Endpoints(), []string{"http://one", "http://two"}) {
		t.Fatal("Endpoints mismatch")
	}
	if base.budget != derived.budget || base.balancer != derived.balancer || derived.httpTransport == nil || derived.jsonOpts != base.jsonOpts || derived.maxRespBytes != 42 || derived.maxDrainBytes != 0 {
		t.Fatal("shared configuration was lost")
	}
	if derived.retry == base.retry || derived.retry.Budget == base.retry.Budget || derived.parsedBases["http://one"] == base.parsedBases["http://one"] {
		t.Fatal("mutable configuration aliased")
	}
	derived.members[0].URL = "changed"
	derived.retry.Methods[0] = "CHANGED"
	derived.retry.StatusCodes[0] = 999
	derived.retry.Budget.Disabled = true
	derived.middleware[0], derived.attemptMiddleware[0] = nil, nil
	if base.members[0].URL != "http://one" || base.retry.Methods[0] != "GET" || base.retry.StatusCodes[0] != 429 || base.retry.Budget.Disabled || base.middleware[0] == nil || base.attemptMiddleware[0] == nil {
		t.Fatal("clone aliases slices or retry budget configuration")
	}
	if base.With(WithRetry(RetryOptions{MaxRetries: 1})).budget == base.budget {
		t.Fatal("new retry policy reused old budget")
	}
	bad := base.With(WithEndpoints("bad://endpoint", "bad://endpoint"))
	if bad.parseErr == nil || len(bad.members) != 2 || base.parseErr != nil {
		t.Fatal("endpoint parsing or deduplication")
	}
	fixed := bad.With(func(c *Client) { c.members = []balancer.EndpointMember{{URL: "http://fixed"}} })
	if fixed.parseErr != nil || len(fixed.parsedBases) != 1 {
		t.Fatal("stale parse state", fixed.parseErr)
	}
	for _, c := range []*Client{new(Client).With(WithHeaders(http.Header{"X": {"zero"}})), (*Client)(nil).With()} {
		if c.headers == nil || c.balancer == nil || c.httpTransport == nil || c.budget == nil || c.maxRespBytes != 64<<20 || c.maxDrainBytes != 4096 {
			t.Fatal("missing defaults")
		}
	}
	if (*Client)(nil).Endpoints() != nil || new(Client).Endpoints() != nil {
		t.Fatal("empty client should return nil Endpoints")
	}
	if (*Client)(nil).Transport() != http.DefaultTransport || new(Client).Transport() != http.DefaultTransport {
		t.Fatal("empty client should return http.DefaultTransport")
	}
}

func TestConcurrentClientWithAndDo(t *testing.T) {
	base := NewClient(
		WithEndpoints("http://base"),
		WithHeaders(http.Header{"X": {"base"}}),
		WithRetry(RetryOptions{}),
		WithTransport(RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if x := r.Header.Get("X"); x != "base" && x != "derived" {
				t.Errorf("header = %q", x)
			}
			return &http.Response{StatusCode: 204, Header: make(http.Header), Body: http.NoBody}, nil
		})),
	)
	op := GET[struct{}, struct{}]("/", WithMeta(map[string]any{"name": "concurrent"}))
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 20 {
				derived := base.With(WithEndpoints("http://derived"), WithHeaders(http.Header{"X": {"derived"}}))
				for _, c := range []*Client{base, derived} {
					if _, err := c.Do(t.Context(), op, struct{}{}); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
}

func TestClientRuntimeBridgeAndDefaults(t *testing.T) {
	if wire.ExtractClient(nil) != nil || wire.ExtractClient((*Client)(nil)) != nil || wire.ExtractClient("wrong") != nil {
		t.Fatal("ExtractClient should return nil for nil or non-Client")
	}
	rt := RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 204, Header: make(http.Header), Body: http.NoBody}, nil
	})
	c := NewClient(
		WithEndpointMembers(balancer.EndpointMember{URL: "http://one", Weight: 2}),
		WithTransport(rt),
		WithMiddleware(func(next http.RoundTripper) http.RoundTripper { return next }),
		WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper { return next }),
		WithRetry(RetryOptions{
			MaxRetries: 1,
			Budget:     &RetryBudgetOptions{Disabled: true, PercentCanRetry: .5, MinRetriesPerSecond: 3, TTL: time.Second},
			ShouldRetry: func(rc RetryContext) (bool, error) {
				return rc.Status == 503, nil
			},
		}),
	)
	if c.Transport() == http.DefaultTransport {
		t.Fatal("expected custom Transport")
	}
	cr := wire.ExtractClient(c)
	if cr == nil || cr != c.rt || wire.ExtractClient(c) != cr || len(cr.Endpoints) != 1 || cr.Retry == nil || len(cr.Middleware) != 1 || len(cr.AttemptMiddleware) != 1 {
		t.Fatalf("unexpected cached ClientRuntime: %+v", cr)
	}
	derived := c.With(WithEndpoints("http://two"))
	if dcr := wire.ExtractClient(derived); dcr == nil || dcr == cr || len(dcr.Endpoints) != 2 {
		t.Fatalf("derived ClientRuntime should be isolated and cached: %+v", dcr)
	}
	if cfg := cr.Retry.Budget; cfg == nil || !cfg.Disabled || cfg.PercentCanRetry != .5 || cfg.MinRetriesPerSecond != 3 || cfg.TTL != time.Second || cfg.Now != nil || cr.RetryBudget != c.budget {
		t.Fatalf("unexpected runtime retry budget: %+v", cfg)
	}
	if retry, err := cr.Retry.ShouldRetry(wire.RetryDecisionInput{Status: 503}); err != nil || !retry {
		t.Fatalf("Retry.ShouldRetry = %v, %v", retry, err)
	}

	var zero Client
	if zero.effectiveMaxResponseBytes() != 64<<20 || zero.effectiveMaxDrainBytes() != 4096 || zero.effectiveBalancer() == nil {
		t.Fatal("zero Client effective defaults wrong")
	}
	if zrt := wire.ExtractClient(&zero); zrt == nil || zrt.Retry != nil {
		t.Fatal("zero Client runtime should have nil Retry")
	}
	if u, err := zero.resolveEndpointURL("http://one/api", "/v1", nil, false); err != nil || u.String() != "http://one/api/v1" {
		t.Fatal(u, err)
	}
	if u, err := zero.resolveEndpointURL("http://one/api", "/ws", nil, true); err != nil || u.String() != "ws://one/api/ws" {
		t.Fatal(u, err)
	}
}
