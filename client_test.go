package defgo

import (
	"context"
	jsonv2 "encoding/json/v2"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/defjs/defgo/balancer"
)

func TestClientWithIsolation(t *testing.T) {
	rt := RoundTripperFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 204}, nil })
	op := OperationInterceptor(func(ctx context.Context, _ OperationInfo, next func(context.Context) error) error { return next(ctx) })
	httpHook := HTTPInterceptor(func(ctx context.Context, r *HTTPRequest, next HTTPNext) (*HTTPResponse, error) { return next(ctx, r) })
	sseHook := SSEInterceptor(func(context.Context, *SSERequest, SSENext) (*SSEOpenInfo, error) { return nil, nil })
	wsHook := WSInterceptor(func(context.Context, *WSRequest, WSNext) (*WSConnectionInfo, error) { return nil, nil })
	base := NewClient(WithEndpoint("http://one"), WithHeaders(http.Header{"X": {"base"}}), WithRetry(RetryOptions{}), WithTransport(rt), WithAdapter("base"), WithInterceptors(op, httpHook, sseHook, wsHook), WithJSONOptions(jsonv2.RejectUnknownMembers(true)), WithMaxResponseBytes(42), WithMaxDrainBytes(0))
	derived := base.With(nil, WithEndpoint("http://two", "http://one"), WithHeaders(http.Header{"X": {"derived"}}), WithAdapter("derived"))
	if base.headers.Get("X") != "base" || len(base.members) != 1 || len(derived.members) != 2 || derived.headers.Get("X") != "derived" {
		t.Fatal("derived configuration mutated parent")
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
	derived.operationInterceptors[0], derived.httpInterceptors[0], derived.sseInterceptors[0], derived.wsInterceptors[0] = nil, nil, nil, nil
	if base.members[0].URL != "http://one" || base.retry.Methods[0] != "GET" || base.retry.StatusCodes[0] != 429 || base.retry.Budget.Disabled || base.operationInterceptors[0] == nil || base.httpInterceptors[0] == nil || base.sseInterceptors[0] == nil || base.wsInterceptors[0] == nil {
		t.Fatal("clone aliases slices or retry budget configuration")
	}
	if got, ok := AdapterOf[string](base); !ok || got != "base" {
		t.Fatal(got, ok)
	}
	if got, ok := AdapterOf[string](derived); !ok || got != "derived" {
		t.Fatal(got, ok)
	}
	if base.With(WithRetry(RetryOptions{MaxRetries: 1})).budget == base.budget {
		t.Fatal("new retry policy reused old budget")
	}
	bad := base.With(WithEndpoint("bad://endpoint", "bad://endpoint"))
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
}

func TestAdapters(t *testing.T) {
	for _, c := range []*Client{nil, new(Client), NewClient(WithAdapter[any](nil))} {
		if v, ok := AdapterOf[string](c); ok || v != "" {
			t.Fatal(v, ok)
		}
	}
	var nilTransport *http.Transport
	c := NewClient(WithAdapter[http.RoundTripper](nilTransport), WithAdapter("string"), WithAdapter[any]("interface"), WithAdapter([]int{1, 2}))
	if v, ok := AdapterOf[http.RoundTripper](c); !ok || v != nilTransport {
		t.Fatal(v, ok)
	}
	if v, ok := AdapterOf[any](c); !ok || v != "interface" {
		t.Fatal(v, ok)
	}
	if v, ok := AdapterOf[[]int](c); !ok || !slices.Equal(v, []int{1, 2}) {
		t.Fatal(v, ok)
	}
	c.adapters[reflect.TypeFor[int]()] = "wrong type"
	if v, ok := AdapterOf[int](c); ok || v != 0 {
		t.Fatal(v, ok)
	}
}

func TestConcurrentClientWithAndDo(t *testing.T) {
	base := NewClient(WithEndpoint("http://base"), WithHeaders(http.Header{"X": {"base"}}), WithAdapter("base"), WithRetry(RetryOptions{}), WithTransportFunc(func(r *http.Request) (*http.Response, error) {
		if x := r.Header.Get("X"); x != "base" && x != "derived" {
			t.Errorf("header = %q", x)
		}
		return &http.Response{StatusCode: 204}, nil
	}))
	op := GET0[NoBody, NoBody]("concurrent", QuerySpec0[NoBody, NoBody]{Path: "/"})
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 20 {
				derived := base.With(WithEndpoint("http://derived"), WithHeaders(http.Header{"X": {"derived"}}), WithAdapter("derived"))
				for _, c := range []*Client{base, derived} {
					if _, err := c.Do0(t.Context(), op); err != nil {
						t.Error(err)
					}
				}
				if v, ok := AdapterOf[string](base); !ok || v != "base" {
					t.Errorf("base adapter = %q, %v", v, ok)
				}
			}
		})
	}
	wg.Wait()
}
