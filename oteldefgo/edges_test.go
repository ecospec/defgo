package oteldefgo

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/defjs/defgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
)

func TestTargetURLFallbacks(t *testing.T) {
	for _, tc := range []struct {
		base, path string
		query      url.Values
		ws         bool
		want       resolvedTarget
	}{
		{"http://user:pass@example.test/base", "/socket", url.Values{"token": {"secret"}}, true, resolvedTarget{"ws://REDACTED:REDACTED@example.test/base/socket?token=REDACTED", "example.test", 80}},
		{"https://user:pass@example.test/base", "/socket", url.Values{"token": {"secret"}}, true, resolvedTarget{"wss://REDACTED:REDACTED@example.test/base/socket?token=REDACTED", "example.test", 443}},
		{"https://example.test/%zz/", "/feed", url.Values{"token": {"secret"}}, false, resolvedTarget{urlFull: "https://example.test/%zz/feed?token=REDACTED"}},
		{"https://example.test/%zz?keep=1", "", url.Values{"token": {"secret"}}, false, resolvedTarget{urlFull: "https://example.test/%zz?keep=1&token=REDACTED"}},
		{"https://example.test/%zz", "", nil, false, resolvedTarget{urlFull: "https://example.test/%zz"}},
	} {
		if got := resolveTargetURL(tc.base, tc.path, tc.query, tc.ws, nil); got != tc.want {
			t.Errorf("%s => %+v; want %+v", tc.base, got, tc.want)
		}
	}
	i := &instrumentation{}
	current := resolvedTarget{"wss://original.test/socket", "original.test", 443}
	for _, tc := range []struct {
		raw, endpoint string
		want          resolvedTarget
	}{
		{"http://redirect.test/socket?token=secret", "", resolvedTarget{"ws://redirect.test/socket?token=REDACTED", "redirect.test", 80}},
		{"https://redirect.test/socket?token=secret", "", resolvedTarget{"wss://redirect.test/socket?token=REDACTED", "redirect.test", 443}},
		{"", "https://fallback.test", resolvedTarget{"wss://fallback.test/socket", "fallback.test", 443}},
		{"", "", current},
	} {
		if got := i.responseTarget(current, tc.raw, tc.endpoint, "/socket", nil, true); got != tc.want {
			t.Errorf("response target = %+v; want %+v", got, tc.want)
		}
	}
}

func TestWSOperationCancellationAndHTTPStatusDiagnostics(t *testing.T) {
	h := setup(t, WithIncludeErrorDiagnostics(true))
	err := interceptor[defgo.OperationInterceptor](t, h)(t.Context(), defgo.OperationInfo{Kind: defgo.OperationWS}, func(context.Context) error { return context.Canceled })
	if err != context.Canceled {
		t.Fatal(err)
	}
	span := h.recorder.Ended()[0]
	if !hasEvent(span, "websocket.aborted") || hasEvent(span, "exception") || span.Status().Code != codes.Unset {
		t.Fatalf("cancellation = %v, %v", span.Events(), span.Status())
	}
	_, err = interceptor[defgo.HTTPInterceptor](t, h)(t.Context(), &defgo.HTTPRequest{Method: "GET", BaseEndpoint: "https://example.test"}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
		return &defgo.HTTPResponse{Status: http.StatusServiceUnavailable}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	span = h.recorder.Ended()[1]
	if span.Status().Code != codes.Error || span.Status().Description != "Service Unavailable" {
		t.Fatal(span.Status())
	}
	requireAttr(t, span.Attributes(), "http.response.status_code", int64(503))
	requireAttr(t, span.Attributes(), "error.type", "503")
}

type inspectingPropagator struct {
	propagation.TraceContext
	t          *testing.T
	queryCalls int
}

func (p *inspectingPropagator) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if _, ok := carrier.(queryCarrier); ok {
		p.queryCalls++
		if carrier.Get("keep") != "original" || carrier.Get("missing") != "" || !slices.Equal(carrier.Keys(), []string{"keep"}) {
			p.t.Errorf("query carrier = %v", carrier)
		}
		carrier.Set("keep", "injected")
		if carrier.Get("keep") != "injected" {
			p.t.Error("query Set did not replace")
		}
	}
	p.TraceContext.Inject(ctx, carrier)
	if carrier.Get("traceparent") == "" || !slices.Contains(carrier.Keys(), "traceparent") && !slices.Contains(carrier.Keys(), "Traceparent") {
		p.t.Error("trace context missing")
	}
}

func TestWSQueryCarrierPropagation(t *testing.T) {
	p := &inspectingPropagator{t: t}
	h := setup(t, WithWSQueryPropagation(true), WithPropagator(p))
	req := &defgo.WSRequest{BaseEndpoint: "https://example.test", Path: "/socket", Query: url.Values{"keep": {"original"}}}
	_, err := interceptor[defgo.WSInterceptor](t, h)(t.Context(), req, func(ctx context.Context, out *defgo.WSRequest) (*defgo.WSConnectionInfo, error) {
		if out.Query.Get("keep") != "injected" {
			t.Fatal(out.Query)
		}
		verifyPropagation(t, ctx, http.Header{"Traceparent": {out.Query.Get("traceparent")}})
		return &defgo.WSConnectionInfo{}, nil
	})
	if err != nil || p.queryCalls != 1 || req.Query.Get("keep") != "original" || req.Query.Get("traceparent") != "" {
		t.Fatalf("err = %v, calls = %d, original = %v", err, p.queryCalls, req.Query)
	}
}
