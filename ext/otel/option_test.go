package oteldefgo

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/ws"
	"go.opentelemetry.io/otel/propagation"
)

func TestOptions(t *testing.T) {
	h := setup(t)
	opts := []Option{
		WithTracerProvider(h.tp),
		WithMeterProvider(h.mp),
		WithLoggerProvider(h.lp),
		WithPropagator(propagation.TraceContext{}),
		WithHTTPEnabled(false),
		WithSSEEnabled(false),
	}
	mw := Middleware(opts...)
	attemptMW := AttemptMiddleware(opts...)
	for _, info := range []defgo.CallInfo{{Kind: "http"}, {Kind: "sse"}, {Kind: "unknown"}} {
		req, _ := http.NewRequestWithContext(defgo.WithCallInfo(t.Context(), info), http.MethodGet, "https://example.com", nil)
		rt := mw(attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
		})))
		if _, err := rt.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
	}
	if len(h.recorder.Ended()) != 0 {
		t.Fatal("disabled operations instrumented")
	}

	disabledAll := []Option{WithHTTPEnabled(false), WithSSEEnabled(false), WithWSEnabled(false)}
	cDisabled := defgo.NewClient(WithOpenTelemetry(disabledAll...))
	if cDisabled == nil {
		t.Fatal("expected valid client")
	}
	if got := Middleware(disabledAll...)(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 200}, nil })); got == nil {
		t.Fatal("missing pass-through middleware")
	}
	if got := AttemptMiddleware(disabledAll...)(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 200}, nil })); got == nil {
		t.Fatal("missing pass-through attempt middleware")
	}
	for _, wsOpts := range [][]Option{disabledAll, {WithWSEnabled(false)}} {
		wsCalled := false
		_, _ = WSDialerMiddleware(wsOpts...)(ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
			wsCalled = true
			return ws.DialResponse{}, nil
		})).Dial(t.Context(), "ws://example.com", ws.DialOptions{})
		if !wsCalled {
			t.Fatal("disabled WSDialerMiddleware skipped inner dialer")
		}
	}

	// Default WithOpenTelemetry with nil Option & nil Propagator, plus fallback global providers and nil-logger failure.
	if defgo.NewClient(WithOpenTelemetry()) == nil {
		t.Fatal("expected valid client")
	}
	cDefault := defgo.NewClient(defgo.WithEndpoints("https://example.test"), WithOpenTelemetry(nil, WithPropagator(nil), WithTracerProvider(h.tp), WithMeterProvider(h.mp)), defgo.WithTransport(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 500, Body: http.NoBody}, nil
	})))
	_, _ = defgo.GET[struct{}, struct{}]("/").Do(t.Context(), cDefault, struct{}{})

	// The supplied logger provider receives the WS failure log.
	wsReq, _ := http.NewRequestWithContext(defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "ws"}), http.MethodGet, "https://example.com/ws", nil)
	if _, err := mw(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("failure") })).RoundTrip(wsReq); err == nil {
		t.Fatal("error missing")
	}
	logs := h.logs.snapshot()
	if len(logs) != 1 || logs[0].InstrumentationScope().Name != instrumentationName {
		t.Errorf("expected one failure log with scope %q, got %+v", instrumentationName, logs)
	}
}
