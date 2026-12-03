package oteldefgo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/sse"
	"github.com/ecospec/defgo/ws"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type failingMeterProvider struct{ metric.MeterProvider }

func (failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{}
}

// A failing custom meter must not turn telemetry setup into an application panic.
type failingMeter struct{ metric.Meter }

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("histogram unavailable")
}

func (failingMeter) Int64UpDownCounter(string, ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	return nil, errors.New("counter unavailable")
}

func TestMeterFailureFallback(t *testing.T) {
	h := setup(t, WithMeterProvider(failingMeterProvider{}))
	req, _ := http.NewRequestWithContext(t.Context(), "CUSTOM", "https://example.com", nil)
	_, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200}, nil
	})).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	span := h.recorder.Ended()[0]
	if span.Name() != "HTTP" {
		t.Errorf("span name = %q", span.Name())
	}
	requireAttr(t, span.Attributes(), "http.request.method", "_OTHER")
	requireAttr(t, span.Attributes(), "http.request.method_original", "CUSTOM")
}

func TestRecordDurationAndTargetAttributes(t *testing.T) {
	h := setup(t)
	target := resolvedTarget{
		urlFull:       "https://example.test/api?token=REDACTED",
		serverAddress: "example.test",
		serverPort:    443,
	}
	wantServer := []attribute.KeyValue{
		attribute.String("server.address", "example.test"),
		attribute.Int("server.port", 443),
	}
	if got := target.serverAttributes(); !reflect.DeepEqual(got, wantServer) {
		t.Fatalf("serverAttributes = %#v; want %#v", got, wantServer)
	}
	wantAll := append(wantServer, attribute.String("url.full", "https://example.test/api?token=REDACTED"))
	if got := target.attributes(); !reflect.DeepEqual(got, wantAll) {
		t.Fatalf("attributes = %#v; want %#v", got, wantAll)
	}

	m := newMetrics(h.mp.Meter("test"))
	opAttr := []attribute.KeyValue{attribute.String("defgo.operation.name", "GET /items")}
	recordDuration(t.Context(), m.operation, time.Now(), opAttr, "")
	recordDuration(t.Context(), m.operation, time.Now(), opAttr, "timeout")
	points := h.histogram(t, "defgo.client.operation.duration")
	if len(points) != 2 {
		t.Fatalf("points = %d; want 2", len(points))
	}
	var seenOK, seenErr bool
	for _, p := range points {
		if p.Count != 1 {
			t.Errorf("count = %d; want 1", p.Count)
		}
		attrs := p.Attributes.ToSlice()
		requireAttr(t, attrs, "defgo.operation.name", "GET /items")
		if errType := attr(attrs, "error.type").AsInterface(); errType == nil {
			seenOK = true
		} else if errType == "timeout" {
			seenErr = true
		} else {
			t.Errorf("unexpected error.type = %#v", errType)
		}
	}
	if !seenOK || !seenErr {
		t.Errorf("seenOK=%v seenErr=%v", seenOK, seenErr)
	}
}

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

func TestRedactURL(t *testing.T) {
	keys := []string{"token", "access_token", "refresh_token", "id_token", "auth_token", "bearer", "jwt", "key", "api_key", "apikey", "api-key", "access_key", "secret_key", "private_key", "secret", "client_secret", "app_secret", "password", "passwd", "pwd", "pass", "auth", "authorization", "sig", "signature", "AWSAccessKeyId", "X-Amz-Signature", "X-Amz-Credential", "X-Amz-Security-Token", "X-Goog-Signature", "X-Goog-Credential", "%73ig", "custom_TOKEN", "custom-token", "custom_secret", "custom-secret", "custom_key", "custom-key", "custom_sig", "custom-sig", "custom_signature", "custom-signature", "private"}
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			raw := "https://user:password@example.com/api?page=2&" + key + "=secret-value&safe=one%20two&" + key + "=another"
			want := "https://REDACTED:REDACTED@example.com/api?page=2&" + key + "=REDACTED&safe=one%20two&" + key + "=REDACTED"
			if got := redactURL(raw, "PRIVATE"); got != want {
				t.Fatalf("got %s want %s", got, want)
			}
		})
	}
	for _, tc := range []struct{ raw, want string }{
		{"https://user@example.com/?token=secret", "https://REDACTED:REDACTED@example.com/?token=REDACTED"},
		{"https://user:password@example.com/%zz?%73ig=secret&page=2", "https://REDACTED:REDACTED@example.com/%zz?%73ig=REDACTED&page=2"},
		{"//user:password@example.com/%zz?token=secret#fragment", "//REDACTED:REDACTED@example.com/%zz?token=REDACTED#fragment"},
		{"https://u:p@example.com:bad/x?token=secret;key=secret&&page=2&", "https://REDACTED:REDACTED@example.com:bad/x?token=REDACTED;key=REDACTED&&page=2&"},
		{"/path?token&safe&%zz=value", "/path?token=REDACTED&safe&%zz=value"},
		{"https://example.com/path?empty=&safe=1", "https://example.com/path?empty=&safe=1"},
		{"https://example.com/v1/orders/42", "https://example.com/v1/orders/42"},
		{"https://example.com/@alice/profile", "https://example.com/@alice/profile"},
		{"mailto:user@example.com?token=secret", "mailto:user@example.com?token=REDACTED"},
		{"https://example.com/search?page_size=10&sort-by=asc", "https://example.com/search?page_size=10&sort-by=asc"},
		{"https://user@example.com/", "https://REDACTED:REDACTED@example.com/"},
	} {
		if got := redactURL(tc.raw); got != tc.want {
			t.Errorf("%s => %s, want %s", tc.raw, got, tc.want)
		}
	}
}

func TestURLResolutionAndLiveRedaction(t *testing.T) {
	h := setup(t, WithSensitiveQueryKeys("session"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "private-token" || r.URL.Query().Get("session") != "private-session" {
			t.Error("redaction modified wire query")
		}
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(server.Close)
	client := defgo.NewClient(defgo.WithEndpoints(server.URL), defgo.WithTransport(testTransport(t)), h.clientOpt)
	type queryInput struct {
		Token   string `query:"token"`
		Session string `query:"session"`
		Page    string `query:"page"`
	}
	request := defgo.GET[queryInput, string]("/", defgo.WithMeta(map[string]any{"name": "private"}))
	if _, err := request.Do(t.Context(), client, queryInput{Token: "private-token", Session: "private-session", Page: "2"}); err != nil {
		t.Fatal(err)
	}
	requireAttr(t, h.recorder.Ended()[0].Attributes(), "url.full", server.URL+"/?page=2&session=REDACTED&token=REDACTED")

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://user:password@example.com/orders?page=2&token=secret", nil)
	_, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("private endpoint")
	})).RoundTrip(req)
	if err == nil {
		t.Fatal("expected error")
	}
	spans := h.recorder.Ended()
	assertTarget(t, spans[len(spans)-1], "https://REDACTED:REDACTED@example.com/orders?page=2&token=REDACTED")
}

func TestTargetURLFallbacks(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want resolvedTarget
	}{
		{"http://user:pass@example.test/base/socket?token=secret", resolvedTarget{"http://REDACTED:REDACTED@example.test/base/socket?token=REDACTED", "example.test", 80}},
		{"wss://user:pass@example.test/base/socket?token=secret", resolvedTarget{"wss://REDACTED:REDACTED@example.test/base/socket?token=REDACTED", "example.test", 443}},
		{"https://example.test/%zz/feed?token=secret", resolvedTarget{urlFull: "https://example.test/%zz/feed?token=REDACTED"}},
	} {
		if got := targetFromURLString(tc.raw, nil); got != tc.want {
			t.Errorf("%s => %+v; want %+v", tc.raw, got, tc.want)
		}
	}
	if got := targetFromURL(nil, nil); got != (resolvedTarget{}) {
		t.Errorf("nil target = %+v", got)
	}
	i := &instrumentation{}
	current := resolvedTarget{"wss://original.test/socket", "original.test", 443}
	u1, _ := url.Parse("http://redirect.test/socket?token=secret")
	u2, _ := url.Parse("https://redirect.test/socket?token=secret")
	for _, tc := range []struct {
		respURL *url.URL
		want    resolvedTarget
	}{
		{u1, resolvedTarget{"ws://redirect.test/socket?token=REDACTED", "redirect.test", 80}},
		{u2, resolvedTarget{"wss://redirect.test/socket?token=REDACTED", "redirect.test", 443}},
		{nil, current},
	} {
		if got := i.responseTarget(current, tc.respURL, true); got != tc.want {
			t.Errorf("response target = %+v; want %+v", got, tc.want)
		}
	}
}

type logRecorder struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (r *logRecorder) Export(_ context.Context, records []sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, record := range records {
		r.records = append(r.records, record.Clone())
	}
	return nil
}
func (*logRecorder) Shutdown(context.Context) error   { return nil }
func (*logRecorder) ForceFlush(context.Context) error { return nil }
func (r *logRecorder) snapshot() []sdklog.Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.records)
}

type telemetry struct {
	recorder  *tracetest.SpanRecorder
	reader    *sdkmetric.ManualReader
	tp        *sdktrace.TracerProvider
	mp        *sdkmetric.MeterProvider
	lp        *sdklog.LoggerProvider
	logs      *logRecorder
	clientOpt defgo.ClientOption
	mw        defgo.Middleware
	attemptMW defgo.Middleware
	wsMW      ws.DialerMiddleware
}

func setup(t *testing.T, opts ...Option) *telemetry {
	t.Helper()
	t.Cleanup(func() { defgotest.AssertNoGoroutineLeaks(t) })
	h := &telemetry{recorder: tracetest.NewSpanRecorder(), reader: sdkmetric.NewManualReader(), logs: &logRecorder{}}
	h.tp = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(h.recorder))
	h.mp = sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader))
	h.lp = sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(h.logs)))
	all := append([]Option{WithTracerProvider(h.tp), WithMeterProvider(h.mp), WithLoggerProvider(h.lp)}, opts...)
	h.clientOpt = WithOpenTelemetry(all...)
	h.mw = Middleware(all...)
	h.attemptMW = AttemptMiddleware(all...)
	h.wsMW = WSDialerMiddleware(all...)
	t.Cleanup(func() {
		for _, shutdown := range []func(context.Context) error{h.tp.Shutdown, h.mp.Shutdown, h.lp.Shutdown} {
			if err := shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
	return h
}

func attr(attrs []attribute.KeyValue, key string) attribute.Value {
	for _, kv := range attrs {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	return attribute.Value{}
}

func requireAttr(t *testing.T, attrs []attribute.KeyValue, key string, want any) {
	t.Helper()
	if got := attr(attrs, key).AsInterface(); !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v; want %#v", key, got, want)
	}
}

func hasEvent(s sdktrace.ReadOnlySpan, name string) bool {
	for _, event := range s.Events() {
		if event.Name == name {
			return true
		}
	}
	return false
}

func (h *telemetry) metric(t *testing.T, name string) metricdata.Metrics {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := h.reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == name {
				return m
			}
		}
	}
	t.Fatalf("metric %q missing", name)
	return metricdata.Metrics{}
}

func (h *telemetry) histogram(t *testing.T, name string) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	m := h.metric(t, name)
	if m.Unit != "s" {
		t.Errorf("unit = %q", m.Unit)
	}
	data, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("wrong metric type %T", m.Data)
	}
	for _, p := range data.DataPoints {
		if !slices.Equal(p.Bounds, durationBuckets) {
			t.Errorf("bounds: %v", p.Bounds)
		}
	}
	return data.DataPoints
}

func assertTarget(t *testing.T, span sdktrace.ReadOnlySpan, raw string) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	target := targetFromURL(u, nil)
	requireAttr(t, span.Attributes(), "url.full", target.urlFull)
	requireAttr(t, span.Attributes(), "server.address", target.serverAddress)
	requireAttr(t, span.Attributes(), "server.port", int64(target.serverPort))
}

func testTransport(t *testing.T) *http.Transport {
	t.Helper()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

func verifyPropagation(t *testing.T, ctx context.Context, headers http.Header) {
	t.Helper()
	got := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(headers)))
	want := trace.SpanContextFromContext(ctx)
	if !got.IsValid() || got.TraceID() != want.TraceID() || got.SpanID() != want.SpanID() {
		t.Errorf("propagation got %v want %v", got, want)
	}
}

func TestHTTPRetryFailoverDualLayer(t *testing.T) {
	h := setup(t, WithInstrumentationVersion("m2b"))
	incoming := make(chan http.Header, 2)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { incoming <- r.Header.Clone(); w.WriteHeader(503) }))
	t.Cleanup(first.Close)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		incoming <- r.Header.Clone()
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(second.Close)
	client := defgo.NewClient(
		defgo.WithEndpoints(first.URL, second.URL),
		defgo.WithTransport(testTransport(t)),
		defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
		h.clientOpt,
	)
	type orderInput struct {
		ID int `path:"id"`
	}
	request := defgo.GET[orderInput, string]("/orders/:id",
		defgo.WithMeta(map[string]any{"operationId": "getOrder"}),
		defgo.WithMeta(map[string]any{"team": "orders", "enabled": true, "count": 7, "nil": nil, "tags": []string{"a", "b"}}),
	)
	member, _ := baggage.NewMember("test", "value")
	bag, _ := baggage.New(member)
	out, err := request.Do(baggage.ContextWithBaggage(t.Context(), bag), client, orderInput{ID: 42})
	if err != nil || out != "ok" {
		t.Fatalf("result %q, %v", out, err)
	}
	spans := h.recorder.Ended()
	if len(spans) != 3 {
		t.Fatalf("spans = %d", len(spans))
	}
	op := spans[2]
	if op.Name() != "getOrder" || op.SpanKind() != trace.SpanKindInternal || op.Status().Code != codes.Unset {
		t.Fatalf("operation: %s %v %v", op.Name(), op.SpanKind(), op.Status())
	}
	requireAttr(t, op.Attributes(), "defgo.operation.id", "getOrder")
	requireAttr(t, op.Attributes(), "defgo.meta.team", "orders")
	requireAttr(t, op.Attributes(), "defgo.meta.count", int64(7))
	requireAttr(t, op.Attributes(), "defgo.meta.enabled", true)
	requireAttr(t, op.Attributes(), "defgo.meta.tags", []string{"a", "b"})
	requireAttr(t, op.Attributes(), "defgo.meta.nil", nil)
	if attr(op.Attributes(), "defgo.correlation_id").AsString() == "" {
		t.Error("missing correlation")
	}
	for j, span := range spans[:2] {
		if span.Name() != "GET" || span.SpanKind() != trace.SpanKindClient || span.Parent().SpanID() != op.SpanContext().SpanID() || span.SpanContext().TraceID() != op.SpanContext().TraceID() {
			t.Error("invalid child hierarchy")
		}
		if span.InstrumentationScope().Version != "m2b" {
			t.Error("missing version")
		}
		endpoint := []string{first.URL, second.URL}[j]
		assertTarget(t, span, endpoint+"/orders/42")
		requireAttr(t, span.Attributes(), "defgo.attempt", int64(j+1))
		headers := <-incoming
		verifyPropagation(t, trace.ContextWithSpanContext(t.Context(), span.SpanContext()), headers)
		if headers.Get("Baggage") != "test=value" {
			t.Errorf("baggage = %q", headers.Get("Baggage"))
		}
	}
	requireAttr(t, spans[0].Attributes(), "error.type", "503")
	if spans[0].Status().Code != codes.Error || spans[1].Status().Code != codes.Unset {
		t.Error("wrong attempt statuses")
	}
	requireAttr(t, spans[1].Attributes(), "error.type", nil)
	points := h.histogram(t, "defgo.client.operation.duration")
	if len(points) != 1 || points[0].Count != 1 {
		t.Fatalf("operation metric: %v", points)
	}
	requireAttr(t, points[0].Attributes.ToSlice(), "error.type", nil)
	requireAttr(t, points[0].Attributes.ToSlice(), "defgo.operation.name", "getOrder")
	points = h.histogram(t, "http.client.request.duration")
	if len(points) != 2 {
		t.Fatalf("HTTP metrics: %v", points)
	}
	for _, p := range points {
		status, _ := p.Attributes.Value("http.response.status_code")
		if status.AsInt64() == 503 {
			requireAttr(t, p.Attributes.ToSlice(), "error.type", "503")
		} else {
			requireAttr(t, p.Attributes.ToSlice(), "error.type", nil)
		}
		requireAttr(t, p.Attributes.ToSlice(), "http.request.method", "GET")
	}
	if len(h.logs.snapshot()) != 0 {
		t.Error("successful operation logged error")
	}
}

func TestOperationFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wantType string
	}{
		{"http-404", "404"},
		{"body-too-large", "body_too_large"},
		{"invalid-media", "invalid_media_type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setup(t)
			var err error
			switch tc.name {
			case "http-404":
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(404)
					_, _ = io.WriteString(w, `{}`)
				}))
				t.Cleanup(server.Close)
				client := defgo.NewClient(defgo.WithEndpoints(server.URL), defgo.WithTransport(testTransport(t)), h.clientOpt)
				_, err = defgo.GET[struct{}, string]("/missing", defgo.WithMeta(map[string]any{"name": "missing"})).Do(t.Context(), client, struct{}{})
				httpErr, ok := errors.AsType[*defgo.HTTPError](err)
				if !ok || httpErr.StatusCode != 404 {
					t.Fatalf("expected 404 HTTPError, got %v", err)
				}
			case "body-too-large":
				client := defgo.NewClient(
					defgo.WithEndpoints("https://example.test"),
					defgo.WithTransport(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
						return nil, defgo.ErrBodyTooLarge
					})),
					defgo.WithRetry(defgo.RetryOptions{NoRetries: true}),
					h.clientOpt,
				)
				_, err = defgo.GET[struct{}, string]("/big", defgo.WithMeta(map[string]any{"name": "big"})).Do(t.Context(), client, struct{}{})
			case "invalid-media":
				client := defgo.NewClient(
					defgo.WithEndpoints("https://example.test"),
					defgo.WithTransport(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
						return nil, defgo.ErrInvalidMediaType
					})),
					defgo.WithRetry(defgo.RetryOptions{NoRetries: true}),
					h.clientOpt,
				)
				_, err = defgo.GET[struct{}, string]("/media", defgo.WithMeta(map[string]any{"name": "media"})).Do(t.Context(), client, struct{}{})
			}
			spans := h.recorder.Ended()
			op := spans[len(spans)-1]
			requireAttr(t, op.Attributes(), "error.type", tc.wantType)
			if op.Status().Code != codes.Error || op.Status().Description != "" {
				t.Errorf("status = %v", op.Status())
			}
			points := h.histogram(t, "defgo.client.operation.duration")
			requireAttr(t, points[0].Attributes.ToSlice(), "error.type", tc.wantType)
			logs := h.logs.snapshot()
			if len(logs) != 1 || logs[0].Severity() != otellog.SeverityWarn || logs[0].EventName() != "defgo.client.operation.exception" {
				t.Fatalf("logs = %v", logs)
			}
			if logs[0].SpanID() != op.SpanContext().SpanID() {
				t.Error("log correlation missing")
			}
		})
	}
}

func TestErrorDiagnosticsAndLogs(t *testing.T) {
	for _, diagnostics := range []bool{false, true} {
		t.Run(fmt.Sprint(diagnostics), func(t *testing.T) {
			h := setup(t, WithIncludeErrorDiagnostics(diagnostics))
			cause := fmt.Errorf("private-password: %w", errors.New("private-token"))
			req, _ := http.NewRequestWithContext(defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "http", Method: "GET", Meta: map[string]any{"service": "billing"}}), "GET", "https://example.com", nil)
			_, err := h.mw(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, cause })).RoundTrip(r)
			})).RoundTrip(req)
			if err != cause {
				t.Fatal("error changed")
			}
			for _, span := range h.recorder.Ended() {
				if span.Status().Code != codes.Error {
					t.Error("missing error status")
				}
				if diagnostics != strings.Contains(span.Status().Description, "private-password") {
					t.Errorf("description = %q", span.Status().Description)
				}
				for _, event := range span.Events() {
					if event.Name != "exception" {
						continue
					}
					requireAttr(t, event.Attributes, "exception.type", "*fmt.wrapError")
					if diagnostics {
						if !strings.Contains(attr(event.Attributes, "exception.message").AsString(), "private-token") || attr(event.Attributes, "exception.stacktrace").AsString() == "" {
							t.Error("diagnostics omitted")
						}
					} else if attr(event.Attributes, "exception.message").AsString() != "" || attr(event.Attributes, "exception.stacktrace").AsString() != "" {
						t.Error("PII leaked into disabled diagnostics")
					}
				}
			}
			logs := h.logs.snapshot()
			if len(logs) != 1 {
				t.Fatalf("logs = %d", len(logs))
			}
		})
	}
}

func TestCancellationAndAttemptTimeout(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprint(timeout), func(t *testing.T) {
			h := setup(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-r.Context().Done() }))
			t.Cleanup(server.Close)
			retry := defgo.RetryOptions{NoRetries: true}
			if timeout {
				retry.AttemptTimeout = 250 * time.Millisecond
			}
			client := defgo.NewClient(defgo.WithEndpoints(server.URL), defgo.WithTransport(testTransport(t)), defgo.WithRetry(retry), h.clientOpt)
			result := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() {
				_, err := defgo.GET[struct{}, string]("/wait", defgo.WithMeta(map[string]any{"name": "wait"})).Do(ctx, client, struct{}{})
				result <- err
			})
			select {
			case <-entered:
			case err := <-result:
				wg.Wait()
				t.Fatalf("request exited before reaching the server: %v", err)
			}
			if !timeout {
				cancel()
			}
			wg.Wait()
			err := <-result
			if timeout && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected deadline exceeded, got %v", err)
			}
			if !timeout && !errors.Is(err, context.Canceled) {
				t.Fatalf("expected canceled, got %v", err)
			}
			spans := h.recorder.Ended()
			if len(spans) != 2 {
				t.Fatalf("spans = %d", len(spans))
			}
			for _, span := range spans {
				if timeout {
					if span.Status().Code != codes.Error {
						t.Error("timeout not an error")
					}
					requireAttr(t, span.Attributes(), "error.type", "timeout")
				} else {
					if span.Status().Code != codes.Unset || !hasEvent(span, "http.aborted") || hasEvent(span, "exception") {
						t.Errorf("cancellation = %v events %v", span.Status(), span.Events())
					}
					requireAttr(t, span.Attributes(), "error.type", nil)
				}
			}
			for _, name := range []string{"http.client.request.duration", "defgo.client.operation.duration"} {
				points := h.histogram(t, name)
				for _, p := range points {
					if timeout {
						requireAttr(t, p.Attributes.ToSlice(), "error.type", "timeout")
					} else {
						requireAttr(t, p.Attributes.ToSlice(), "error.type", nil)
					}
				}
			}
			logs := h.logs.snapshot()
			if (!timeout && len(logs) != 0) || (timeout && len(logs) != 1) {
				t.Errorf("logs = %d", len(logs))
			}
		})
	}
}

func TestSSEReconnectFailover(t *testing.T) {
	h := setup(t)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	t.Cleanup(first.Close)
	var connects atomic.Int64
	headers := make(chan http.Header, 2)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := connects.Add(1)
		headers <- r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		if n == 1 {
			_, _ = io.WriteString(w, "id: 42\ndata: hello\n\n")
			return
		}
		_, _ = io.WriteString(w, "id: 43\ndata: next\n\n")
	}))
	t.Cleanup(second.Close)

	baseRT := testTransport(t)
	inner := h.attemptMW(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		verifyPropagation(t, r.Context(), r.Header)
		return baseRT.RoundTrip(r)
	}))
	outer := h.mw(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		for j, endpoint := range []string{first.URL, second.URL, second.URL} {
			info, _ := defgo.CallInfoFromContext(r.Context())
			info.Attempt = j + 1
			info.CorrelationID = "corr"
			info.Meta = map[string]any{"topic": "orders"}
			ctx := defgo.WithCallInfo(r.Context(), info)
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/events", nil)
			if j == 2 {
				req.Header.Set("Last-Event-ID", "42")
			}
			resp, err := inner.RoundTrip(req)
			if err != nil {
				return nil, err
			}
			if j == 0 {
				if resp.StatusCode != 503 {
					t.Error("missing 503")
				}
				_ = resp.Body.Close()
				continue
			}
			active := h.metric(t, "defgo.client.sse.active_streams").Data.(metricdata.Sum[int64])
			if len(active.DataPoints) != 1 || active.DataPoints[0].Value != 1 {
				t.Fatalf("active = %+v", active)
			}
			if j == 1 {
				if _, err := io.Copy(io.Discard, resp.Body); err != nil {
					return nil, err
				}
			}
			if err := resp.Body.Close(); err != nil {
				return nil, err
			}
			if err := resp.Body.Close(); err != nil {
				return nil, err
			}
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}))
	logReq, _ := http.NewRequestWithContext(defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "sse", Method: http.MethodGet, Path: "/events", Meta: map[string]any{"name": "events"}}), http.MethodGet, first.URL+"/events", nil)
	if _, err := outer.RoundTrip(logReq); err != nil {
		t.Fatal(err)
	}
	if connects.Load() != 2 {
		t.Fatal("missing reconnect")
	}
	if (<-headers).Get("Last-Event-ID") != "" || (<-headers).Get("Last-Event-ID") != "42" {
		t.Error("Last-Event-ID not preserved")
	}
	spans := h.recorder.Ended()
	if len(spans) != 4 {
		t.Fatalf("spans = %d", len(spans))
	}
	op := spans[3]
	if op.Name() != "events" {
		t.Errorf("name = %s", op.Name())
	}
	requireAttr(t, op.Attributes(), "defgo.operation.id", "events")
	for j, span := range spans[:3] {
		if span.Parent().SpanID() != op.SpanContext().SpanID() || span.SpanContext().TraceID() != op.SpanContext().TraceID() {
			t.Error("SSE parent mismatch")
		}
		endpoint := second.URL
		if j == 0 {
			endpoint = first.URL
		}
		assertTarget(t, span, endpoint+"/events")
		requireAttr(t, span.Attributes(), "http.request.method", "GET")
		requireAttr(t, span.Attributes(), "defgo.attempt", int64(j+1))
		requireAttr(t, span.Attributes(), "defgo.meta.topic", "orders")
		requireAttr(t, span.Attributes(), "defgo.correlation_id", "corr")
		if j == 0 {
			requireAttr(t, span.Attributes(), "error.type", "503")
			if span.Status().Code != codes.Error {
				t.Error("missing status error")
			}
		} else if !hasEvent(span, "sse.connected") || !hasEvent(span, "sse.closed") {
			t.Errorf("events = %v", span.Events())
		}
	}
	requireAttr(t, spans[2].Attributes(), "defgo.sse.last_event_id", "42")
	active := h.metric(t, "defgo.client.sse.active_streams")
	if active.Unit != "{stream}" {
		t.Error("active unit")
	}
	for _, point := range active.Data.(metricdata.Sum[int64]).DataPoints {
		if point.Value != 0 {
			t.Errorf("active = %d", point.Value)
		}
	}
	points := h.histogram(t, "defgo.client.sse.connection.duration")
	if len(points) != 1 || points[0].Count != 2 {
		t.Errorf("connection durations = %+v", points)
	}
	points = h.histogram(t, "defgo.client.sse.connect.duration")
	var count uint64
	for _, point := range points {
		count += point.Count
	}
	if count != 3 {
		t.Errorf("connect count = %d", count)
	}

	// End-to-end sse.GET through WithOpenTelemetry.
	cSSE := defgo.NewClient(defgo.WithEndpoints(second.URL), defgo.WithTransport(testTransport(t)), h.clientOpt)
	mux := sse.NewEventMux[string]().OnText("message", func(s string) string { return s })
	stream, err := sse.GET[struct{}, string]("/events", sse.WithMeta(map[string]any{"name": "live"}), sse.WithEvents(mux)).Open(t.Context(), cSSE, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range stream.Events() {
		if e != nil {
			t.Fatal(e)
		}
	}
}

type errorBody struct {
	err      error
	closeErr error
	closes   atomic.Int64
}

func (b *errorBody) Read([]byte) (int, error) { return 0, b.err }
func (b *errorBody) Close() error             { b.closes.Add(1); return b.closeErr }

func TestSSEBodyTermination(t *testing.T) {
	for _, scenario := range []string{"eof", "error", "abort", "close", "close-error", "nil-body", "nil-info", "handshake-error", "handshake-abort", "timeout"} {
		t.Run(scenario, func(t *testing.T) {
			h := setup(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx = defgo.WithCallInfo(ctx, defgo.CallInfo{Kind: "sse", Path: "/events"})
			body := &errorBody{err: io.EOF}
			if scenario == "error" {
				body.err = errors.New("private stream failure")
			}
			if scenario == "close-error" {
				body.closeErr = errors.New("private close failure")
			}
			if scenario == "abort" {
				body.err = context.Canceled
			}
			req, _ := http.NewRequestWithContext(ctx, "", "https://example.com/events", nil)
			resp, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				switch scenario {
				case "nil-info":
					return nil, nil
				case "nil-body":
					return &http.Response{StatusCode: 200}, nil
				case "handshake-error":
					return nil, errors.New("private handshake failure")
				case "handshake-abort":
					return nil, context.Canceled
				case "timeout":
					return nil, context.DeadlineExceeded
				}
				return &http.Response{StatusCode: 200, Body: body}, nil
			})).RoundTrip(req)
			if resp != nil && resp.Body != nil {
				if scenario == "abort" {
					cancel()
				}
				if scenario != "close" && scenario != "close-error" {
					_, _ = resp.Body.Read(make([]byte, 1))
				}
				var wg sync.WaitGroup
				for range 16 {
					wg.Go(func() { _ = resp.Body.Close() })
				}
				wg.Wait()
				if body.closes.Load() != 1 {
					t.Errorf("body closed %d times", body.closes.Load())
				}
				active := h.metric(t, "defgo.client.sse.active_streams").Data.(metricdata.Sum[int64])
				for _, p := range active.DataPoints {
					if p.Value != 0 {
						t.Error("active count leaked")
					}
				}
				points := h.histogram(t, "defgo.client.sse.connection.duration")
				if len(points) != 1 || points[0].Count != 1 {
					t.Errorf("end recorded twice: %+v", points)
				}
			}
			spans := h.recorder.Ended()
			if len(spans) != 1 {
				t.Fatalf("spans = %d, err = %v", len(spans), err)
			}
			s := spans[0]
			switch scenario {
			case "abort", "handshake-abort":
				if s.Status().Code != codes.Unset || !hasEvent(s, "sse.aborted") || hasEvent(s, "exception") {
					t.Error("SSE abort not neutral")
				}
				requireAttr(t, s.Attributes(), "error.type", nil)
			case "error", "close-error", "handshake-error", "timeout":
				if s.Status().Code != codes.Error || !hasEvent(s, "sse.error") || !hasEvent(s, "exception") {
					t.Errorf("error not captured: %v", s.Events())
				}
				if s.Status().Description != "" {
					t.Error("PII in description")
				}
			}
		})
	}
}

func TestWSPropagationAndFailover(t *testing.T) {
	for _, queryPropagation := range []bool{false, true} {
		t.Run(fmt.Sprint(queryPropagation), func(t *testing.T) {
			h := setup(t, WithWSQueryPropagation(queryPropagation))
			wireCh := make(chan *http.Request, 2)
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wireCh <- r.Clone(context.Background())
				w.WriteHeader(503)
			}))
			t.Cleanup(first.Close)
			second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wireCh <- r.Clone(context.Background())
				w.Header().Set("Connection", "Upgrade")
				w.Header().Set("Upgrade", "websocket")
				w.Header().Set("Sec-WebSocket-Protocol", "chat")
				w.WriteHeader(101)
			}))
			t.Cleanup(second.Close)
			transport := second.Client().Transport.(*http.Transport).Clone()
			t.Cleanup(transport.CloseIdleConnections)

			client := defgo.NewClient(
				defgo.WithEndpoints(first.URL, second.URL),
				defgo.WithTransport(transport),
				defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
				h.clientOpt,
			)
			member, _ := baggage.NewMember("region", "test")
			bag, _ := baggage.New(member)
			dial := ws.DialerFunc(func(ctx context.Context, rawURL string, opts ws.DialOptions) (ws.DialResponse, error) {
				verifyPropagation(t, ctx, opts.Headers)
				parsed, err := url.Parse(rawURL)
				if err != nil {
					return ws.DialResponse{}, err
				}
				if queryPropagation {
					verifyPropagation(t, ctx, http.Header{"Traceparent": {parsed.Query().Get("traceparent")}})
					if parsed.Query().Get("baggage") != "region=test" {
						t.Error("query baggage missing")
					}
				} else if parsed.Query().Get("traceparent") != "" {
					t.Error("default query propagation")
				}
				switch parsed.Scheme {
				case "ws":
					parsed.Scheme = "http"
				case "wss":
					parsed.Scheme = "https"
				}
				raw, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
				if err != nil {
					return ws.DialResponse{}, err
				}
				raw.Header = opts.Headers.Clone()
				raw.Header.Set("Connection", "Upgrade")
				raw.Header.Set("Upgrade", "websocket")
				resp, err := transport.RoundTrip(raw)
				if err != nil {
					return ws.DialResponse{}, err
				}
				defer resp.Body.Close()
				if resp.StatusCode != 101 {
					return ws.DialResponse{Status: resp.StatusCode, Headers: resp.Header.Clone()}, &defgo.HTTPError{StatusCode: resp.StatusCode, Header: resp.Header.Clone(), Method: http.MethodGet, URL: rawURL}
				}
				return ws.DialResponse{
					Conn:        wsMockConn{},
					Status:      101,
					Headers:     resp.Header.Clone(),
					Subprotocol: resp.Header.Get("Sec-WebSocket-Protocol"),
				}, nil
			})
			op := ws.Define[struct{}, string, string]("/socket", ws.WithDefaultSubprotocols("chat"), ws.WithMeta(map[string]any{"service": "chat"}))
			sess, err := op.Connect(baggage.ContextWithBaggage(t.Context(), bag), client, struct{}{}, ws.WithDialer(dial), ws.WithDialerMiddleware(h.wsMW))
			if err != nil {
				t.Fatal(err)
			}
			_ = sess.Close()

			spans := h.recorder.Ended()
			if len(spans) != 3 {
				t.Fatalf("spans = %d", len(spans))
			}
			opSpan := spans[2]
			if opSpan.Name() != "WS /socket" {
				t.Errorf("name = %s", opSpan.Name())
			}
			for j, span := range spans[:2] {
				if span.SpanKind() != trace.SpanKindClient || span.Name() != "WS" || span.Parent().SpanID() != opSpan.SpanContext().SpanID() {
					t.Error("WS hierarchy")
				}
				target := strings.Replace(first.URL, "http://", "ws://", 1)
				if j == 1 {
					target = strings.Replace(second.URL, "https://", "wss://", 1)
				}
				assertTarget(t, span, target+"/socket")
				requireAttr(t, span.Attributes(), "http.request.method", "GET")
				requireAttr(t, span.Attributes(), "websocket.subprotocols", []string{"chat"})
				requireAttr(t, span.Attributes(), "defgo.attempt", int64(j+1))
				request := <-wireCh
				verifyPropagation(t, trace.ContextWithSpanContext(t.Context(), span.SpanContext()), request.Header)
				if request.Header.Get("Baggage") != "region=test" {
					t.Error("header baggage missing")
				}
				if (request.URL.Query().Get("traceparent") != "") != queryPropagation {
					t.Error("wire query propagation")
				}
			}
			if !hasEvent(spans[0], "websocket.error") || spans[0].Status().Code != codes.Error || !hasEvent(spans[1], "websocket.connected") {
				t.Error("WS outcome")
			}
			requireAttr(t, spans[1].Attributes(), "websocket.subprotocol", "chat")
			var count uint64
			for _, p := range h.histogram(t, "defgo.client.websocket.connect.duration") {
				count += p.Count
			}
			if count != 2 {
				t.Error("WS connect metric")
			}
		})
	}
}

type wsMockConn struct{}

func (wsMockConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	<-ctx.Done()
	return 0, nil, ctx.Err()
}
func (wsMockConn) Write(context.Context, ws.MessageType, []byte) error { return nil }
func (wsMockConn) Close(int, string) error                             { return nil }
func (wsMockConn) CloseNow() error                                     { return nil }

func TestParentExtractionAndResponseTargets(t *testing.T) {
	h := setup(t)
	remote := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, Remote: true})
	headers := make(http.Header)
	propagation.TraceContext{}.Inject(trace.ContextWithRemoteSpanContext(t.Context(), remote), propagation.HeaderCarrier(headers))
	for _, local := range []bool{false, true} {
		ctx := t.Context()
		var parent trace.Span
		if local {
			ctx, parent = h.tp.Tracer("test").Start(ctx, "local")
		}
		req, _ := http.NewRequestWithContext(ctx, "get", "https://before.example/api", nil)
		req.Header = headers.Clone()
		_, err := h.attemptMW(defgo.RoundTripperFunc(func(out *http.Request) (*http.Response, error) {
			verifyPropagation(t, out.Context(), out.Header)
			u, _ := url.Parse("https://after.example:8443/api?sig=private&page=2")
			return &http.Response{StatusCode: 200, Request: &http.Request{URL: u}}, nil
		})).RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		spans := h.recorder.Ended()
		span := spans[len(spans)-1]
		expected := remote
		if local {
			expected = parent.SpanContext()
		}
		if span.Parent().SpanID() != expected.SpanID() || span.SpanContext().TraceID() != expected.TraceID() {
			t.Error("wrong parent")
		}
		requireAttr(t, span.Attributes(), "http.request.method", "GET")
		requireAttr(t, span.Attributes(), "http.request.method_original", "get")
		assertTarget(t, span, "https://after.example:8443/api?sig=REDACTED&page=2")
		if local {
			parent.End()
		}
	}
}

func TestOperationNameAndMetadata(t *testing.T) {
	h := setup(t)
	wsPassthroughReq, _ := http.NewRequestWithContext(defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "ws"}), http.MethodGet, "https://example.com/ws", nil)
	if _, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 101, Body: http.NoBody}, nil
	})).RoundTrip(wsPassthroughReq); err != nil {
		t.Fatal(err)
	}

	sseEmptyMethodReq := (&http.Request{Header: make(http.Header)}).WithContext(defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "sse"}))
	if _, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
	})).RoundTrip(sseEmptyMethodReq); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		info defgo.CallInfo
		want string
	}{
		{defgo.CallInfo{Kind: "http", Method: "PROPFIND", Path: "/a"}, "HTTP /a"},
		{defgo.CallInfo{Kind: "http", Method: "GET"}, "GET"},
		{defgo.CallInfo{Kind: "http"}, "HTTP"},
		{defgo.CallInfo{Kind: "sse"}, "SSE"},
		{defgo.CallInfo{Kind: "ws"}, "WS"},
		{defgo.CallInfo{Kind: "http", Method: "GET", Path: "/a", Meta: map[string]any{"operationId": "getA", "name": "fallback"}}, "getA"},
		{defgo.CallInfo{Kind: "http", Method: "GET", Path: "/a", Meta: map[string]any{"name": "namedA"}}, "namedA"},
		{defgo.CallInfo{Kind: "http", Method: "GET", Path: "/a", Meta: map[string]any{"operationId": "", "name": "namedA"}}, "namedA"},
		{defgo.CallInfo{Kind: "http", Method: "GET", Path: "/a", Meta: map[string]any{"operationId": 123, "name": "namedA"}}, "namedA"},
		{defgo.CallInfo{Kind: "http", Method: "GET", Path: "/a", Meta: map[string]any{"operationId": "", "name": ""}}, "GET /a"},
	} {
		if got := operationName(tc.info); got != tc.want {
			t.Errorf("name = %q want %q", got, tc.want)
		}
	}
	type customBool bool
	type customString string
	for _, tc := range []struct{ in, want any }{
		{"hello", "hello"}, {true, true}, {7, int64(7)}, {int64(9), int64(9)}, {float64(2.5), float64(2.5)},
		{[]string{"a", "b"}, []string{"a", "b"}}, {[]int{1, 2}, []int64{1, 2}}, {[]int64{3, 4}, []int64{3, 4}},
		{[]float64{1.25, 2.5}, []float64{1.25, 2.5}}, {[]bool{true, false}, []bool{true, false}},
		{customBool(true), true}, {customString("x"), "x"}, {int8(2), int64(2)}, {int32(3), int64(3)},
		{float32(1.5), float64(1.5)}, {uint32(4), int64(4)}, {uint64(math.MaxUint64), "18446744073709551615"},
		{[1]bool{true}, []bool{true}}, {[1]string{"s"}, []string{"s"}}, {[]int32{5, 6}, []int64{5, 6}},
		{[]uint{1, 2}, []int64{1, 2}}, {[]float32{1.5}, []float64{1.5}},
		{[]uint64{math.MaxUint64}, "[18446744073709551615]"}, {struct{ X int }{1}, "{1}"}, {[]any{1, "x"}, "[1 x]"},
	} {
		if got := metaValue(tc.in).AsInterface(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("meta %#v => %#v want %#v", tc.in, got, tc.want)
		}
	}
	if got := metaAttributes(map[string]any{
		"nil": nil, "typedNil": (*int)(nil), "nilStr": []string(nil), "nilInt": []int(nil),
		"nilInt64": []int64(nil), "nilFloat": []float64(nil), "nilBool": []bool(nil), "nilInt32": []int32(nil),
	}, ""); len(got) != 0 {
		t.Errorf("nil metadata = %v", got)
	}
}

func TestCancellationClassification(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{context.Canceled, true},
		{fmt.Errorf("wrapped: %w", context.Canceled), true},
		{errors.Join(context.Canceled, context.DeadlineExceeded), false},
		{context.DeadlineExceeded, false},
		{errors.New("failure"), false},
	} {
		if got := isCallerCancellation(t.Context(), tc.err); got != tc.want {
			t.Errorf("%v => %v", tc.err, got)
		}
	}
	h := setup(t)
	_, _ = h.wsMW(ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
		return ws.DialResponse{}, context.Canceled
	})).Dial(t.Context(), "wss://example.com", ws.DialOptions{})
	span := h.recorder.Ended()[0]
	if !hasEvent(span, "websocket.aborted") || span.Status().Code != codes.Unset || hasEvent(span, "exception") {
		t.Error("WS cancellation not neutral")
	}
	requireAttr(t, span.Attributes(), "error.type", nil)
	for _, p := range h.histogram(t, "defgo.client.websocket.connect.duration") {
		requireAttr(t, p.Attributes.ToSlice(), "error.type", nil)
	}
}

func TestConcurrentRetryFailoverCancellation(t *testing.T) {
	h := setup(t)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	t.Cleanup(first.Close)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") }))
	t.Cleanup(second.Close)
	transport := testTransport(t)
	var wg sync.WaitGroup
	const workers = 48
	for n := range workers {
		wg.Go(func() {
			// Separate balancer state forces every successful operation through failover.
			options := []defgo.ClientOption{
				defgo.WithEndpoints(first.URL, second.URL),
				defgo.WithTransport(transport),
				defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
				h.clientOpt,
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if n%3 == 0 {
				options = append(options, defgo.WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
					return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
						cancel()
						return next.RoundTrip(req)
					})
				}))
			}
			client := defgo.NewClient(options...)
			out, err := defgo.GET[struct{}, string]("/stress", defgo.WithMeta(map[string]any{"name": "stress"})).Do(ctx, client, struct{}{})
			if n%3 == 0 {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("cancel: %v", err)
				}
			} else if err != nil || out != "ok" {
				t.Errorf("request: %q %v", out, err)
			}
		})
	}
	wg.Wait()
	spans := h.recorder.Ended()
	ops := make(map[trace.SpanID]sdktrace.ReadOnlySpan)
	var attempts int
	for _, span := range spans {
		if span.SpanKind() == trace.SpanKindInternal {
			ops[span.SpanContext().SpanID()] = span
		} else {
			attempts++
		}
	}
	if len(ops) != workers || attempts != workers/3+2*(workers-workers/3) {
		t.Fatalf("operations = %d, attempts = %d", len(ops), attempts)
	}
	for _, span := range spans {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}
		parent, ok := ops[span.Parent().SpanID()]
		if !ok || parent.SpanContext().TraceID() != span.SpanContext().TraceID() {
			t.Error("cross-request parenting")
		}
	}
	points := h.histogram(t, "defgo.client.operation.duration")
	if len(points) != 1 || points[0].Count != workers {
		t.Errorf("operation metrics = %+v", points)
	}
	requireAttr(t, points[0].Attributes.ToSlice(), "error.type", nil)
}

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b cancelOnCloseBody) Close() error { b.cancel(); return b.ReadCloser.Close() }

func TestSSECloseCancelsTransportContext(t *testing.T) {
	h := setup(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx = defgo.WithCallInfo(ctx, defgo.CallInfo{Kind: "sse", Path: "/events"})
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/events", nil)
	resp, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: cancelOnCloseBody{ReadCloser: io.NopCloser(strings.NewReader("event")), cancel: cancel}}, nil
	})).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	span := h.recorder.Ended()[0]
	if !hasEvent(span, "sse.closed") || hasEvent(span, "sse.aborted") {
		t.Errorf("normal Close classified as abort: %v", span.Events())
	}
}

func TestSSEConcurrentReadAndClose(t *testing.T) {
	h := setup(t)
	for range 32 {
		body := &errorBody{err: io.EOF}
		ctx := defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "sse", Path: "/events"})
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/events", nil)
		resp, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: body}, nil
		})).RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = resp.Body.Read(make([]byte, 1)) })
		wg.Go(func() { _ = resp.Body.Close() })
		wg.Wait()
		if body.closes.Load() != 1 {
			t.Error("underlying body closed twice")
		}
	}
	if spans := h.recorder.Ended(); len(spans) != 32 {
		t.Errorf("ended spans = %d", len(spans))
	}
	points := h.histogram(t, "defgo.client.sse.connection.duration")
	if len(points) != 1 || points[0].Count != 32 {
		t.Errorf("connection durations = %+v", points)
	}
	for _, p := range h.metric(t, "defgo.client.sse.active_streams").Data.(metricdata.Sum[int64]).DataPoints {
		if p.Value != 0 {
			t.Errorf("active = %d", p.Value)
		}
	}
}

func TestWSOperationCancellationAndHTTPStatusDiagnostics(t *testing.T) {
	h := setup(t, WithIncludeErrorDiagnostics(true))
	req, _ := http.NewRequestWithContext(defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "ws"}), http.MethodGet, "https://example.test/socket", nil)
	_, err := h.mw(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.Canceled
	})).RoundTrip(req)
	if err != context.Canceled {
		t.Fatal(err)
	}
	span := h.recorder.Ended()[0]
	if !hasEvent(span, "websocket.aborted") || hasEvent(span, "exception") || span.Status().Code != codes.Unset {
		t.Fatalf("cancellation = %v, %v", span.Events(), span.Status())
	}

	httpReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.test", nil)
	_, err = h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusServiceUnavailable}, nil
	})).RoundTrip(httpReq)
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
	ctx := defgo.WithCallInfo(t.Context(), defgo.CallInfo{Kind: "ws", Method: http.MethodGet, Path: "/socket"})
	dialer := h.wsMW(ws.DialerFunc(func(ctx context.Context, targetURL string, out ws.DialOptions) (ws.DialResponse, error) {
		u, err := url.Parse(targetURL)
		if err != nil {
			t.Fatal(err)
		}
		if u.Query().Get("keep") != "injected" {
			t.Fatal(u.Query())
		}
		verifyPropagation(t, ctx, http.Header{"Traceparent": {u.Query().Get("traceparent")}})
		return ws.DialResponse{}, nil
	}))
	_, err := dialer.Dial(ctx, "wss://example.test/socket?keep=original", ws.DialOptions{})
	if err != nil || p.queryCalls != 1 {
		t.Fatalf("err = %v, calls = %d", err, p.queryCalls)
	}
}
