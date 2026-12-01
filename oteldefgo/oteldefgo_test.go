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

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/internal/testutil"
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
	recorder *tracetest.SpanRecorder
	reader   *sdkmetric.ManualReader
	tp       *sdktrace.TracerProvider
	mp       *sdkmetric.MeterProvider
	lp       *sdklog.LoggerProvider
	logs     *logRecorder
	items    []defgo.Interceptor
}

func setup(t *testing.T, opts ...Option) *telemetry {
	t.Helper()
	t.Cleanup(func() { testutil.AssertNoGoroutineLeaks(t) })
	h := &telemetry{recorder: tracetest.NewSpanRecorder(), reader: sdkmetric.NewManualReader(), logs: &logRecorder{}}
	h.tp = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(h.recorder))
	h.mp = sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader))
	h.lp = sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(h.logs)))
	h.items = WithOpenTelemetry(append([]Option{WithTracerProvider(h.tp), WithMeterProvider(h.mp), WithLoggerProvider(h.lp)}, opts...)...)
	t.Cleanup(func() {
		for _, shutdown := range []func(context.Context) error{h.tp.Shutdown, h.mp.Shutdown, h.lp.Shutdown} {
			if err := shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
	return h
}
func interceptor[T defgo.Interceptor](t *testing.T, h *telemetry) T {
	t.Helper()
	for _, item := range h.items {
		if v, ok := item.(T); ok {
			return v
		}
	}
	t.Fatalf("missing interceptor %T", *new(T))
	return *new(T)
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
	client := defgo.NewClient(defgo.WithEndpoints(first.URL, second.URL), defgo.WithTransport(testTransport(t)), defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}), defgo.WithInterceptors(h.items...))
	request := defgo.GET[int, string, string]("getOrder", defgo.QuerySpec[int, string, string]{Path: "/orders/:id", Meta: map[string]any{"team": "orders", "enabled": true, "count": 7, "nil": nil, "tags": []string{"a", "b"}}, Builder: func(id int) (defgo.QueryPlacement, error) {
		return defgo.QueryPlacement{Path: map[string]string{"id": fmt.Sprint(id)}}, nil
	}})
	member, _ := baggage.NewMember("test", "value")
	bag, _ := baggage.New(member)
	out, err := request.Do(baggage.ContextWithBaggage(t.Context(), bag), client, 42)
	if err != nil || out != "ok" {
		t.Fatalf("result %q, %v", out, err)
	}
	spans := h.recorder.Ended()
	if len(spans) != 3 {
		t.Fatalf("spans = %d", len(spans))
	}
	op := spans[2]
	if op.Name() != "GET /orders/:id" || op.SpanKind() != trace.SpanKindInternal || op.Status().Code != codes.Unset {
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
	requireAttr(t, points[0].Attributes.ToSlice(), "defgo.operation.name", "GET /orders/:id")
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

type invalidValue struct{}

func (invalidValue) Validate() error { return errors.New("private validation detail") }

func TestOperationFailures(t *testing.T) {
	for _, code := range []defgo.FaultCode{defgo.FaultHTTPStatus, defgo.FaultReqInputInvalid, defgo.FaultResStructMismatch} {
		t.Run(string(code), func(t *testing.T) {
			h := setup(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if code == defgo.FaultHTTPStatus {
					w.WriteHeader(404)
				}
				_, _ = io.WriteString(w, "{}")
			}))
			t.Cleanup(server.Close)
			client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(testTransport(t)), defgo.WithInterceptors(h.items...))
			var err error
			switch code {
			case defgo.FaultHTTPStatus:
				_, err = defgo.GET0[string, string]("missing", defgo.QuerySpec0[string, string]{Path: "/missing"}).Do(t.Context(), client)
			case defgo.FaultReqInputInvalid:
				_, err = defgo.GET[invalidValue, string, string]("invalid", defgo.QuerySpec[invalidValue, string, string]{Path: "/invalid"}).Do(t.Context(), client, invalidValue{})
			case defgo.FaultResStructMismatch:
				_, err = defgo.GET0[invalidValue, string]("mismatch", defgo.QuerySpec0[invalidValue, string]{Path: "/mismatch"}).Do(t.Context(), client)
			}
			if defgo.CodeOf(err) != code {
				t.Fatalf("fault = %v", err)
			}
			spans := h.recorder.Ended()
			op := spans[len(spans)-1]
			requireAttr(t, op.Attributes(), "error.type", string(code))
			if op.Status().Code != codes.Error || op.Status().Description != "" {
				t.Errorf("status = %v", op.Status())
			}
			points := h.histogram(t, "defgo.client.operation.duration")
			requireAttr(t, points[0].Attributes.ToSlice(), "error.type", string(code))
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

func TestRedactURL(t *testing.T) {
	keys := []string{"token", "access_token", "refresh_token", "id_token", "auth_token", "bearer", "jwt", "key", "api_key", "apikey", "api-key", "access_key", "secret_key", "private_key", "secret", "client_secret", "app_secret", "password", "passwd", "pwd", "pass", "auth", "authorization", "sig", "signature", "AWSAccessKeyId", "X-Amz-Signature", "X-Amz-Credential", "X-Amz-Security-Token", "X-Goog-Signature", "X-Goog-Credential", "%73ig", "custom_TOKEN", "custom-token", "custom_secret", "custom-secret", "custom_key", "custom-key", "custom_sig", "custom-sig", "custom_signature", "custom-signature", "private"}
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			raw := "https://user:password@example.com/api?page=2&" + key + "=secret-value&safe=one%20two&" + key + "=another"
			want := "https://REDACTED:REDACTED@example.com/api?page=2&" + key + "=REDACTED&safe=one%20two&" + key + "=REDACTED"
			if got := RedactURL(raw, "PRIVATE"); got != want {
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
	} {
		if got := RedactURL(tc.raw); got != tc.want {
			t.Errorf("%s => %s, want %s", tc.raw, got, tc.want)
		}
	}
}

func TestURLResolutionAndLiveRedaction(t *testing.T) {
	for _, tc := range []struct {
		base, path, want string
		ws               bool
		port             int
	}{
		{"https://example.com/api", "/orders/a%2Fb", "https://example.com/api/orders/a%2Fb?page=2&token=REDACTED", false, 443},
		{"http://example.com/api", "/events", "ws://example.com/api/events?page=2&token=REDACTED", true, 80},
		{"https://user:pass@example.com/api", "/events", "wss://REDACTED:REDACTED@example.com/api/events?page=2&token=REDACTED", true, 443},
		{"http://user@example.com:8080/api?key=secret", "/events", "http://REDACTED:REDACTED@example.com:8080/api/events?key=REDACTED&page=2&token=REDACTED", false, 8080},
	} {
		got := resolveTargetURL(tc.base, tc.path, url.Values{"page": {"2"}, "token": {"private"}}, tc.ws, nil)
		if got.urlFull != tc.want || got.serverAddress != "example.com" || got.serverPort != tc.port {
			t.Errorf("target = %+v, want %s", got, tc.want)
		}
	}
	h := setup(t, WithSensitiveQueryKeys("session"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "private-token" || r.URL.Query().Get("session") != "private-session" {
			t.Error("redaction modified wire query")
		}
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(server.Close)
	client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(testTransport(t)), defgo.WithInterceptors(h.items...))
	request := defgo.GET0[string, string]("private", defgo.QuerySpec0[string, string]{Path: "/", Builder: func() (defgo.QueryPlacement, error) {
		return defgo.QueryPlacement{Query: url.Values{"token": {"private-token"}, "session": {"private-session"}, "page": {"2"}}}, nil
	}})
	if _, err := request.Do(t.Context(), client); err != nil {
		t.Fatal(err)
	}
	requireAttr(t, h.recorder.Ended()[0].Attributes(), "url.full", server.URL+"/?page=2&session=REDACTED&token=REDACTED")
	// Invalid authorities fail before the core transport; exercise the interceptor boundary directly.
	httpInterceptor := interceptor[defgo.HTTPInterceptor](t, h)
	_, err := httpInterceptor(t.Context(), &defgo.HTTPRequest{Method: "GET", BaseEndpoint: "https://user:password@example.com", Path: "/orders", Query: url.Values{"token": {"secret"}, "page": {"2"}}}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
		return nil, defgo.NewFault(defgo.FaultReqBuildFailed, "private endpoint", nil)
	})
	if err == nil {
		t.Fatal("expected build failure")
	}
	spans := h.recorder.Ended()
	assertTarget(t, spans[len(spans)-1], "https://REDACTED:REDACTED@example.com/orders?page=2&token=REDACTED")
}

func TestErrorDiagnosticsAndLogs(t *testing.T) {
	for _, diagnostics := range []bool{false, true} {
		t.Run(fmt.Sprint(diagnostics), func(t *testing.T) {
			h := setup(t, WithIncludeErrorDiagnostics(diagnostics))
			op := interceptor[defgo.OperationInterceptor](t, h)
			transport := interceptor[defgo.HTTPInterceptor](t, h)
			fault := defgo.NewFault(defgo.FaultNetUnreachable, "private-password", errors.New("private-token"))
			err := op(t.Context(), defgo.OperationInfo{Kind: defgo.OperationHTTP, Method: "GET", Meta: map[string]any{"service": "billing"}}, func(ctx context.Context) error {
				_, err := transport(ctx, &defgo.HTTPRequest{Method: "GET", BaseEndpoint: "https://example.com"}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) { return nil, fault })
				return err
			})
			if err != fault {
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
					requireAttr(t, event.Attributes, "exception.type", "*defgo.Fault")
					if diagnostics {
						requireAttr(t, event.Attributes, "exception.message", fault.Error())
						if attr(event.Attributes, "exception.stacktrace").AsString() == "" {
							t.Error("missing stacktrace")
						}
					} else {
						requireAttr(t, event.Attributes, "exception.message", nil)
						requireAttr(t, event.Attributes, "exception.stacktrace", nil)
					}
				}
			}
			logs := h.logs.snapshot()
			if len(logs) != 1 {
				t.Fatalf("logs = %d", len(logs))
			}
			var attrs []attribute.KeyValue
			logs[0].WalkAttributes(func(kv attribute.KeyValue) bool { attrs = append(attrs, kv); return true })
			requireAttr(t, attrs, "defgo.meta.service", "billing")
			requireAttr(t, attrs, "error.type", "NET_UNREACHABLE")
			requireAttr(t, attrs, "exception.type", "*defgo.Fault")
			if diagnostics {
				requireAttr(t, attrs, "exception.message", fault.Error())
				if attr(attrs, "exception.stacktrace").AsString() == "" {
					t.Error("missing log stacktrace")
				}
			} else {
				requireAttr(t, attrs, "exception.message", nil)
				requireAttr(t, attrs, "exception.stacktrace", nil)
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
			client := defgo.NewClient(defgo.WithEndpoint(server.URL), defgo.WithTransport(testTransport(t)), defgo.WithRetry(retry), defgo.WithInterceptors(h.items...))
			result := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() {
				_, err := defgo.GET0[string, string]("wait", defgo.QuerySpec0[string, string]{Path: "/wait"}).Do(ctx, client)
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
			want := defgo.FaultNetAborted
			if timeout {
				want = defgo.FaultNetTimeout
			}
			if defgo.CodeOf(err) != want {
				t.Fatalf("fault = %v", err)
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
					requireAttr(t, span.Attributes(), "error.type", "NET_TIMEOUT")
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
						requireAttr(t, p.Attributes.ToSlice(), "error.type", "NET_TIMEOUT")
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

func sseDial(t *testing.T, transport *http.Transport) defgo.SSENext {
	t.Helper()
	return func(ctx context.Context, req *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
		verifyPropagation(t, ctx, req.Headers)
		base, err := defgo.ParseBaseEndpoint(req.BaseEndpoint)
		if err != nil {
			return nil, err
		}
		u, err := defgo.ResolveRequestURL(base, req.Path, req.Query)
		if err != nil {
			return nil, err
		}
		raw, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
		if err != nil {
			return nil, err
		}
		raw.Header = req.Headers.Clone()
		if req.LastEventID != "" {
			raw.Header.Set("Last-Event-ID", req.LastEventID)
		}
		resp, err := transport.RoundTrip(raw)
		if err != nil {
			return nil, err
		}
		return &defgo.SSEOpenInfo{Status: resp.StatusCode, URL: u.String(), Endpoint: req.BaseEndpoint, Body: resp.Body}, nil
	}
}

func TestSSEReconnectFailover(t *testing.T) {
	h := setup(t)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	t.Cleanup(first.Close)
	var connects atomic.Int64
	headers := make(chan http.Header, 2)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connects.Add(1)
		headers <- r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "id: 42\ndata: hello\n\n")
	}))
	t.Cleanup(second.Close)
	transport := interceptor[defgo.SSEInterceptor](t, h)
	operation := interceptor[defgo.OperationInterceptor](t, h)
	dial := sseDial(t, testTransport(t))
	err := operation(t.Context(), defgo.OperationInfo{Kind: defgo.OperationSSE, Path: "/events", Name: "events"}, func(ctx context.Context) error {
		for j, endpoint := range []string{first.URL, second.URL, second.URL} {
			req := &defgo.SSERequest{BaseEndpoint: endpoint, Path: "/events", Attempt: j + 1, CorrelationID: "corr", Meta: map[string]any{"topic": "orders"}}
			if j == 2 {
				req.LastEventID = "42"
			}
			info, err := transport(ctx, req, dial)
			if err != nil {
				return err
			}
			if req.Headers != nil {
				t.Error("request headers mutated")
			}
			if j == 0 {
				if info.Status != 503 {
					t.Error("missing 503")
				}
				_ = info.Body.Close()
				continue
			}
			active := h.metric(t, "defgo.client.sse.active_streams").Data.(metricdata.Sum[int64])
			if len(active.DataPoints) != 1 || active.DataPoints[0].Value != 1 {
				t.Fatalf("active = %+v", active)
			}
			if j == 1 {
				if _, err := io.Copy(io.Discard, info.Body); err != nil {
					return err
				}
			}
			if err := info.Body.Close(); err != nil {
				return err
			}
			if err := info.Body.Close(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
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
	if op.Name() != "SSE /events" {
		t.Errorf("name = %s", op.Name())
	}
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
			transport := interceptor[defgo.SSEInterceptor](t, h)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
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
			info, err := transport(ctx, &defgo.SSERequest{BaseEndpoint: "https://example.com", Method: "POST"}, func(context.Context, *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
				switch scenario {
				case "nil-info":
					return nil, nil
				case "nil-body":
					return &defgo.SSEOpenInfo{Status: 200}, nil
				case "handshake-error":
					return nil, errors.New("private handshake failure")
				case "handshake-abort":
					return nil, context.Canceled
				case "timeout":
					return nil, defgo.NewFault(defgo.FaultNetTimeout, "private timeout", context.DeadlineExceeded)
				}
				return &defgo.SSEOpenInfo{Status: 200, Body: body}, nil
			})
			if info != nil && info.Body != nil {
				if scenario == "abort" {
					cancel()
				}
				if scenario != "close" && scenario != "close-error" {
					_, _ = info.Body.Read(make([]byte, 1))
				}
				var wg sync.WaitGroup
				for range 16 {
					wg.Go(func() { _ = info.Body.Close() })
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
				for _, e := range s.Events() {
					requireAttr(t, e.Attributes, "exception.message", nil)
					requireAttr(t, e.Attributes, "exception.stacktrace", nil)
				}
			default:
				if s.Status().Code != codes.Unset {
					t.Error("unexpected failure")
				}
			}
		})
	}
}

func TestWSPropagationAndFailover(t *testing.T) {
	for _, queryPropagation := range []bool{false, true} {
		t.Run(fmt.Sprint(queryPropagation), func(t *testing.T) {
			h := setup(t, WithWSQueryPropagation(queryPropagation))
			wire := make(chan *http.Request, 2)
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire <- r.Clone(context.Background())
				w.WriteHeader(503)
			}))
			t.Cleanup(first.Close)
			second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire <- r.Clone(context.Background())
				w.Header().Set("Connection", "Upgrade")
				w.Header().Set("Upgrade", "websocket")
				w.Header().Set("Sec-WebSocket-Protocol", "chat")
				w.WriteHeader(101)
			}))
			t.Cleanup(second.Close)
			client := second.Client()
			t.Cleanup(client.CloseIdleConnections)
			transport := interceptor[defgo.WSInterceptor](t, h)
			operation := interceptor[defgo.OperationInterceptor](t, h)
			member, _ := baggage.NewMember("region", "test")
			bag, _ := baggage.New(member)
			err := operation(baggage.ContextWithBaggage(t.Context(), bag), defgo.OperationInfo{Kind: defgo.OperationWS, Path: "/socket"}, func(ctx context.Context) error {
				var last error
				for j, endpoint := range []string{first.URL, second.URL} {
					req := &defgo.WSRequest{BaseEndpoint: endpoint, Path: "/socket", Attempt: j + 1, Subprotocols: []string{"chat"}, Meta: map[string]any{"service": "chat"}, CorrelationID: "ws-corr"}
					_, last = transport(ctx, req, func(ctx context.Context, out *defgo.WSRequest) (*defgo.WSConnectionInfo, error) {
						verifyPropagation(t, ctx, out.Headers)
						if queryPropagation {
							verifyPropagation(t, ctx, http.Header{"Traceparent": {out.Query.Get("traceparent")}})
							if out.Query.Get("baggage") != "region=test" {
								t.Error("query baggage missing")
							}
						} else if out.Query.Get("traceparent") != "" {
							t.Error("default query propagation")
						}
						u, err := url.Parse(endpoint + out.Path)
						if err != nil {
							return nil, err
						}
						u.RawQuery = out.Query.Encode()
						raw, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
						if err != nil {
							return nil, err
						}
						raw.Header = out.Headers.Clone()
						raw.Header.Set("Connection", "Upgrade")
						raw.Header.Set("Upgrade", "websocket")
						resp, err := client.Do(raw)
						if err != nil {
							return nil, err
						}
						defer resp.Body.Close()
						if resp.StatusCode != 101 {
							return nil, defgo.NewFault(defgo.FaultHTTPStatus, "handshake rejected", nil)
						}
						return &defgo.WSConnectionInfo{Endpoint: endpoint, URL: endpoint + out.Path, Subprotocol: resp.Header.Get("Sec-WebSocket-Protocol")}, nil
					})
					if req.Headers != nil || req.Query != nil {
						t.Error("WS request mutated")
					}
					if last == nil {
						return nil
					}
				}
				return last
			})
			if err != nil {
				t.Fatal(err)
			}
			spans := h.recorder.Ended()
			if len(spans) != 3 {
				t.Fatalf("spans = %d", len(spans))
			}
			op := spans[2]
			if op.Name() != "WS /socket" {
				t.Errorf("name = %s", op.Name())
			}
			for j, span := range spans[:2] {
				if span.SpanKind() != trace.SpanKindClient || span.Name() != "WS" || span.Parent().SpanID() != op.SpanContext().SpanID() {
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
				request := <-wire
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

func TestParentExtractionAndResponseTargets(t *testing.T) {
	h := setup(t)
	transport := interceptor[defgo.HTTPInterceptor](t, h)
	remote := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, Remote: true})
	headers := make(http.Header)
	propagation.TraceContext{}.Inject(trace.ContextWithRemoteSpanContext(t.Context(), remote), propagation.HeaderCarrier(headers))
	for _, local := range []bool{false, true} {
		ctx := t.Context()
		var parent trace.Span
		if local {
			ctx, parent = h.tp.Tracer("test").Start(ctx, "local")
		}
		_, err := transport(ctx, &defgo.HTTPRequest{Method: "get", BaseEndpoint: "https://before.example", Path: "/api", Headers: headers}, func(ctx context.Context, out *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			verifyPropagation(t, ctx, out.Headers)
			return &defgo.HTTPResponse{Status: 200, URL: "https://after.example:8443/api?sig=private&page=2", Endpoint: "https://unused.example"}, nil
		})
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
		verifyPropagation(t, trace.ContextWithSpanContext(t.Context(), remote), headers)
		if local {
			parent.End()
		}
	}
}

func TestOptionsAndMetadata(t *testing.T) {
	h := setup(t)
	opts := []Option{WithTracer(h.tp.Tracer("explicit")), WithMeter(h.mp.Meter("explicit")), WithLogger(h.lp.Logger("explicit")), WithPropagator(propagation.TraceContext{}), WithHTTPEnabled(false), WithSSEEnabled(false)}
	h.items = WithOpenTelemetry(opts...)
	if len(h.items) != 2 {
		t.Fatalf("interceptors = %d", len(h.items))
	}
	if _, ok := h.items[1].(defgo.WSInterceptor); !ok {
		t.Fatal("WS interceptor missing")
	}
	operation := interceptor[defgo.OperationInterceptor](t, h)
	for _, kind := range []defgo.OperationKind{defgo.OperationHTTP, defgo.OperationSSE, "unknown"} {
		if err := operation(t.Context(), defgo.OperationInfo{Kind: kind}, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if len(h.recorder.Ended()) != 0 {
		t.Fatal("disabled operations instrumented")
	}
	if got := WithOpenTelemetry(WithHTTPEnabled(false), WithSSEEnabled(false), WithWSEnabled(false)); len(got) != 0 {
		t.Errorf("disabled = %v", got)
	}
	if got := WithOpenTelemetry(nil, WithPropagator(nil)); len(got) != 4 {
		t.Error("default options")
	}
	if err := operation(t.Context(), defgo.OperationInfo{Kind: defgo.OperationWS}, func(context.Context) error { return errors.New("failure") }); err == nil {
		t.Fatal("error missing")
	}
	logs := h.logs.snapshot()
	if len(logs) != 1 || logs[0].InstrumentationScope().Name != "explicit" {
		t.Error("explicit logger ignored")
	}
	for _, tc := range []struct {
		info defgo.OperationInfo
		want string
	}{
		{defgo.OperationInfo{Kind: defgo.OperationHTTP, Method: "PROPFIND", Path: "/a"}, "HTTP /a"},
		{defgo.OperationInfo{Kind: defgo.OperationHTTP, Method: "GET"}, "GET"},
		{defgo.OperationInfo{Kind: defgo.OperationHTTP}, "HTTP"},
		{defgo.OperationInfo{Kind: defgo.OperationSSE}, "SSE"},
		{defgo.OperationInfo{Kind: defgo.OperationWS}, "WS"},
	} {
		if got := operationName(tc.info); got != tc.want {
			t.Errorf("name = %q want %q", got, tc.want)
		}
	}
	for _, tc := range []struct{ in, want any }{
		{float32(1.5), float64(1.5)}, {uint32(4), int64(4)}, {uint64(math.MaxUint64), "18446744073709551615"},
		{[]bool{true}, []bool{true}}, {[]int{1, 2}, []int64{1, 2}}, {[]uint{1, 2}, []int64{1, 2}}, {[]float32{1.5}, []float64{1.5}},
		{[]uint64{math.MaxUint64}, "[18446744073709551615]"}, {struct{ X int }{1}, "{1}"}, {[]any{1, "x"}, "[1 x]"},
	} {
		if got := metaValue(tc.in).AsInterface(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("meta %#v => %#v want %#v", tc.in, got, tc.want)
		}
	}
	if got := metaAttributes(map[string]any{"typedNil": (*int)(nil)}, ""); len(got) != 0 {
		t.Errorf("nil metadata = %v", got)
	}
}

func TestCancellationClassification(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{context.Canceled, true}, {fmt.Errorf("wrapped: %w", context.Canceled), true},
		{defgo.NewFault(defgo.FaultNetAborted, "aborted", nil), true},
		{defgo.NewFault(defgo.FaultNetTimeout, "timeout", context.Canceled), false},
		{errors.Join(context.Canceled, context.DeadlineExceeded), false}, {context.DeadlineExceeded, false}, {errors.New("failure"), false},
	} {
		if got := isCallerCancellation(t.Context(), tc.err); got != tc.want {
			t.Errorf("%v => %v", tc.err, got)
		}
	}
	h := setup(t)
	ws := interceptor[defgo.WSInterceptor](t, h)
	_, _ = ws(t.Context(), &defgo.WSRequest{BaseEndpoint: "https://example.com"}, func(context.Context, *defgo.WSRequest) (*defgo.WSConnectionInfo, error) { return nil, context.Canceled })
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
			options := []defgo.ClientOption{defgo.WithEndpoints(first.URL, second.URL), defgo.WithTransport(transport), defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}), defgo.WithInterceptors(h.items...)}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if n%3 == 0 {
				options = append(options, defgo.WithInterceptors(defgo.HTTPInterceptor(func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
					cancel()
					return next(ctx, req)
				})))
			}
			client := defgo.NewClient(options...)
			out, err := defgo.GET0[string, string]("stress", defgo.QuerySpec0[string, string]{Path: "/stress"}).Do(ctx, client)
			if n%3 == 0 {
				if defgo.CodeOf(err) != defgo.FaultNetAborted {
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

// A failing custom meter must not turn telemetry setup into an application panic.
type failingMeter struct{ metric.Meter }

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("histogram unavailable")
}
func (failingMeter) Int64UpDownCounter(string, ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	return nil, errors.New("counter unavailable")
}
func TestMeterFailureFallback(t *testing.T) {
	h := setup(t, WithMeter(failingMeter{}))
	_, err := interceptor[defgo.HTTPInterceptor](t, h)(t.Context(), &defgo.HTTPRequest{Method: "CUSTOM", BaseEndpoint: "https://example.com"}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
		return &defgo.HTTPResponse{Status: 200}, nil
	})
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

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b cancelOnCloseBody) Close() error { b.cancel(); return b.ReadCloser.Close() }

func TestSSECloseCancelsTransportContext(t *testing.T) {
	h := setup(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	info, err := interceptor[defgo.SSEInterceptor](t, h)(ctx, &defgo.SSERequest{BaseEndpoint: "https://example.com"}, func(context.Context, *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
		return &defgo.SSEOpenInfo{Status: 200, Body: cancelOnCloseBody{ReadCloser: io.NopCloser(strings.NewReader("event")), cancel: cancel}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := info.Body.Close(); err != nil {
		t.Fatal(err)
	}
	span := h.recorder.Ended()[0]
	if !hasEvent(span, "sse.closed") || hasEvent(span, "sse.aborted") {
		t.Errorf("normal Close classified as abort: %v", span.Events())
	}
}

func TestSSEConcurrentReadAndClose(t *testing.T) {
	h := setup(t)
	transport := interceptor[defgo.SSEInterceptor](t, h)
	for range 32 {
		body := &errorBody{err: io.EOF}
		info, err := transport(t.Context(), &defgo.SSERequest{BaseEndpoint: "https://example.com"}, func(context.Context, *defgo.SSERequest) (*defgo.SSEOpenInfo, error) {
			return &defgo.SSEOpenInfo{Status: 200, Body: body}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = info.Body.Read(make([]byte, 1)) })
		wg.Go(func() { _ = info.Body.Close() })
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
