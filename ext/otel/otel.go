package oteldefgo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
	"github.com/ecospec/defgo/ws"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	instrumentationName = "github.com/ecospec/defgo/ext/otel"
	redactedValue       = "REDACTED"
)

var (
	durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}
	defaultPorts    = map[string]int{"http": 80, "ws": 80, "https": 443, "wss": 443}
	wsSchemes       = map[string]string{"http": "ws", "https": "wss"}
)

type (
	// Option configures OpenTelemetry instrumentation behavior.
	Option func(*config)
	config struct {
		tp                                 trace.TracerProvider
		mp                                 metric.MeterProvider
		lp                                 otellog.LoggerProvider
		propagator                         propagation.TextMapPropagator
		sensitiveQueryKeys                 map[string]struct{}
		version                            string
		includeErr, http, sse, ws, wsQuery bool
	}
	metrics struct {
		operation, http, sseConnect, sseConnection, wsConnect metric.Float64Histogram
		sseActive                                             metric.Int64UpDownCounter
	}
	instrumentation struct {
		config
		tracer  trace.Tracer
		logger  otellog.Logger
		metrics metrics
	}
)

func newMetrics(m metric.Meter) metrics {
	h := func(name string) metric.Float64Histogram {
		v, err := m.Float64Histogram(name, metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(durationBuckets...))
		if err != nil {
			otel.Handle(err)
		}
		return cmp.Or[metric.Float64Histogram](v, noop.Float64Histogram{})
	}
	a, err := m.Int64UpDownCounter("defgo.client.sse.active_streams", metric.WithUnit("{stream}"))
	if err != nil {
		otel.Handle(err)
	}
	return metrics{
		h("defgo.client.operation.duration"), h("http.client.request.duration"),
		h("defgo.client.sse.connect.duration"), h("defgo.client.sse.connection.duration"),
		h("defgo.client.websocket.connect.duration"), cmp.Or[metric.Int64UpDownCounter](a, noop.Int64UpDownCounter{}),
	}
}
func recordDuration(ctx context.Context, h metric.Float64Histogram, start time.Time, attrs []attribute.KeyValue, errType string) {
	if errType != "" {
		attrs = append(attrs, attribute.String("error.type", errType))
	}
	h.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}
func newInstrumentation(opts []Option) *instrumentation {
	c := config{http: true, sse: true, ws: true, propagator: propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})}
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	if !c.http && !c.sse && !c.ws {
		return nil
	}
	ins := &instrumentation{
		config:  c,
		tracer:  cmp.Or(c.tp, otel.GetTracerProvider()).Tracer(instrumentationName, trace.WithInstrumentationVersion(c.version)),
		metrics: newMetrics(cmp.Or(c.mp, otel.GetMeterProvider()).Meter(instrumentationName, metric.WithInstrumentationVersion(c.version))),
	}
	if c.lp != nil {
		ins.logger = c.lp.Logger(instrumentationName, otellog.WithInstrumentationVersion(c.version))
	}
	return ins
}

// WithOpenTelemetry configures logical operation and per-attempt middleware on a defgo.Client.
func WithOpenTelemetry(opts ...Option) defgo.ClientOption {
	if i := newInstrumentation(opts); i != nil {
		return func(c *defgo.Client) {
			defgo.WithMiddleware(i.middleware)(c)
			defgo.WithAttemptMiddleware(i.attemptMiddleware)(c)
		}
	}
	return func(*defgo.Client) {}
}
func httpMW(opts []Option, attempt bool) defgo.Middleware {
	if i := newInstrumentation(opts); i != nil {
		if attempt {
			return i.attemptMiddleware
		}
		return i.middleware
	}
	return func(next http.RoundTripper) http.RoundTripper { return next }
}

// Middleware returns an outer logical-operation defgo.Middleware.
func Middleware(opts ...Option) defgo.Middleware { return httpMW(opts, false) }

// AttemptMiddleware returns an inner per-attempt defgo.Middleware for HTTP and SSE.
func AttemptMiddleware(opts ...Option) defgo.Middleware { return httpMW(opts, true) }

// WSDialerMiddleware returns a ws.DialerMiddleware for WebSocket dial attempts.
func WSDialerMiddleware(opts ...Option) ws.DialerMiddleware {
	if i := newInstrumentation(opts); i != nil && i.ws {
		return i.wsDialer
	}
	return func(next ws.Dialer) ws.Dialer { return next }
}
func WithTracerProvider(tp trace.TracerProvider) Option   { return func(c *config) { c.tp = tp } }
func WithMeterProvider(mp metric.MeterProvider) Option    { return func(c *config) { c.mp = mp } }
func WithLoggerProvider(lp otellog.LoggerProvider) Option { return func(c *config) { c.lp = lp } }
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(c *config) { c.propagator = cmp.Or(p, c.propagator) }
}
func WithIncludeErrorDiagnostics(v bool) Option  { return func(c *config) { c.includeErr = v } }
func WithHTTPEnabled(v bool) Option              { return func(c *config) { c.http = v } }
func WithSSEEnabled(v bool) Option               { return func(c *config) { c.sse = v } }
func WithWSEnabled(v bool) Option                { return func(c *config) { c.ws = v } }
func WithWSQueryPropagation(v bool) Option       { return func(c *config) { c.wsQuery = v } }
func WithInstrumentationVersion(v string) Option { return func(c *config) { c.version = v } }
func WithSensitiveQueryKeys(keys ...string) Option {
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		set[strings.ToLower(k)] = struct{}{}
	}
	return func(c *config) {
		if c.sensitiveQueryKeys == nil {
			c.sensitiveQueryKeys = make(map[string]struct{}, len(set))
		}
		maps.Copy(c.sensitiveQueryKeys, set)
	}
}

func redactURL(rawURL string, extra ...string) string {
	var set map[string]struct{}
	if len(extra) > 0 {
		set = make(map[string]struct{}, len(extra))
		for _, k := range extra {
			set[strings.ToLower(k)] = struct{}{}
		}
	}
	return wire.RedactURL(rawURL, set)
}

type resolvedTarget struct {
	urlFull, serverAddress string
	serverPort             int
}

func (t resolvedTarget) serverAttributes() []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("server.address", t.serverAddress), attribute.Int("server.port", t.serverPort)}
}

func (t resolvedTarget) attributes() []attribute.KeyValue {
	return append(t.serverAttributes(), attribute.String("url.full", t.urlFull))
}

func targetFromURL(u *url.URL, extra map[string]struct{}) resolvedTarget {
	if u == nil {
		return resolvedTarget{}
	}
	port, _ := strconv.Atoi(u.Port())
	if port == 0 {
		port = defaultPorts[strings.ToLower(u.Scheme)]
	}
	return resolvedTarget{wire.RedactNetURL(u, extra), u.Hostname(), port}
}

func targetFromURLString(rawURL string, extra map[string]struct{}) resolvedTarget {
	if u, err := url.Parse(rawURL); err == nil {
		return targetFromURL(u, extra)
	}
	return resolvedTarget{urlFull: wire.RedactURL(rawURL, extra)}
}

func (i *instrumentation) responseTarget(cur resolvedTarget, respURL *url.URL, ws bool) resolvedTarget {
	if respURL == nil || respURL.Hostname() == "" {
		return cur
	}
	u := *respURL
	if ws {
		u.Scheme = cmp.Or(wsSchemes[strings.ToLower(u.Scheme)], u.Scheme)
	}
	return targetFromURL(&u, i.sensitiveQueryKeys)
}

func normalizedMethod(method string) string {
	switch m := strings.ToUpper(method); m {
	case "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH":
		return m
	}
	return "_OTHER"
}

func operationID(meta map[string]any) string {
	if id, _ := meta["operationId"].(string); id != "" {
		return id
	}
	id, _ := meta["name"].(string)
	return id
}

func operationName(info defgo.CallInfo) string {
	if id := operationID(info.Meta); id != "" {
		return id
	}
	name := "HTTP"
	switch info.Kind {
	case "sse":
		name = "SSE"
	case "ws":
		name = "WS"
	default:
		if m := normalizedMethod(info.Method); m != "_OTHER" {
			name = m
		}
	}
	if info.Path != "" {
		name += " " + info.Path
	}
	return name
}

func sliceAttr[T any](v reflect.Value, get func(reflect.Value) T, wrap func([]T) attribute.Value) attribute.Value {
	out := make([]T, v.Len())
	for j := range out {
		out[j] = get(v.Index(j))
	}
	return wrap(out)
}
func metaValue(value any) attribute.Value {
	switch v := value.(type) {
	case nil:
		return attribute.Value{}
	case string:
		return attribute.StringValue(v)
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer:
		if v.IsNil() {
			return attribute.Value{}
		}
	case reflect.Bool:
		return attribute.BoolValue(v.Bool())
	case reflect.String:
		return attribute.StringValue(v.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return attribute.Int64Value(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if n := v.Uint(); n <= math.MaxInt64 {
			return attribute.Int64Value(int64(n))
		}
	case reflect.Float32, reflect.Float64:
		return attribute.Float64Value(v.Float())
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return attribute.Value{}
		}
		switch v.Type().Elem().Kind() {
		case reflect.Bool:
			return sliceAttr(v, reflect.Value.Bool, attribute.BoolSliceValue)
		case reflect.String:
			return sliceAttr(v, reflect.Value.String, attribute.StringSliceValue)
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return sliceAttr(v, reflect.Value.Int, attribute.Int64SliceValue)
		case reflect.Float32, reflect.Float64:
			return sliceAttr(v, reflect.Value.Float, attribute.Float64SliceValue)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			out := make([]int64, v.Len())
			for j := range out {
				n := v.Index(j).Uint()
				if n > math.MaxInt64 {
					return attribute.StringValue(fmt.Sprint(value))
				}
				out[j] = int64(n)
			}
			return attribute.Int64SliceValue(out)
		}
	}
	return attribute.StringValue(fmt.Sprint(value))
}

func metaAttributes(meta map[string]any, correlation string, extra ...map[string]struct{}) []attribute.KeyValue {
	var sensitive map[string]struct{}
	if len(extra) > 0 {
		sensitive = extra[0]
	}
	var attrs []attribute.KeyValue
	for key, value := range meta {
		if wire.SensitiveKey(key, sensitive, nil) {
			attrs = append(attrs, attribute.KeyValue{Key: attribute.Key("defgo.meta." + key), Value: attribute.StringValue(redactedValue)})
			continue
		}
		if v := metaValue(value); v.Type() != attribute.INVALID {
			switch v.Type() {
			case attribute.STRING:
				v = attribute.StringValue(wire.RedactText(v.AsString(), sensitive))
			case attribute.STRINGSLICE:
				items := v.AsStringSlice()
				for idx := range items {
					items[idx] = wire.RedactText(items[idx], sensitive)
				}
				v = attribute.StringSliceValue(items)
			}
			attrs = append(attrs, attribute.KeyValue{Key: attribute.Key("defgo.meta." + key), Value: v})
		}
	}
	if correlation != "" {
		attrs = append(attrs, attribute.String("defgo.correlation_id", correlation))
	}
	return attrs
}
func isCallerCancellation(ctx context.Context, err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return true
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		cause := context.Cause(ctx)
		return cause != nil && errors.Is(err, cause)
	}
	return false
}
func errorType(err error) string {
	if httpErr, ok := errors.AsType[*defgo.HTTPError](err); ok {
		return strconv.Itoa(httpErr.StatusCode)
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, defgo.ErrBodyTooLarge):
		return "body_too_large"
	case errors.Is(err, defgo.ErrInvalidMediaType):
		return "invalid_media_type"
	}
	return fmt.Sprintf("%T", err)
}
func (i *instrumentation) exceptionAttributes(err error) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String("exception.type", fmt.Sprintf("%T", err))}
	if i.includeErr {
		attrs = append(attrs, attribute.String("exception.message", wire.RedactText(err.Error(), i.sensitiveQueryKeys)), attribute.String("exception.stacktrace", string(debug.Stack())))
	}
	return attrs
}
func (i *instrumentation) emitOperationLog(ctx context.Context, attrs []attribute.KeyValue, typ string, extra ...attribute.KeyValue) {
	if i.logger == nil {
		return
	}
	var record otellog.Record
	record.SetTimestamp(time.Now())
	record.SetSeverity(otellog.SeverityWarn)
	record.SetSeverityText("WARN")
	record.SetEventName("defgo.client.operation.exception")
	record.SetBody(attribute.StringValue("defgo.client.operation.exception"))
	record.AddAttributes(attrs...)
	record.AddAttributes(attribute.String("error.type", typ))
	record.AddAttributes(extra...)
	i.logger.Emit(ctx, record)
}
func (i *instrumentation) setSpanError(span trace.Span, typ, msg string) string {
	span.SetAttributes(attribute.String("error.type", typ))
	if !i.includeErr {
		msg = ""
	}
	span.SetStatus(codes.Error, msg)
	return typ
}
func (i *instrumentation) fail(ctx context.Context, span trace.Span, err error, transport string, attempt bool) string {
	if isCallerCancellation(ctx, err) {
		span.AddEvent(transport + ".aborted")
		return ""
	}
	typ := i.setSpanError(span, errorType(err), wire.RedactText(err.Error(), i.sensitiveQueryKeys))
	if attempt {
		if span.AddEvent("exception", trace.WithAttributes(i.exceptionAttributes(err)...)); transport != "http" {
			span.AddEvent(transport + ".error")
		}
	}
	return typ
}
func (i *instrumentation) status(span trace.Span, status int) string {
	if status > 0 {
		span.SetAttributes(attribute.Int("http.response.status_code", status))
	}
	if status < 400 {
		return ""
	}
	return i.setSpanError(span, strconv.Itoa(status), http.StatusText(status))
}
func (i *instrumentation) middleware(next http.RoundTripper) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		ctx := req.Context()
		info, _ := defgo.CallInfoFromContext(ctx)
		kind := cmp.Or(info.Kind, "http")
		info.Method = cmp.Or(info.Method, req.Method)
		if info.Path == "" && req.URL != nil {
			info.Path = req.URL.Path
		}
		if !((kind == "http" && i.http) || (kind == "sse" && i.sse) || (kind == "ws" && i.ws)) {
			return next.RoundTrip(req)
		}
		opID, name := operationID(info.Meta), operationName(info)
		attrs := append(metaAttributes(info.Meta, info.CorrelationID, i.sensitiveQueryKeys), attribute.String("defgo.operation.name", name))
		if opID != "" {
			attrs = append(attrs, attribute.String("defgo.operation.id", opID))
		}
		start := time.Now()
		opCtx, span := i.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
		defer span.End()
		resp, err := next.RoundTrip(req.Clone(opCtx))
		var (
			typ   string
			extra []attribute.KeyValue
		)
		if err != nil {
			transport := kind
			if kind == "ws" {
				transport = "websocket"
			}
			if typ = i.fail(ctx, span, err, transport, false); typ != "" {
				extra = i.exceptionAttributes(err)
			}
		} else if resp != nil && resp.StatusCode >= 400 {
			typ = i.status(span, resp.StatusCode)
		}
		if typ != "" {
			i.emitOperationLog(opCtx, attrs, typ, extra...)
		}
		recordDuration(opCtx, i.metrics.operation, start, []attribute.KeyValue{attribute.String("defgo.operation.name", name)}, typ)
		return resp, err
	})
}
func (i *instrumentation) startAttempt(ctx context.Context, name, method string, target resolvedTarget, headers http.Header, meta map[string]any, attempt int, correlation string) (context.Context, trace.Span) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = i.propagator.Extract(ctx, propagation.HeaderCarrier(headers))
	}
	normalized := normalizedMethod(method)
	attrs := append(append(target.attributes(), metaAttributes(meta, correlation, i.sensitiveQueryKeys)...), attribute.String("http.request.method", normalized))
	if method != normalized {
		attrs = append(attrs, attribute.String("http.request.method_original", method))
	}
	if attempt > 0 {
		attrs = append(attrs, attribute.Int("defgo.attempt", attempt))
	}
	return i.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
}
func (i *instrumentation) inject(ctx context.Context, headers *http.Header) {
	if *headers == nil {
		*headers = make(http.Header)
	}
	i.propagator.Inject(ctx, propagation.HeaderCarrier(*headers))
}
func (i *instrumentation) attemptMiddleware(next http.RoundTripper) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		info, _ := defgo.CallInfoFromContext(req.Context())
		kind := cmp.Or(info.Kind, "http")
		if kind == "ws" || (kind == "sse" && !i.sse) || (kind != "sse" && !i.http) {
			return next.RoundTrip(req)
		}
		return i.attempt(req, info, next, kind == "sse")
	})
}
func (i *instrumentation) attempt(req *http.Request, info defgo.CallInfo, next http.RoundTripper, sse bool) (*http.Response, error) {
	ctx, target, method, name := req.Context(), targetFromURL(req.URL, i.sensitiveQueryKeys), req.Method, normalizedMethod(req.Method)
	if sse {
		name, method = "SSE", cmp.Or(method, http.MethodGet)
	} else if name == "_OTHER" {
		name = "HTTP"
	}
	start, endSpan := time.Now(), true
	spanCtx, span := i.startAttempt(ctx, name, method, target, req.Header, info.Meta, info.Attempt, info.CorrelationID)
	defer func() {
		if endSpan {
			span.End()
		}
	}()
	if lastID := req.Header.Get("Last-Event-ID"); sse && lastID != "" {
		span.SetAttributes(attribute.String("defgo.sse.last_event_id", lastID))
	}
	outReq := req.Clone(spanCtx)
	i.inject(spanCtx, &outReq.Header)
	resp, err := next.RoundTrip(outReq)
	status := 0
	if resp != nil {
		if resp.Request != nil {
			if updated := i.responseTarget(target, resp.Request.URL, false); updated != target {
				target = updated
				span.SetAttributes(target.attributes()...)
			}
		}
		status = resp.StatusCode
	}
	transport, hist := "http", i.metrics.http
	if sse {
		transport, hist = "sse", i.metrics.sseConnect
	}
	var typ string
	if err != nil {
		typ = i.fail(ctx, span, err, transport, true)
	} else {
		typ = i.status(span, status)
	}
	serverAttrs := target.serverAttributes()
	attrs := append(serverAttrs, attribute.String("http.request.method", normalizedMethod(method)))
	if status > 0 {
		attrs = append(attrs, attribute.Int("http.response.status_code", status))
	}
	recordDuration(spanCtx, hist, start, attrs, typ)
	if !sse || err != nil || resp == nil || status >= 400 {
		return resp, err
	}
	if span.AddEvent("sse.connected"); resp.Body != nil {
		// Do not mutate the transport's response object when transferring body ownership.
		copyResp := *resp
		i.metrics.sseActive.Add(spanCtx, 1, metric.WithAttributes(serverAttrs...))
		copyResp.Body = &sseBody{ReadCloser: resp.Body, ctx: spanCtx, span: span, ins: i, started: time.Now(), attrs: serverAttrs}
		resp, endSpan = &copyResp, false
	}
	return resp, nil
}

type (
	sseBody struct {
		io.ReadCloser
		ctx                   context.Context
		span                  trace.Span
		ins                   *instrumentation
		started               time.Time
		attrs                 []attribute.KeyValue
		finishOnce, closeOnce sync.Once
		closeErr              error
	}
	queryCarrier url.Values
)

func (b *sseBody) finish(err error) {
	b.finishOnce.Do(func() {
		typ := ""
		if err == nil {
			b.span.AddEvent("sse.closed")
		} else {
			typ = b.ins.fail(b.ctx, b.span, err, "sse", true)
		}
		recordDuration(b.ctx, b.ins.metrics.sseConnection, b.started, b.attrs, typ)
		b.ins.metrics.sseActive.Add(b.ctx, -1, metric.WithAttributes(b.attrs...))
		b.span.End()
	})
}
func (b *sseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		endErr := err
		if errors.Is(err, io.EOF) {
			endErr = b.ctx.Err()
		}
		b.finish(endErr)
	}
	return n, err
}
func (b *sseBody) Close() error {
	b.closeOnce.Do(func() {
		ctxErr := b.ctx.Err()
		b.closeErr = b.ReadCloser.Close()
		b.finish(cmp.Or(ctxErr, b.closeErr))
	})
	return b.closeErr
}
func (q queryCarrier) Get(key string) string { return url.Values(q).Get(key) }
func (q queryCarrier) Set(key, value string) { url.Values(q).Set(key, value) }
func (q queryCarrier) Keys() []string        { return slices.Collect(maps.Keys(q)) }
func (i *instrumentation) wsDialer(next ws.Dialer) ws.Dialer {
	return ws.DialerFunc(func(ctx context.Context, targetURL string, opts ws.DialOptions) (ws.DialResponse, error) {
		info, _ := defgo.CallInfoFromContext(ctx)
		target, start := targetFromURLString(targetURL, i.sensitiveQueryKeys), time.Now()
		spanCtx, span := i.startAttempt(ctx, "WS", http.MethodGet, target, opts.Headers, info.Meta, info.Attempt, info.CorrelationID)
		defer span.End()
		if len(opts.Subprotocols) > 0 {
			span.SetAttributes(attribute.StringSlice("websocket.subprotocols", opts.Subprotocols))
		}
		outOpts := opts
		outOpts.Headers = opts.Headers.Clone()
		i.inject(spanCtx, &outOpts.Headers)
		outTarget := targetURL
		if i.wsQuery {
			if parsed, err := url.Parse(targetURL); err == nil {
				q := parsed.Query()
				i.propagator.Inject(spanCtx, queryCarrier(q))
				parsed.RawQuery = q.Encode()
				outTarget = parsed.String()
			}
		}
		resp, err := next.Dial(spanCtx, outTarget, outOpts)
		if resp.Subprotocol != "" {
			span.SetAttributes(attribute.String("websocket.subprotocol", resp.Subprotocol))
		}
		typ := ""
		if err != nil {
			typ = i.fail(ctx, span, err, "websocket", true)
		} else {
			span.AddEvent("websocket.connected")
		}
		recordDuration(spanCtx, i.metrics.wsConnect, start, target.serverAttributes(), typ)
		return resp, err
	})
}
