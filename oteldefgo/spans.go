package oteldefgo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/defjs/defgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type instrumentation struct {
	config
	metrics metrics
}

func normalizedMethod(method string) string {
	switch m := strings.ToUpper(method); m {
	case "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH":
		return m
	default:
		return "_OTHER"
	}
}

func operationName(info defgo.OperationInfo) string {
	name := "HTTP"
	switch info.Kind {
	case defgo.OperationHTTP:
		if m := normalizedMethod(info.Method); m != "_OTHER" {
			name = m
		}
	case defgo.OperationSSE:
		name = "SSE"
	case defgo.OperationWS:
		name = "WS"
	}
	if info.Path != "" {
		name += " " + info.Path
	}
	return name
}

func metaValue(value any) attribute.Value {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Bool:
		return attribute.BoolValue(v.Bool())
	case reflect.String:
		return attribute.StringValue(v.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return attribute.Int64Value(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if v.Uint() <= math.MaxInt64 {
			return attribute.Int64Value(int64(v.Uint()))
		}
	case reflect.Float32, reflect.Float64:
		return attribute.Float64Value(v.Float())
	case reflect.Slice, reflect.Array:
		switch v.Type().Elem().Kind() {
		case reflect.Bool:
			values := make([]bool, v.Len())
			for j := range values {
				values[j] = v.Index(j).Bool()
			}
			return attribute.BoolSliceValue(values)
		case reflect.String:
			values := make([]string, v.Len())
			for j := range values {
				values[j] = v.Index(j).String()
			}
			return attribute.StringSliceValue(values)
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			values := make([]int64, v.Len())
			for j := range values {
				values[j] = v.Index(j).Int()
			}
			return attribute.Int64SliceValue(values)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			values := make([]int64, v.Len())
			for j := range values {
				n := v.Index(j).Uint()
				if n > math.MaxInt64 {
					return attribute.StringValue(fmt.Sprint(value))
				}
				values[j] = int64(n)
			}
			return attribute.Int64SliceValue(values)
		case reflect.Float32, reflect.Float64:
			values := make([]float64, v.Len())
			for j := range values {
				values[j] = v.Index(j).Float()
			}
			return attribute.Float64SliceValue(values)
		}
	}
	return attribute.StringValue(fmt.Sprint(value))
}

func metaAttributes(meta map[string]any, correlation string) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, len(meta)+1)
	for key, value := range meta {
		if value == nil {
			continue
		}
		v := reflect.ValueOf(value)
		switch v.Kind() {
		case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
			if v.IsNil() {
				continue
			}
		}
		attrs = append(attrs, attribute.KeyValue{Key: attribute.Key("defgo.meta." + key), Value: metaValue(value)})
	}
	if correlation != "" {
		attrs = append(attrs, attribute.String("defgo.correlation_id", correlation))
	}
	return attrs
}

func isCallerCancellation(_ context.Context, err error) bool {
	return defgo.CodeOf(err) == defgo.FaultNetAborted || (errors.Is(err, context.Canceled) && defgo.CodeOf(err) != defgo.FaultNetTimeout && !errors.Is(err, context.DeadlineExceeded))
}
func errorType(err error) string {
	if code := defgo.CodeOf(err); code != "" {
		return string(code)
	}
	return fmt.Sprintf("%T", err)
}
func transportName(kind defgo.OperationKind) string {
	if kind == defgo.OperationWS {
		return "websocket"
	}
	return string(kind)
}
func (i *instrumentation) exceptionAttributes(err error) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String("exception.type", fmt.Sprintf("%T", err))}
	if i.includeErrorDiagnostics {
		attrs = append(attrs, attribute.String("exception.message", err.Error()), attribute.String("exception.stacktrace", string(debug.Stack())))
	}
	return attrs
}
func (i *instrumentation) fail(ctx context.Context, span trace.Span, err error, transport string) string {
	if isCallerCancellation(ctx, err) {
		span.AddEvent(transport + ".aborted")
		return ""
	}
	typ := errorType(err)
	span.SetAttributes(attribute.String("error.type", typ))
	description := ""
	if i.includeErrorDiagnostics {
		description = err.Error()
	}
	span.SetStatus(codes.Error, description)
	span.AddEvent("exception", trace.WithAttributes(i.exceptionAttributes(err)...))
	return typ
}
func (i *instrumentation) status(span trace.Span, status int) string {
	if status > 0 {
		span.SetAttributes(attribute.Int("http.response.status_code", status))
	}
	if status < 400 {
		return ""
	}
	typ := strconv.Itoa(status)
	span.SetAttributes(attribute.String("error.type", typ))
	description := ""
	if i.includeErrorDiagnostics {
		description = http.StatusText(status)
	}
	span.SetStatus(codes.Error, description)
	return typ
}

func (i *instrumentation) operation(ctx context.Context, info defgo.OperationInfo, next func(context.Context) error) error {
	enabled := (info.Kind == defgo.OperationHTTP && i.httpEnabled) || (info.Kind == defgo.OperationSSE && i.sseEnabled) || (info.Kind == defgo.OperationWS && i.wsEnabled)
	if !enabled {
		return next(ctx)
	}
	name := operationName(info)
	attrs := append(metaAttributes(info.Meta, info.CorrelationID), attribute.String("defgo.operation.name", name))
	if info.Name != "" {
		attrs = append(attrs, attribute.String("defgo.operation.id", info.Name))
	}
	start := time.Now()
	_, span := i.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
	defer span.End()
	opCtx := trace.ContextWithSpan(ctx, span)
	err := next(opCtx)
	typ := ""
	if err != nil {
		if isCallerCancellation(ctx, err) {
			span.AddEvent(transportName(info.Kind) + ".aborted")
		} else {
			typ = errorType(err)
			span.SetAttributes(attribute.String("error.type", typ))
			description := ""
			if i.includeErrorDiagnostics {
				description = err.Error()
			}
			span.SetStatus(codes.Error, description)
			if i.logger != nil {
				var record otellog.Record
				record.SetTimestamp(time.Now())
				record.SetSeverity(otellog.SeverityWarn)
				record.SetSeverityText("WARN")
				record.SetEventName("defgo.client.operation.exception")
				record.SetBody(attribute.StringValue("defgo.client.operation.exception"))
				record.AddAttributes(attrs...)
				record.AddAttributes(attribute.String("error.type", typ))
				record.AddAttributes(i.exceptionAttributes(err)...)
				i.logger.Emit(opCtx, record)
			}
		}
	}
	recordDuration(opCtx, i.metrics.operation, start, []attribute.KeyValue{attribute.String("defgo.operation.name", name)}, typ)
	return err
}

func (i *instrumentation) startAttempt(ctx context.Context, name, method string, target resolvedTarget, headers http.Header, meta map[string]any, attempt int, correlation string) (context.Context, trace.Span) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = i.propagator.Extract(ctx, propagation.HeaderCarrier(headers))
	}
	attrs := append(target.attributes(), metaAttributes(meta, correlation)...)
	normalized := normalizedMethod(method)
	attrs = append(attrs, attribute.String("http.request.method", normalized))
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

func (i *instrumentation) http(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
	target := resolveTargetURL(req.BaseEndpoint, req.Path, req.Query, false, i.sensitiveQueryKeys)
	method := normalizedMethod(req.Method)
	name := method
	if name == "_OTHER" {
		name = "HTTP"
	}
	start := time.Now()
	spanCtx, span := i.startAttempt(ctx, name, req.Method, target, req.Headers, req.Meta, req.Attempt, req.CorrelationID)
	defer span.End()
	outReq := req.Clone()
	i.inject(spanCtx, &outReq.Headers)
	resp, err := next(spanCtx, outReq)
	status := 0
	if resp != nil {
		target = i.responseTarget(target, resp.URL, resp.Endpoint, req.Path, req.Query, false)
		span.SetAttributes(target.attributes()...)
		status = resp.Status
		if status > 0 {
			span.SetAttributes(attribute.Int("http.response.status_code", status))
		}
	}
	typ := ""
	if err != nil {
		typ = i.fail(ctx, span, err, "http")
	} else {
		typ = i.status(span, status)
	}
	attrs := append(target.serverAttributes(), attribute.String("http.request.method", method))
	if status > 0 {
		attrs = append(attrs, attribute.Int("http.response.status_code", status))
	}
	recordDuration(spanCtx, i.metrics.http, start, attrs, typ)
	return resp, err
}

func (i *instrumentation) sse(ctx context.Context, req *defgo.SSERequest, next defgo.SSENext) (*defgo.SSEOpenInfo, error) {
	target := resolveTargetURL(req.BaseEndpoint, req.Path, req.Query, false, i.sensitiveQueryKeys)
	method := req.Method
	if method == "" {
		method = "GET"
	}
	start := time.Now()
	spanCtx, span := i.startAttempt(ctx, "SSE", method, target, req.Headers, req.Meta, req.Attempt, req.CorrelationID)
	transferred := false
	defer func() {
		if !transferred {
			span.End()
		}
	}()
	if req.LastEventID != "" {
		span.SetAttributes(attribute.String("defgo.sse.last_event_id", req.LastEventID))
	}
	outReq := req.Clone()
	i.inject(spanCtx, &outReq.Headers)
	info, err := next(spanCtx, outReq)
	status := 0
	if info != nil {
		target = i.responseTarget(target, info.URL, info.Endpoint, req.Path, req.Query, false)
		span.SetAttributes(target.attributes()...)
		status = info.Status
		if status > 0 {
			span.SetAttributes(attribute.Int("http.response.status_code", status))
		}
	}
	attrs := append(target.serverAttributes(), attribute.String("http.request.method", normalizedMethod(method)))
	if status > 0 {
		attrs = append(attrs, attribute.Int("http.response.status_code", status))
	}
	typ := ""
	if err != nil {
		typ = i.fail(ctx, span, err, "sse")
		if typ != "" {
			span.AddEvent("sse.error")
		}
	} else {
		typ = i.status(span, status)
	}
	recordDuration(spanCtx, i.metrics.sseConnect, start, attrs, typ)
	if err != nil || info == nil || status >= 400 {
		return info, err
	}
	span.AddEvent("sse.connected")
	if info.Body != nil {
		// Do not mutate the transport's response object when transferring body ownership.
		copyInfo := *info
		i.metrics.sseActive.Add(spanCtx, 1, metric.WithAttributes(target.serverAttributes()...))
		copyInfo.Body = &sseBody{ReadCloser: info.Body, ctx: spanCtx, span: span, instrumentation: i, started: time.Now(), attrs: target.serverAttributes()}
		info = &copyInfo
		transferred = true
	}
	return info, nil
}

type sseBody struct {
	io.ReadCloser
	ctx                   context.Context
	span                  trace.Span
	instrumentation       *instrumentation
	started               time.Time
	attrs                 []attribute.KeyValue
	finishOnce, closeOnce sync.Once
	closeErr              error
}

func (b *sseBody) finish(err error) {
	b.finishOnce.Do(func() {
		typ := ""
		if err == nil {
			b.span.AddEvent("sse.closed")
		} else {
			typ = b.instrumentation.fail(b.ctx, b.span, err, "sse")
			if typ != "" {
				b.span.AddEvent("sse.error")
			}
		}
		recordDuration(b.ctx, b.instrumentation.metrics.sseConnection, b.started, b.attrs, typ)
		b.instrumentation.metrics.sseActive.Add(b.ctx, -1, metric.WithAttributes(b.attrs...))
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
		contextErr := b.ctx.Err()
		b.closeErr = b.ReadCloser.Close()
		if contextErr != nil {
			b.finish(contextErr)
		} else {
			b.finish(b.closeErr)
		}
	})
	return b.closeErr
}

type queryCarrier url.Values

func (q queryCarrier) Get(key string) string { return url.Values(q).Get(key) }
func (q queryCarrier) Set(key, value string) { url.Values(q).Set(key, value) }
func (q queryCarrier) Keys() []string {
	keys := make([]string, 0, len(q))
	for key := range q {
		keys = append(keys, key)
	}
	return keys
}

func (i *instrumentation) ws(ctx context.Context, req *defgo.WSRequest, next defgo.WSNext) (*defgo.WSConnectionInfo, error) {
	target := resolveTargetURL(req.BaseEndpoint, req.Path, req.Query, true, i.sensitiveQueryKeys)
	start := time.Now()
	spanCtx, span := i.startAttempt(ctx, "WS", "GET", target, req.Headers, req.Meta, req.Attempt, req.CorrelationID)
	defer span.End()
	if len(req.Subprotocols) > 0 {
		span.SetAttributes(attribute.StringSlice("websocket.subprotocols", req.Subprotocols))
	}
	outReq := req.Clone()
	i.inject(spanCtx, &outReq.Headers)
	if i.wsQueryPropagation {
		if outReq.Query == nil {
			outReq.Query = make(url.Values)
		}
		i.propagator.Inject(spanCtx, queryCarrier(outReq.Query))
	}
	info, err := next(spanCtx, outReq)
	if info != nil {
		target = i.responseTarget(target, info.URL, info.Endpoint, req.Path, req.Query, true)
		span.SetAttributes(target.attributes()...)
		if info.Subprotocol != "" {
			span.SetAttributes(attribute.String("websocket.subprotocol", info.Subprotocol))
		}
	}
	typ := ""
	if err != nil {
		typ = i.fail(ctx, span, err, "websocket")
		if typ != "" {
			span.AddEvent("websocket.error")
		}
	} else {
		span.AddEvent("websocket.connected")
	}
	recordDuration(spanCtx, i.metrics.wsConnect, start, target.serverAttributes(), typ)
	return info, err
}
