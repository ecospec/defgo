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

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/ws"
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

func passThroughHTTP(next http.RoundTripper) http.RoundTripper { return next }
func passThroughWS(next ws.Dialer) ws.Dialer                   { return next }

func normalizedMethod(method string) string {
	switch m := strings.ToUpper(method); m {
	case "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH":
		return m
	default:
		return "_OTHER"
	}
}

func kindOrDefault(kind string) string {
	if kind == "" {
		return "http"
	}
	return kind
}

func operationID(meta map[string]any) string {
	for _, key := range []string{"operationId", "name"} {
		if id, ok := meta[key].(string); ok && id != "" {
			return id
		}
	}
	return ""
}

func operationName(info defgo.CallInfo) string {
	if id := operationID(info.Meta); id != "" {
		return id
	}
	name := "HTTP"
	switch kindOrDefault(info.Kind) {
	case "http":
		if m := normalizedMethod(info.Method); m != "_OTHER" {
			name = m
		}
	case "sse":
		name = "SSE"
	case "ws":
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
	var attrs []attribute.KeyValue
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

func isCallerCancellation(ctx context.Context, err error) bool {
	return errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(ctx.Err(), context.DeadlineExceeded)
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

func transportName(kind string) string {
	if kind == "ws" {
		return "websocket"
	}
	return kind
}

func (i *instrumentation) exceptionAttributes(err error) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String("exception.type", fmt.Sprintf("%T", err))}
	if i.includeErrorDiagnostics {
		attrs = append(attrs, attribute.String("exception.message", err.Error()), attribute.String("exception.stacktrace", string(debug.Stack())))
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

func (i *instrumentation) kindEnabled(kind string) bool {
	switch kind {
	case "http":
		return i.httpEnabled
	case "sse":
		return i.sseEnabled
	case "ws":
		return i.wsEnabled
	default:
		return false
	}
}

func (i *instrumentation) middleware(next http.RoundTripper) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		ctx := req.Context()
		info, _ := defgo.CallInfoFromContext(ctx)
		kind := kindOrDefault(info.Kind)
		if info.Method == "" {
			info.Method = req.Method
		}
		if info.Path == "" && req.URL != nil {
			info.Path = req.URL.Path
		}
		if !i.kindEnabled(kind) {
			return next.RoundTrip(req)
		}
		opID := operationID(info.Meta)
		name := operationName(info)
		attrs := append(metaAttributes(info.Meta, info.CorrelationID), attribute.String("defgo.operation.name", name))
		if opID != "" {
			attrs = append(attrs, attribute.String("defgo.operation.id", opID))
		}
		start := time.Now()
		_, span := i.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
		defer span.End()
		opCtx := trace.ContextWithSpan(ctx, span)
		resp, err := next.RoundTrip(req.Clone(opCtx))
		typ := ""
		if err != nil {
			if isCallerCancellation(ctx, err) {
				span.AddEvent(transportName(kind) + ".aborted")
			} else {
				typ = errorType(err)
				span.SetAttributes(attribute.String("error.type", typ))
				description := ""
				if i.includeErrorDiagnostics {
					description = err.Error()
				}
				span.SetStatus(codes.Error, description)
				i.emitOperationLog(opCtx, attrs, typ, i.exceptionAttributes(err)...)
			}
		} else if resp != nil && resp.StatusCode >= 400 {
			typ = i.status(span, resp.StatusCode)
			i.emitOperationLog(opCtx, attrs, typ)
		}
		recordDuration(opCtx, i.metrics.operation, start, []attribute.KeyValue{attribute.String("defgo.operation.name", name)}, typ)
		return resp, err
	})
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

func (i *instrumentation) attemptMiddleware(next http.RoundTripper) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		info, _ := defgo.CallInfoFromContext(req.Context())
		switch kindOrDefault(info.Kind) {
		case "sse":
			if !i.sseEnabled {
				return next.RoundTrip(req)
			}
			return i.sseAttempt(req, info, next)
		case "ws":
			return next.RoundTrip(req)
		default:
			if !i.httpEnabled {
				return next.RoundTrip(req)
			}
			return i.httpAttempt(req, info, next)
		}
	})
}

func (i *instrumentation) httpAttempt(req *http.Request, info defgo.CallInfo, next http.RoundTripper) (*http.Response, error) {
	ctx := req.Context()
	target := resolvedTarget{}
	if req.URL != nil {
		target = targetFromURL(req.URL, i.sensitiveQueryKeys)
	}
	method := normalizedMethod(req.Method)
	name := method
	if name == "_OTHER" {
		name = "HTTP"
	}
	start := time.Now()
	spanCtx, span := i.startAttempt(ctx, name, req.Method, target, req.Header, info.Meta, info.Attempt, info.CorrelationID)
	defer span.End()
	outReq := req.Clone(spanCtx)
	i.inject(spanCtx, &outReq.Header)
	resp, err := next.RoundTrip(outReq)
	status := 0
	if resp != nil {
		if resp.Request != nil {
			target = i.responseTarget(target, resp.Request.URL, false)
		}
		span.SetAttributes(target.attributes()...)
		status = resp.StatusCode
	}
	var typ string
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

func (i *instrumentation) sseAttempt(req *http.Request, info defgo.CallInfo, next http.RoundTripper) (*http.Response, error) {
	ctx := req.Context()
	target := resolvedTarget{}
	if req.URL != nil {
		target = targetFromURL(req.URL, i.sensitiveQueryKeys)
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	start := time.Now()
	spanCtx, span := i.startAttempt(ctx, "SSE", method, target, req.Header, info.Meta, info.Attempt, info.CorrelationID)
	transferred := false
	defer func() {
		if !transferred {
			span.End()
		}
	}()
	if lastID := req.Header.Get("Last-Event-ID"); lastID != "" {
		span.SetAttributes(attribute.String("defgo.sse.last_event_id", lastID))
	}
	outReq := req.Clone(spanCtx)
	i.inject(spanCtx, &outReq.Header)
	resp, err := next.RoundTrip(outReq)
	status := 0
	if resp != nil {
		if resp.Request != nil {
			target = i.responseTarget(target, resp.Request.URL, false)
		}
		span.SetAttributes(target.attributes()...)
		status = resp.StatusCode
	}
	attrs := append(target.serverAttributes(), attribute.String("http.request.method", normalizedMethod(method)))
	if status > 0 {
		attrs = append(attrs, attribute.Int("http.response.status_code", status))
	}
	var typ string
	if err != nil {
		typ = i.fail(ctx, span, err, "sse")
		if typ != "" {
			span.AddEvent("sse.error")
		}
	} else {
		typ = i.status(span, status)
	}
	recordDuration(spanCtx, i.metrics.sseConnect, start, attrs, typ)
	if err != nil || resp == nil || status >= 400 {
		return resp, err
	}
	span.AddEvent("sse.connected")
	if resp.Body != nil {
		// Do not mutate the transport's response object when transferring body ownership.
		copyResp := *resp
		i.metrics.sseActive.Add(spanCtx, 1, metric.WithAttributes(target.serverAttributes()...))
		copyResp.Body = &sseBody{
			ReadCloser:      resp.Body,
			ctx:             spanCtx,
			span:            span,
			instrumentation: i,
			started:         time.Now(),
			attrs:           target.serverAttributes(),
		}
		resp = &copyResp
		transferred = true
	}
	return resp, nil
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

func (i *instrumentation) wsDialer(next ws.Dialer) ws.Dialer {
	return ws.DialerFunc(func(ctx context.Context, targetURL string, opts ws.DialOptions) (ws.DialResponse, error) {
		info, _ := defgo.CallInfoFromContext(ctx)
		target := targetFromURLString(targetURL, i.sensitiveQueryKeys)
		start := time.Now()
		spanCtx, span := i.startAttempt(ctx, "WS", http.MethodGet, target, opts.Headers, info.Meta, info.Attempt, info.CorrelationID)
		defer span.End()
		if len(opts.Subprotocols) > 0 {
			span.SetAttributes(attribute.StringSlice("websocket.subprotocols", opts.Subprotocols))
		}
		outOpts := opts
		outOpts.Headers = opts.Headers.Clone()
		i.inject(spanCtx, &outOpts.Headers)
		outTarget := targetURL
		if i.wsQueryPropagation {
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
		var typ string
		if err != nil {
			typ = i.fail(ctx, span, err, "websocket")
			if typ != "" {
				span.AddEvent("websocket.error")
			}
		} else {
			span.AddEvent("websocket.connected")
		}
		recordDuration(spanCtx, i.metrics.wsConnect, start, target.serverAttributes(), typ)
		return resp, err
	})
}
