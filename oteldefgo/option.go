// Package oteldefgo instruments defgo operations and individual transport attempts.
package oteldefgo

import (
	"slices"

	"github.com/defjs/defgo"
	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/defjs/defgo/oteldefgo"

type Option func(*config)

type config struct {
	tracerProvider                                         trace.TracerProvider
	tracer                                                 trace.Tracer
	meterProvider                                          metric.MeterProvider
	meter                                                  metric.Meter
	loggerProvider                                         otellog.LoggerProvider
	logger                                                 otellog.Logger
	propagator                                             propagation.TextMapPropagator
	includeErrorDiagnostics                                bool
	sensitiveQueryKeys                                     []string
	httpEnabled, sseEnabled, wsEnabled, wsQueryPropagation bool
	version                                                string
}

// WithOpenTelemetry returns operation and per-attempt interceptors, in that order.
// Providers remain caller-owned; this package never shuts them down.
func WithOpenTelemetry(opts ...Option) []defgo.Interceptor {
	c := config{httpEnabled: true, sseEnabled: true, wsEnabled: true,
		propagator: propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})}
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	if c.tracer == nil {
		if c.tracerProvider == nil {
			c.tracerProvider = otel.GetTracerProvider()
		}
		c.tracer = c.tracerProvider.Tracer(instrumentationName, trace.WithInstrumentationVersion(c.version))
	}
	if c.meter == nil {
		if c.meterProvider == nil {
			c.meterProvider = otel.GetMeterProvider()
		}
		c.meter = c.meterProvider.Meter(instrumentationName, metric.WithInstrumentationVersion(c.version))
	}
	if c.logger == nil && c.loggerProvider != nil {
		c.logger = c.loggerProvider.Logger(instrumentationName, otellog.WithInstrumentationVersion(c.version))
	}
	if !c.httpEnabled && !c.sseEnabled && !c.wsEnabled {
		return nil
	}
	i := instrumentation{config: c, metrics: newMetrics(c.meter)}
	result := []defgo.Interceptor{defgo.OperationInterceptor(i.operation)}
	if c.httpEnabled {
		result = append(result, defgo.HTTPInterceptor(i.http))
	}
	if c.sseEnabled {
		result = append(result, defgo.SSEInterceptor(i.sse))
	}
	if c.wsEnabled {
		result = append(result, defgo.WSInterceptor(i.ws))
	}
	return result
}

func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(c *config) { c.tracerProvider = tp }
}
func WithTracer(t trace.Tracer) Option { return func(c *config) { c.tracer = t } }
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(c *config) { c.meterProvider = mp }
}
func WithMeter(m metric.Meter) Option { return func(c *config) { c.meter = m } }
func WithLoggerProvider(lp otellog.LoggerProvider) Option {
	return func(c *config) { c.loggerProvider = lp }
}
func WithLogger(l otellog.Logger) Option { return func(c *config) { c.logger = l } }
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(c *config) {
		if p != nil {
			c.propagator = p
		}
	}
}
func WithIncludeErrorDiagnostics(include bool) Option {
	return func(c *config) { c.includeErrorDiagnostics = include }
}
func WithSensitiveQueryKeys(keys ...string) Option {
	keys = slices.Clone(keys)
	return func(c *config) { c.sensitiveQueryKeys = append(c.sensitiveQueryKeys, keys...) }
}
func WithHTTPEnabled(enabled bool) Option { return func(c *config) { c.httpEnabled = enabled } }
func WithSSEEnabled(enabled bool) Option  { return func(c *config) { c.sseEnabled = enabled } }
func WithWSEnabled(enabled bool) Option   { return func(c *config) { c.wsEnabled = enabled } }
func WithWSQueryPropagation(enabled bool) Option {
	return func(c *config) { c.wsQueryPropagation = enabled }
}
func WithInstrumentationVersion(version string) Option {
	return func(c *config) { c.version = version }
}
