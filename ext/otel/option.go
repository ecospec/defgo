package oteldefgo

import (
	"slices"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/ws"
	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/ecospec/defgo/ext/otel"

// Option configures OpenTelemetry instrumentation behavior.
type Option func(*config)

type config struct {
	tracerProvider          trace.TracerProvider
	tracer                  trace.Tracer
	meterProvider           metric.MeterProvider
	meter                   metric.Meter
	loggerProvider          otellog.LoggerProvider
	logger                  otellog.Logger
	propagator              propagation.TextMapPropagator
	includeErrorDiagnostics bool
	sensitiveQueryKeys      []string
	httpEnabled             bool
	sseEnabled              bool
	wsEnabled               bool
	wsQueryPropagation      bool
	version                 string
}

func buildConfig(opts ...Option) (config, bool) {
	c := config{
		httpEnabled: true,
		sseEnabled:  true,
		wsEnabled:   true,
		propagator:  propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	if !c.httpEnabled && !c.sseEnabled && !c.wsEnabled {
		return c, false
	}
	if c.tracerProvider == nil {
		c.tracerProvider = otel.GetTracerProvider()
	}
	c.tracer = c.tracerProvider.Tracer(instrumentationName, trace.WithInstrumentationVersion(c.version))
	if c.meterProvider == nil {
		c.meterProvider = otel.GetMeterProvider()
	}
	c.meter = c.meterProvider.Meter(instrumentationName, metric.WithInstrumentationVersion(c.version))
	if c.loggerProvider != nil {
		c.logger = c.loggerProvider.Logger(instrumentationName, otellog.WithInstrumentationVersion(c.version))
	}
	return c, true
}

// WithOpenTelemetry configures both the outer logical operation middleware and
// the inner per-attempt middleware on a defgo.Client.
// Providers remain caller-owned; this package never shuts them down.
func WithOpenTelemetry(opts ...Option) defgo.ClientOption {
	c, enabled := buildConfig(opts...)
	if !enabled {
		return func(*defgo.Client) {}
	}
	i := &instrumentation{config: c, metrics: newMetrics(c.meter)}
	return func(client *defgo.Client) {
		defgo.WithMiddleware(i.middleware)(client)
		defgo.WithAttemptMiddleware(i.attemptMiddleware)(client)
	}
}

// Middleware returns an outer logical-operation defgo.Middleware that starts
// root operation spans and records logical operation duration and error logs.
func Middleware(opts ...Option) defgo.Middleware {
	c, enabled := buildConfig(opts...)
	if !enabled {
		return passThroughHTTP
	}
	i := &instrumentation{config: c, metrics: newMetrics(c.meter)}
	return i.middleware
}

// AttemptMiddleware returns an inner per-attempt defgo.Middleware covering HTTP
// and SSE attempts, W3C header propagation, and SSE body lifecycle spans.
func AttemptMiddleware(opts ...Option) defgo.Middleware {
	c, enabled := buildConfig(opts...)
	if !enabled {
		return passThroughHTTP
	}
	i := &instrumentation{config: c, metrics: newMetrics(c.meter)}
	return i.attemptMiddleware
}

// WSDialerMiddleware returns a ws.DialerMiddleware instrumenting WebSocket
// dial attempts and propagating trace context in headers and optionally query parameters.
func WSDialerMiddleware(opts ...Option) ws.DialerMiddleware {
	c, enabled := buildConfig(opts...)
	if !enabled || !c.wsEnabled {
		return passThroughWS
	}
	i := &instrumentation{config: c, metrics: newMetrics(c.meter)}
	return i.wsDialer
}

func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(c *config) { c.tracerProvider = tp }
}
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(c *config) { c.meterProvider = mp }
}
func WithLoggerProvider(lp otellog.LoggerProvider) Option {
	return func(c *config) { c.loggerProvider = lp }
}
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
