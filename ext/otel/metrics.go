package oteldefgo

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

type metrics struct {
	operation, http, sseConnect, sseConnection, wsConnect metric.Float64Histogram
	sseActive                                             metric.Int64UpDownCounter
}

func newMetrics(m metric.Meter) metrics {
	histogram := func(name string) metric.Float64Histogram {
		h, err := m.Float64Histogram(name, metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(durationBuckets...))
		if err != nil {
			otel.Handle(err)
		}
		if h == nil {
			h, _ = noop.NewMeterProvider().Meter(instrumentationName).Float64Histogram(name)
		}
		return h
	}
	active, err := m.Int64UpDownCounter("defgo.client.sse.active_streams", metric.WithUnit("{stream}"))
	if err != nil {
		otel.Handle(err)
	}
	if active == nil {
		active, _ = noop.NewMeterProvider().Meter(instrumentationName).Int64UpDownCounter("defgo.client.sse.active_streams")
	}
	return metrics{
		operation: histogram("defgo.client.operation.duration"), http: histogram("http.client.request.duration"),
		sseConnect: histogram("defgo.client.sse.connect.duration"), sseConnection: histogram("defgo.client.sse.connection.duration"),
		wsConnect: histogram("defgo.client.websocket.connect.duration"), sseActive: active,
	}
}

func recordDuration(ctx context.Context, h metric.Float64Histogram, start time.Time, attrs []attribute.KeyValue, errType string) {
	if errType != "" {
		attrs = append(attrs, attribute.String("error.type", errType))
	}
	h.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}

func (t resolvedTarget) serverAttributes() []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("server.address", t.serverAddress), attribute.Int("server.port", t.serverPort)}
}
func (t resolvedTarget) attributes() []attribute.KeyValue {
	return append(t.serverAttributes(), attribute.String("url.full", t.urlFull))
}
