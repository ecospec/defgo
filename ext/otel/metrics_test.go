package oteldefgo

import (
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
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
