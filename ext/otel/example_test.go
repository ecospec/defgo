package oteldefgo_test

import (
	"context"
	"fmt"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	oteldefgo "github.com/ecospec/defgo/ext/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func ExampleWithOpenTelemetry() {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	client := defgotest.NewClient(defgotest.TextResponse(200, "ok"),
		oteldefgo.WithOpenTelemetry(oteldefgo.WithTracerProvider(provider)))
	op := defgo.GET[struct{}, string]("/feed", defgo.WithMeta(map[string]any{"name": "feed"}))
	out, err := op.Do(context.Background(), client, struct{}{})
	if err != nil {
		panic(err)
	}
	fmt.Println(out)
	for _, span := range recorder.Ended() {
		fmt.Println(span.SpanKind(), span.Name())
	}
	// Output:
	// ok
	// client GET
	// internal feed
}
