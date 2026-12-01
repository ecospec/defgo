package oteldefgo_test

import (
	"context"
	"fmt"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/defgotest"
	"github.com/defjs/defgo/oteldefgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func ExampleWithOpenTelemetry() {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	client := defgotest.NewClient(defgotest.TextResponse(200, "ok"),
		defgo.WithInterceptors(oteldefgo.WithOpenTelemetry(oteldefgo.WithTracerProvider(provider))...))
	op := defgo.GET0[string, string]("feed", defgo.QuerySpec0[string, string]{Path: "/feed"})
	out, err := op.Do(context.Background(), client)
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
	// internal GET /feed
}
