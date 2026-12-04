package oteldefgo_test

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/ecospec/defgo"
	defgootel "github.com/ecospec/defgo/ext/otel"
)

// S27 (ext/otel): Sensitive query, camelCase, nested URL, WithMeta & error redaction + WithCancelCause classification.
// Citations:
// - open-telemetry/opentelemetry-go-contrib#6987 (https://github.com/open-telemetry/opentelemetry-go-contrib/issues/6987)
// - open-telemetry/opentelemetry-go-contrib#3179 (https://github.com/open-telemetry/opentelemetry-go-contrib/issues/3179)
// - open-telemetry/opentelemetry-go-contrib#4542 (https://github.com/open-telemetry/opentelemetry-go-contrib/issues/4542)
func TestS27OTelRedactionAndCancelCause(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))

	c := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgootel.WithOpenTelemetry(
			defgootel.WithTracerProvider(tp),
			defgootel.WithIncludeErrorDiagnostics(true),
			defgootel.WithSensitiveQueryKeys("custom_secret"),
		),
		defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/abort" {
				<-req.Context().Done()
				return nil, context.Cause(req.Context())
			}
			return nil, &url.Error{
				Op:  "Get",
				URL: "https://svc:s3cr3t@api.example.com/fail?accessToken=tokA&custom_secret=cs1",
				Err: errors.New("upstream https://u:p@hop.test/?cookie=ckA unreachable"),
			}
		})),
	)

	type failIn struct {
		Redirect string `query:"redirect"`
	}
	failOp := defgo.GET[failIn, struct{}]("/fail", defgo.WithMeta(map[string]any{
		"name":      "FetchFail",
		"apiSecret": "metaSecretVal",
	}))
	_, err := failOp.Do(context.Background(), c, failIn{
		Redirect: "https://user1:pass1@cb.example.com/?refreshToken=rtA",
	})
	if err == nil {
		t.Fatal("expected transport error")
	}

	abortCause := errors.New("caller aborted operation")
	abortCtx, cancel := context.WithCancelCause(context.Background())
	cancel(abortCause)
	abortOp := defgo.GET[struct{}, struct{}]("/abort")
	if _, err := abortOp.Do(abortCtx, c, struct{}{}); !errors.Is(err, abortCause) {
		t.Fatalf("expected abortCause, got %v", err)
	}

	var sawErrorSpan, sawAbortedSpan bool
	for _, sp := range sr.Ended() {
		if strings.Contains(sp.Name(), "/abort") {
			if sp.Status().Code == codes.Error {
				t.Fatalf("WithCancelCause recorded as Error span: %+v", sp.Status())
			}
			for _, ev := range sp.Events() {
				if ev.Name == "http.aborted" {
					sawAbortedSpan = true
				}
			}
		}
		if strings.Contains(sp.Name(), "/fail") || sp.Name() == "FetchFail" {
			sawErrorSpan = true
			dump := sp.Status().Description
			for _, a := range sp.Attributes() {
				dump += " " + string(a.Key) + "=" + a.Value.Emit()
			}
			for _, ev := range sp.Events() {
				for _, a := range ev.Attributes {
					dump += " " + string(a.Key) + "=" + a.Value.Emit()
				}
			}
			for _, secret := range []string{"s3cr3t", "tokA", "cs1", "u:p", "ckA", "metaSecretVal", "user1", "pass1", "rtA"} {
				if strings.Contains(dump, secret) {
					t.Fatalf("secret %q leaked into span %q: %s", secret, sp.Name(), dump)
				}
			}
			_ = attribute.Key("url.full")
		}
	}
	if !sawErrorSpan || !sawAbortedSpan {
		t.Fatalf("missing expected spans: err=%v abort=%v", sawErrorSpan, sawAbortedSpan)
	}
}
