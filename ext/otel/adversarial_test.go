package oteldefgo_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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

func TestAdversarialRT09bOTelRedactionAndCancelCause(t *testing.T) {
	t.Run("sensitive camelCase, credential, nested URL, meta, and error redaction", func(t *testing.T) {
		sr := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgo.WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
				return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
					r2 := req.Clone(req.Context())
					r2.URL.RawQuery += "&passwordHash=phCamel9&rawNext=https://rawU9:rawP9@raw.local/?secret=rawS9"
					return next.RoundTrip(r2)
				})
			}),
			defgootel.WithOpenTelemetry(
				defgootel.WithTracerProvider(tp),
				defgootel.WithIncludeErrorDiagnostics(true),
			),
			defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return nil, &url.Error{
					Op:  "Get",
					URL: "https://secretUser91:secretPass92@backend.local/hook?accessToken=at1&next=https%3A%2F%2Fbob93%3Apw94%40other.local%2F%3FapiKey%3Dak1",
					Err: errors.New("connect failed for /v1/auth?credential=cred1"),
				}
			})),
		)
		type qIn struct {
			AT   string `query:"accessToken"`
			Next string `query:"next"`
		}
		op := defgo.GET[qIn, struct{}]("/hook", defgo.WithMeta(map[string]any{
			"name":         "HookOp",
			"clientSecret": "ms1",
			"cookie":       "ck1",
			"webhookUrl":   "https://secretU2:secretP2@hook.local/cb?refreshToken=rt1",
			"tags":         []string{"https://secretU3:secretP3@tag.local/?sig=sg1"},
		}))
		_, err := op.Do(context.Background(), c, qIn{
			AT:   "qtok95",
			Next: "https://alice96:pw97@next.local/?password_hash=ph98",
		})
		if err == nil {
			t.Fatal("expected error")
		}
		for _, sp := range sr.Ended() {
			dump := sp.Status().Description
			for _, a := range sp.Attributes() {
				dump += " " + string(a.Key) + "=" + a.Value.Emit()
			}
			for _, ev := range sp.Events() {
				for _, a := range ev.Attributes {
					dump += " " + string(a.Key) + "=" + a.Value.Emit()
				}
			}
			for _, leak := range []string{"qtok95", "alice96", "pw97", "ph98", "phCamel9", "rawU9", "rawP9", "rawS9", "ms1", "ck1", "secretU2", "secretP2", "rt1", "secretU3", "secretP3", "sg1", "secretUser91", "secretPass92", "at1", "bob93", "pw94", "ak1", "cred1"} {
				if strings.Contains(dump, leak) {
					t.Fatalf("leaked %q in span %q attributes/events: %s", leak, sp.Name(), dump)
				}
			}
		}
	})

	t.Run("WithCancelCause treated as caller abort not error span", func(t *testing.T) {
		sr := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
		c := defgo.NewClient(
			defgo.WithEndpoints("https://api.example.com"),
			defgootel.WithOpenTelemetry(defgootel.WithTracerProvider(tp)),
			defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				<-req.Context().Done()
				return nil, context.Cause(req.Context())
			})),
		)
		cause := errors.New("shutdown requested")
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(cause)
		op := defgo.GET[struct{}, struct{}]("/abort")
		_, err := op.Do(ctx, c, struct{}{})
		if !errors.Is(err, cause) {
			t.Fatalf("expected custom cancel cause, got %v", err)
		}
		for _, sp := range sr.Ended() {
			if sp.Status().Code == codes.Error {
				t.Fatalf("caller cancel cause misclassified as Error span: %+v", sp.Status())
			}
			for _, a := range sp.Attributes() {
				if a.Key == attribute.Key("error.type") {
					t.Fatalf("unexpected error.type on caller cancel cause: %v", a)
				}
			}
		}
		_ = httptest.NewRequest
	})
}
