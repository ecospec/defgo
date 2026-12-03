# defgo

[![Go Reference](https://pkg.go.dev/badge/github.com/ecospec/defgo.svg)](https://pkg.go.dev/github.com/ecospec/defgo)
[![CI](https://github.com/ecospec/defgo/actions/workflows/ci.yml/badge.svg)](https://github.com/ecospec/defgo/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A resilient client and typed operation SDK kit for **Go 1.27+**.
Define typed HTTP, SSE, and WebSocket operations once as immutable struct-tag
contracts, then execute them with copy-on-write clients that own endpoints,
transports, resilience policies, and middleware.

## Highlights

- **Zero-dependency standard-library core**: Built directly on `encoding/json/v2`,
  `encoding/json/jsontext`, `new(expr)` pointer optionals, `errors.AsType`,
  `iter.Seq2`, `net/http`, and `log/slog`—no replacement task runtime or third-party
  dependencies in the root module. Application concurrency stays with `sync.WaitGroup`
  or `golang.org/x/sync/errgroup`.
- **Unified struct-tag contracts**: Define `Request[In, Out]`,
  `sse.EventStreamOp[In, Event]`, and `ws.WebSocketOp[In, InMsg, OutMsg]` with
  init-time compiled struct tags (`path`, `query`, `header`, `cookie`, `body`,
  `json`) and `WithMeta` for operation metadata. Use Go `struct{}` for empty
  inputs/outputs, `*T` + `omitzero` for optionals, and `*defgo.HTTPError` for
  non-2xx responses.
- **Built-in resilience**: Sticky pick-first, smooth weighted round-robin, latency/load-aware
  P2C, outlier detection, shared retry budgets, `Retry-After`, and
  opt-in auth/bulkhead/idempotency/observability middleware.
- **Standard-library middleware & transports**: Compose HTTP/SSE cross-cutting logic
  with standard `defgo.Middleware` (`func(http.RoundTripper) http.RoundTripper`) at
  the outer logical layer (`WithMiddleware`) or per-attempt transport layer
  (`WithAttemptMiddleware`), and customize transports with `http.RoundTripper`,
  `sse.WithTransport`, `ws.Dialer`, and `ws.DialerMiddleware`.
- **OpenAPI code generation**: Generate and sync typed Go 1.27 SDKs from Swagger
  or OpenAPI with the standalone `defgo generate` command.

## Installation & Quick Start

```sh
go get github.com/ecospec/defgo
```

This complete program runs offline. Its operation and output match
[`ExampleGET`](example_test.go):

```go
package main

import (
	"context"
	"fmt"
	"net/http"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
)

type Order struct {
	ID string `json:"id"`
}

func main() {
	type GetOrderIn struct {
		ID string `path:"id"`
	}
	op := defgo.GET[GetOrderIn, Order]("/orders/{id}", defgo.WithMeta(map[string]any{"name": "getOrder"}))
	client := defgotest.NewClient(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	order, err := op.Do(context.Background(), client, GetOrderIn{ID: "42"})
	if err != nil {
		panic(err)
	}
	fmt.Println(order.ID)
	// Output: 42
}
```

For a real service, create a client with
`defgo.NewClient(defgo.WithEndpoints("https://api.example.com"))` using the same
operation. When an operation has no input or returns no body (e.g. `204 No Content`),
pass `struct{}` as `In` or `Out`. Both `/orders/{id}` and `/orders/:id` path templates
are supported; substituted values are escaped as path segments.

## Packages & Modules (v0.2.0)

### Zero-dependency root module (`github.com/ecospec/defgo`)

The root module contains seven packages and uses Go 1.27's standard library for
HTTP, SSE, and WebSockets.

| Package | Purpose | Reference |
| --- | --- | --- |
| `github.com/ecospec/defgo` | Core typed HTTP operations (`Request[In, Out]`), `Client`, `*HTTPError`, `Middleware` | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo) |
| `github.com/ecospec/defgo/balancer` | `NewPickFirst`, `NewRoundRobin`, `NewP2C`, `OutlierDetection` | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/balancer) |
| `github.com/ecospec/defgo/defgotest` | Offline `http.RoundTripper` / SSE test fixtures, recorder, `Sequence`, `AssertNoGoroutineLeaks` | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/defgotest) |
| `github.com/ecospec/defgo/internal/wire` | Internal URL template expansion, retry/backoff engine, and struct-tag compiler | — |
| `github.com/ecospec/defgo/middleware` | Basic auth, concurrency bulkhead, idempotency keys, singleflight 401 refresh, `slog`/`httptrace` | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/middleware) |
| `github.com/ecospec/defgo/sse` | WHATWG SSE parser, `EventMux`, `iter.Seq2`, `Last-Event-ID` reconnects | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/sse) |
| `github.com/ecospec/defgo/ws` | Pure-stdlib `net/http` `101` upgrade + RFC 6455 WebSocket engine, heartbeats, reconnects | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/ws) |

### Isolated modules

Each additional module has its own `go.mod` and builds and tests independently.

| Module | Package / purpose | External dependencies | Reference |
| --- | --- | --- | --- |
| `github.com/ecospec/defgo/ext/otel` | `oteldefgo`: optional OpenTelemetry tracing, metrics, and logging | OpenTelemetry | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/ext/otel) |
| `github.com/ecospec/defgo/cmd/defgo` | Standalone OpenAPI-to-Go SDK generator | `libopenapi` & YAML parser | [pkg.go.dev](https://pkg.go.dev/github.com/ecospec/defgo/cmd/defgo) |
| `github.com/ecospec/defgo/test/bench` | Internal chaos and throughput benchmarks (not published) | Local root module only | — |

### Repository layout

```text
defgo/
├── doc.go, client.go, http.go, ... # Root package defgo (0 external dependencies)
├── LICENSE                         # MIT License (propagated into submodule zips)
├── internal/wire/                  # Private URL, retry, and struct-tag compiler plumbing
├── balancer/                       # Endpoint selection and outlier detection
├── defgotest/                      # Offline test fixtures & AssertNoGoroutineLeaks
├── middleware/                     # Auth, bulkhead, idempotency, slog/httptrace middleware
├── sse/                            # Stdlib SSE parser, EventMux, reconnect support
├── ws/                             # Stdlib net/http 101 + RFC 6455 WebSocket engine
├── ext/otel/                       # Optional OpenTelemetry module (package oteldefgo)
├── cmd/defgo/                      # Development-time CLI (separate go.mod)
├── test/bench/                     # Internal chaos & throughput benchmarks (not published)
└── .githooks/                      # Local Git pre-commit & pre-push quality gates
```

## Typed HTTP & Struct-Tag Bindings

### Optional fields and wire JSON

Use `*T` with `omitzero` and Go 1.27's `new(expr)` for optional fields: `nil`
omits the field on the wire, `new("")` sends an empty string, and `new("value")`
sends the populated value. These semantics apply to JSON fields and to wire tags
that accept `omitzero`.

Using `Order` from above, this is `ExamplePOST` from
[`example_test.go`](example_test.go), asserting the encoded JSON request body:

```go
func ExamplePOST() {
	type UpdateOrder struct {
		Name    *string `json:"name,omitzero"`
		Note    *string `json:"note,omitzero"`
		Label   *string `json:"label,omitzero"`
		Contact *string `json:"contact,omitzero"`
	}
	op := defgo.POST[UpdateOrder, Order]("/orders/42")
	transport := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	client := defgotest.NewClient(transport)
	_, err := op.Do(context.Background(), client, UpdateOrder{
		Name:    new("updated"),
		Label:   new(""),
		Contact: new("ops@example.com"),
	})
	if err != nil {
		panic(err)
	}
	req, ok := transport.Last()
	if !ok {
		panic("request was not recorded")
	}
	fmt.Println(req.Method, req.Path)
	fmt.Println(string(req.Body))
	// Output:
	// POST /orders/42
	// {"name":"updated","label":"","contact":"ops@example.com"}
}
```

### Handling HTTP status errors & sentinels

Non-2xx HTTP responses return `*defgo.HTTPError`, carrying `StatusCode`,
`Header`, `Body`, `Method`, `URL`, `Endpoint`, `CorrelationID`, and `Attempt`.
Extract it with Go 1.27's `errors.AsType` and unmarshal structured payloads with
`(*defgo.HTTPError).DecodeJSON`, as shown in
[`ExampleHTTPError_DecodeJSON`](example_test.go):

```go
type OrderError struct {
	Message string `json:"message"`
}

client := defgotest.NewClient(defgotest.JSONResponse(http.StatusNotFound, OrderError{Message: "order not found"}))
_, err := op.Do(context.Background(), client, GetOrderIn{ID: "missing"})
httpErr, ok := errors.AsType[*defgo.HTTPError](err)
if !ok {
	panic(fmt.Sprintf("expected *defgo.HTTPError, got %v", err))
}
var apiErr OrderError
if err := httpErr.DecodeJSON(&apiErr); err != nil {
	panic(err)
}
fmt.Println(httpErr.StatusCode, apiErr.Message)
// Output:
// 404 order not found
```

Transport/runtime sentinel errors can be checked with `errors.Is`:

- `defgo.ErrBodyTooLarge`: response body, SSE event/stream, or WebSocket message/queue exceeded the configured limit.
- `defgo.ErrStreamNotSeekable`: a `defgo.StreamBody` could not be replayed for an eligible retry.
- `defgo.ErrInvalidMediaType`: unexpected `Content-Type` when decoding JSON or SSE responses.

### Struct tags & operation metadata

HTTP (`defgo.GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, `Define`, `NewRequest`),
SSE (`sse.GET`, `POST`, `Define`, `New`), and WebSocket (`ws.Define`, `New`)
constructors automatically compile struct-tag wire bindings at construction time:

| Protocol | Constructors | Invocation |
| --- | --- | --- |
| HTTP | `defgo.GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, `Define`, `NewRequest` | `*defgo.Request[In, Out]`; `Do` |
| SSE | `sse.GET`, `POST`, `Define`, `New` | `*sse.EventStreamOp[In, Event]`; `Open` |
| WebSocket | `ws.Define`, `New` | `*ws.WebSocketOp[In, InMsg, OutMsg]`; `Connect` |

`NewRequest`, `sse.New`, and `ws.New` return an operation and error; package-level
convenience constructors (`GET`, `POST`, `Define`, etc.) validate contracts at
construction time and panic on invalid bindings. Attach operation names or IDs
and custom metadata via `WithMeta(map[string]any{"name": "..."})` (or
`"operationId"`). `middleware.Slog` and `ext/otel` read those keys from
`CallInfo.Meta`.

| Struct tag | Wire binding |
| --- | --- |
| `path:"id"` | Required path parameter; no `omitzero` |
| `query:"k"`, `query:"k,omitzero"` | Query value; omit zero values when requested |
| `header:"X-Request-ID"`, `cookie:"session"` | Header or cookie; optional `,omitzero` |
| `body:"json"` | One JSON body field |
| `body:"form"` | Struct (with `form`/`json` tags) or `url.Values` (`application/x-www-form-urlencoded`) |
| `body:"raw"` | `string`, `[]byte`, or `url.Values` body |
| `body:"stream"` | `defgo.StreamBody` with an optional `ContentType` |
| `body:"multipart"` | `defgo.MultipartBody`, struct (with `[]byte`/scalars/`json:",embed"`), or `map[string]T` |
| `json:"name,omitzero"` | Project a field into the JSON body |
| `json:"-"`, `defgo:"-"` | Exclude JSON projection, or skip the field entirely |

Use one binding tag per exported field. `json:"-"` can accompany a non-JSON
binding; explicit `body` fields and projected `json` fields cannot coexist.
`GET`, `HEAD`, and `WS` reject body tags and JSON body projection.
Construction validates both directions of the path contract: every `{id}` or
`:id` placeholder needs a `path:"id"` field, and every path field must appear in
the template.

### Replayable stream bodies

`defgo.StreamBody.Rewind` has type `func() (io.ReadCloser, error)` and supplies a
fresh request body for HTTP retries and SSE reconnects. If `Reader` is nil,
`Rewind` also supplies the initial body. Without `Rewind`, a `Reader` that
implements `io.Seeker` can be reset to its initial offset. A non-seekable reader
without `Rewind` can be sent once. An eligible HTTP retry that needs to replay
it returns an error wrapping `defgo.ErrStreamNotSeekable`. Automatic retries and
reconnects require a retry policy that allows the method.

## Resilience and middleware

[`ExampleNewClient_failover`](example_test.go) starts two local HTTP servers,
receives a 503, ejects that endpoint, and succeeds on attempt 2:

```go
client := defgo.NewClient(
	defgo.WithEndpoints(unhealthy.URL, healthy.URL),
	defgo.WithBalancer(balancer.NewP2C(&balancer.P2COptions{
		Outlier: &balancer.OutlierOptions{
			ConsecutiveFailures: 1,
			BaseEjectionTime:    time.Minute,
			// Force the first failure in this demo; normal P2C needs no health override.
			IsHealthy: func(endpoint string) bool { return endpoint == unhealthy.URL || failures.Load() > 0 },
		},
	})),
	defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
)
```

Here `unhealthy`, `healthy`, and `failures` come from the runnable example; omit
`IsHealthy` for ordinary P2C selection. Configure request deadlines with `context.Context`.

- `balancer.NewP2C` selects among sampled endpoints using latency and pending load.
  `OutlierOptions` enables failure ejection; `balancer.OutlierDetection` can also
  wrap another balancer.
- `balancer.NewPickFirst(nil)` is the default sticky strategy.
  `balancer.NewRoundRobin()` rotates endpoints and uses smooth weighted round-robin
  when any `balancer.EndpointMember.Weight` exceeds one. Set weights with
  `defgo.WithEndpointMembers`.
- `defgo.WithRetry(defgo.RetryOptions{...})` enables bounded retries, backoff,
  `Retry-After`, and a shared client retry budget. Set `RetryOptions.Budget` to
  a `*defgo.RetryBudgetOptions` to customize it. Retries are off unless configured.
  `MaxRetries: 0` selects the default of 3, `NoRetries: true` disables retries,
  and `Jitter: -1` disables jitter.
- Default retry methods exclude POST and PATCH. Enable them via `RetryOptions.Methods`
  only when the service supports safe replay and bodies are replayable.

HTTP and SSE clients compose standard `defgo.Middleware`
(`func(http.RoundTripper) http.RoundTripper`) at two clear layers, with operation
and attempt metadata available from `defgo.CallInfoFromContext(ctx)`:

- **`defgo.WithMiddleware(...)`**: wraps the logical operation (runs once per `Do` or `Open`, around retries).
- **`defgo.WithAttemptMiddleware(...)`**: wraps each transport attempt (runs on every retry or SSE reconnect).

| Middleware | Behavior |
| --- | --- |
| `middleware.BasicAuth(user, pass)` | Supplies Basic authorization when absent |
| `middleware.ConcurrencyLimit(maxConcurrent, maxQueued, opts...)` | Bounds concurrent executions/attempts and queued waiters |
| `middleware.IdempotencyKey("Idempotency-Key", keyFn...)` | Supplies a stable key across POST/PATCH retries; the server must enforce it |
| `middleware.RefreshingBearer(...)` | Coordinates token refresh after a 401 using `WithTokenReader` and `WithTokenRefresher` |
| `middleware.Slog` / `middleware.HTTPTrace` | Zero-dependency structured logging and HTTP attempt tracing via `log/slog` and `httptrace` |

The bearer callbacks have signatures `func() string` and
`func(context.Context, string) (string, error)`.

## Typed POST and GET SSE

A POST stream can carry an LLM prompt or deployment request as JSON. Go 1.27's
generic `OnJSON` method decodes each named payload into a common event type;
`OnText` handles text events. This is `ExamplePOST` from
[`sse/example_test.go`](sse/example_test.go):

```go
func ExamplePOST() {
	type DeployInput struct {
		Service string `json:"service"`
	}
	type Progress struct {
		Percent int `json:"percent"`
	}
	type DeployEvent struct {
		Message string
	}
	events := sse.NewEventMux[DeployEvent]().
		OnJSON("progress", func(p Progress) DeployEvent {
			return DeployEvent{Message: fmt.Sprintf("progress: %d%%", p.Percent)}
		}).
		OnText("done", func(text string) DeployEvent {
			return DeployEvent{Message: text}
		})
	op := sse.POST[DeployInput, DeployEvent]("/deploys", sse.WithMeta(map[string]any{"name": "deploy"}), sse.WithEvents(events))
	client := defgotest.NewClient(defgotest.SSEResponse(
		defgotest.SSEFrame{Event: "progress", Data: `{"percent":50}`},
		defgotest.SSEFrame{Event: "done", Data: "deployed"},
	))
	stream, err := op.Open(context.Background(), client, DeployInput{Service: "orders"})
	if err != nil {
		panic(err)
	}
	defer stream.Close()
	for ev, err := range stream.Events() {
		if err != nil {
			panic(err)
		}
		fmt.Println(ev.Message)
	}
	// Output:
	// progress: 50%
	// deployed
}
```

For GET streams, use `sse.GET[In, Event](path, sse.WithEvents(mux), ...)`.
`stream.Events()` returns `iter.Seq2[Event, error]` and allows one consumer. Close
the stream when finished; clean EOF ends iteration without reconnecting.

Configured retries can reconnect interrupted, replayable streams, forwarding
`Last-Event-ID` and rerunning `WithAttemptMiddleware` hooks on every connection
attempt. For replay-safe POST streams, explicitly include `"POST"` in
`RetryOptions.Methods`; `WithRetry` defaults do not enable POST reconnects.

## WebSockets

Import `github.com/ecospec/defgo/ws` from the zero-dependency root module. Its default
engine uses Go 1.27's standard-library `net/http` HTTP/1.1 `101` upgrade and a
pure-stdlib RFC 6455 implementation.

Define an operation with `ws.Define[In, InMsg, OutMsg](path, opts...)` (or
`ws.New[In, InMsg, OutMsg]` to receive validation errors explicitly), using
struct tags on `In`. Call `op.Connect(ctx, client, in, opts...)`
to obtain a typed `*ws.Session[InMsg, OutMsg]`.

- Pass `ws.WithRetry(opts)` to configure reconnects, or inherit the client's retry policy. Normal closure ends the session.
- Pass `ws.WithHeartbeat(ws.HeartbeatConfig[InMsg, OutMsg]{...})` with `Interval`, `Timeout`, `Message func() OutMsg`, and `IsAck func(InMsg) bool` for application heartbeats. Acknowledgments are consumed internally.
- Bound buffering with `ws.WithMaxIncomingQueueSize` (defaults to `1024`) and `ws.WithMaxOutgoingQueueSize` (defaults to `0`, no disconnected buffering). Queue overflow reports `defgo.ErrBodyTooLarge`.
- Send with `session.Send(ctx, msg)` and consume `for msg, err := range session.Messages()` (`iter.Seq2[InMsg, error]`). Handle each error and `defer session.Close()` after connecting.
- Supply a custom `ws.Dialer` or `ws.DialerFunc` with `ws.WithDialer(...)`.
  A successful dial returns a `ws.DialResponse` containing a `ws.Conn`.
  Use `ws.WithDialerMiddleware(...)` to wrap dial attempts. HTTP/1.1 `101`
  upgrades made by the default dialer also run the client's `WithAttemptMiddleware` stack.

See [`ws/example_test.go`](ws/example_test.go) for runnable examples:
`ExampleDefine`, `ExampleWithDialer`, and `ExampleDefine_pathParams`.

## Client derivation and transports

`(*defgo.Client).With(opts...)` derives an independent configuration by copying
configuration slices, maps, and retry settings before applying options. The parent
configuration is unchanged. Transports and the balancer remain shared; the retry
budget is shared unless the retry policy is replaced.

Using [`ExampleClient_With`](example_test.go):

```go
derived := base.With(defgo.WithHeaders(http.Header{"X-Tenant": {"team"}}))
out, err := op.Do(context.Background(), derived, struct{}{})
```

Customize transports cleanly using standard interfaces:

| Protocol | Client default | Per-call override | Middleware | Implementation |
| --- | --- | --- | --- | --- |
| HTTP | `defgo.WithTransport` | `defgo.WithCallTransport` | `defgo.WithMiddleware`, `defgo.WithAttemptMiddleware` | `http.RoundTripper` or `defgo.RoundTripperFunc` |
| SSE | `defgo.WithTransport` | `sse.WithTransport` | Shared with HTTP (`defgo.Middleware`) | `http.RoundTripper` or `defgo.RoundTripperFunc` |
| WebSocket | Default RFC 6455 dialer (+ `WithAttemptMiddleware` during `101` upgrade) | `ws.WithDialer` | `ws.WithDialerMiddleware` | `ws.Dialer` or `ws.DialerFunc` |

## Observability

### Zero-dependency logging and HTTP tracing

Use `log/slog` with `github.com/ecospec/defgo/middleware`:

```go
client := defgo.NewClient(
	defgo.WithEndpoints("https://api.example.com"),
	defgo.WithMiddleware(middleware.Slog(slog.Default())),
	defgo.WithAttemptMiddleware(middleware.HTTPTrace(slog.Default())),
)
```

`middleware.Slog` records logical operation completion with redacted operation
metadata. `middleware.HTTPTrace` records HTTP attempts with redacted request
headers and `net/http/httptrace` timing details when the transport supplies those
hooks. Both redact URL credentials and sensitive query values. Extend the
sensitive-key lists with `WithSlogSensitiveHeaders` and `WithSlogSensitiveQueryKeys`.
Use `WithSlogIncludeHeaders(false)` to omit headers from `HTTPTrace` logs and
`WithSlogIncludeMeta(false)` to omit metadata from `Slog` logs.

### OpenTelemetry

Import `github.com/ecospec/defgo/ext/otel` (`package oteldefgo`) and attach it
to any client with a single `ClientOption`:

```go
client := defgo.NewClient(
	defgo.WithEndpoints("https://api.example.com"),
	oteldefgo.WithOpenTelemetry(),
)
```

`oteldefgo.WithOpenTelemetry` wires logical and per-attempt HTTP/SSE middleware
(`oteldefgo.Middleware`, `oteldefgo.AttemptMiddleware`) and can also be paired
with `ws.WithDialerMiddleware(oteldefgo.WSDialerMiddleware(...))` for WebSocket
sessions. Configure tracing, metrics, and logging with `oteldefgo.WithTracerProvider`,
`oteldefgo.WithMeterProvider`, and `oteldefgo.WithLoggerProvider`. Callers own
provider setup and shutdown.

## Offline tests without a mock framework

`defgotest.NewClient` accepts an offline `http.RoundTripper` and supplies a default
endpoint (`defgotest.DefaultBaseURL`). `JSONResponse`, `TextResponse`,
`BytesResponse`, `ErrorResponse`, and `SSEResponse` create repeatable fixtures;
`NewMockTransport` records the method, URL, headers, query parameters, and
encoded body. `defgotest.Sequence` serves one supplied transport per request, then
returns an error when exhausted. `defgotest.AssertNoGoroutineLeaks(t)` verifies
tests leave no leaked goroutines.

## Generate Go SDKs from OpenAPI

Install the development-time CLI to generate typed SDKs from Swagger 2.0 and
OpenAPI 3.0–3.2 specs. See the [CLI README](cmd/defgo/README.md) for configuration
and project-local installation.

```sh
go install github.com/ecospec/defgo/cmd/defgo@latest
defgo generate -i openapi.json -o ./sdk --pkg sdk --mode sync --strict-required --error-strategy union
defgo generate -i openapi.json -o ./sdk --pkg sdk --mode sync --strict-required --error-strategy union --check
defgo version
defgo help
defgo help generate
```

| Flag | Meaning |
| --- | --- |
| `-c`, `--config` | JSON or YAML configuration file. Explicit flags override its settings. |
| `-i`, `--input` | Local spec file or HTTP(S) URL |
| `-o`, `--output` | Output directory |
| `--pkg` | Generated package name (default `sdk`) |
| `-m`, `--mode` | `sync` (default) or `scaffold` |
| `--error-strategy` | `none` (default) or `union` for typed documented JSON errors |
| `--mixed-2xx` | `omit` (default) or `split` for mixed success responses |
| `--strict-required` | Reject missing required fields when decoding generated models |
| `--check` | Report generated-file drift without writing. Drift exits with status 1. |
| `-h`, `--help` | Show generation options |

`sync` updates owned `*_gen.go` files, removes stale files carrying the generator
ownership header, and refuses to overwrite unmanaged files. `scaffold` creates
missing files and skips existing destinations. `--check` compares desired generated
content without writing. Unsupported parameter styles such as `label`, `matrix`,
`deepObject`, `pipeDelimited`, and `spaceDelimited` produce warnings, as do
non-exploded query arrays, `querystring` parameters, and `cookie` parameters
(`CLI_UNSUPPORTED_PARAM_STYLE`, `CLI_UNSUPPORTED_QUERYSTRING_PARAM`,
`CLI_UNSUPPORTED_COOKIE_PARAM`). Keep handwritten WebSocket operations and custom
code in separate files alongside generated operations (e.g., `socket.go` beside
`request_orders_gen.go`).

## Development, Documentation Preview & Quality Gates

### Local `pkg.go.dev` preview

Preview rendered package documentation, examples, and README locally with `pkgsite`:

```sh
go run golang.org/x/pkgsite/cmd/pkgsite@latest
```

### Git hooks & verification

Use Go 1.27+. Enable the repository Git hooks once per clone:

```sh
git config core.hooksPath .githooks
```

- **Pre-commit** checks formatting, root dependencies, the design red lines, and
  the 1:1 `<name>_test.go` rule. Staging Go files, root module files, the CI
  workflow, or Git hooks triggers vet and lint in all four modules and NoSkip
  tests in affected modules. Pass `--all` to test every module.
  [`.githooks/pre-commit`](.githooks/pre-commit)
- **Pre-push** runs the static checks, tests every module with NoSkip, and
  enforces the CI coverage thresholds. [`.githooks/pre-push`](.githooks/pre-push)

Verify all four modules independently from the repository root:

```sh
for module in . ./ext/otel ./cmd/defgo ./test/bench; do
	(cd "$module" &&
		go vet ./... &&
		go fix -embedlit=false -stditerators=false -diff ./... &&
		go test -count=1 -race ./...
	) || exit 1
done
```

Use the same module list without `-race` on Windows. Run all documentation
examples across the root module and `ext/otel` with:

```sh
go test -count=1 -v -race -run='^Example' ./...
(cd ext/otel && go test -count=1 -v -race -run='^Example' ./...)
```

Run the full release gate locally with:

```sh
.githooks/pre-push
```

Use `RACE="" .githooks/pre-push` on Windows. The gate verifies `gofmt -s -l .`, ensures
`go list -m all` outputs strictly `github.com/ecospec/defgo`, enforces a 1:1
test-file rule requiring every non-`doc.go` `.go` source file (excluding
generated `*_gen.go`) to have a matching `<name>_test.go` file (enforced by CI
and both Git hooks: `.githooks/pre-commit` and `.githooks/pre-push`), runs
`go vet ./...` and `go fix -embedlit=false -stditerators=false -diff ./...`, and
executes `go test -json -count=1` with **NoSkip** enforcement (rejecting
every `"Action":"skip"` event). The required statement coverage is **100.0%** for
root-module packages and `ext/otel`, and **>=90.0%** per package in the CLI module.
The project has eight design red lines.

1. No runtime schema DSL.
2. No replacement concurrency package.
3. No custom three-state wrapper or discriminator registry; use Go pointers (`*T` with `omitzero` / `new(expr)`) and JSON v2 hooks.
4. No JSON v1 or default unbounded read-all buffering.
5. No JSON `format:` struct-tag options.
6. Standard protocol middleware/dialer interfaces with third-party dependencies isolated in their own modules.
7. Zero external dependencies in the root module.
8. Go-source testing and `go` toolchain invocations in tests are limited to
   `cmd/defgo/e2e_test.go`, `cmd/defgo/main_test.go`, and tests in
   `cmd/defgo/internal/emitter/` and `cmd/defgo/internal/fssync/`. CI and both Git
   hooks enforce this rule.

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) enforces formatting (`gofmt -s`),
zero-dependency, red-line, and 1:1 `<name>_test.go` checks, `go vet`, `go fix -embedlit=false -stditerators=false -diff`,
and the full coverage + NoSkip gate across Linux, macOS, and Windows (`RACE=""` on
Windows), plus smoke fuzzing on Linux.

## v0.2.0 release tags

Publish coordinated tags for the root and each distributed optional module:

```text
v0.2.0
ext/otel/v0.2.0
cmd/defgo/v0.2.0
```

There is no separate `ws/v0.2.0` tag: `ws` ships with the root. `test/bench/` remains
an internal development module and is not published.

## License

MIT License — see [LICENSE](LICENSE).
