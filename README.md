# defgo

A resilient client and stateless operation SDK kit for **Go 1.27+**.
Define typed operations once, then run them with clients that own endpoints,
transports, resilience policies, and interceptors.

Use Go's existing building blocks: `encoding/json/v2` and `encoding/json/jsontext`,
`new(expr)` for pointer optionals, `(T, error)`, `context.Context`, `iter.Seq2`,
and `http.RoundTripper`. There is no replacement task runtime or transport stack.
Application concurrency can use `sync.WaitGroup` or `golang.org/x/sync/errgroup`;
`errgroup` is an optional external application dependency, not part of the standard
library or a dependency of the root module.

## Modules (v0.2.0)

| Module | Packages / purpose | External dependencies |
| --- | --- | --- |
| `github.com/defjs/defgo` | `defgo`, `balancer`, `bind`, `middleware` (including `SlogOperation` and `HTTPTraceInterceptor`), `sse`, `ws`, `defgotest`, `openapiexport` | **0** (`go 1.27`) |
| `github.com/defjs/defgo/adapter/ws-coder` | `wscoder`: optional WebSocket dialer, including compression | `github.com/coder/websocket` |
| `github.com/defjs/defgo/adapter/req` | `reqadapter`: optional HTTP/SSE transport | `github.com/imroc/req/v3` |
| `github.com/defjs/defgo/adapter/resty` | `restyadapter`: optional HTTP/SSE transport | `resty.dev/v3` |
| `github.com/defjs/defgo/oteldefgo` | Optional OpenTelemetry instrumentation | OpenTelemetry |
| `github.com/defjs/defgo/cmd/defgo` | Development-time OpenAPI export/generate CLI | `libopenapi` and supporting parser packages |
| `github.com/defjs/defgo/bench` | Internal chaos and throughput benchmarks; not published | No external dependencies beyond the local root module |

The root module uses Go 1.27's standard library by default, including HTTP, SSE,
and the WebSocket engine. `ws` is a package in the root module, **not a separate
module**. Each optional module has its own `go.mod`; use `GOWORK=off` per module
so workspace resolution cannot hide its dependency boundary.

## Typed HTTP

In your application's Go module:

```sh
GOWORK=off go get github.com/defjs/defgo
```

This complete program runs offline. Its operation and output match
[`ExampleGET`](example_test.go):

```go
package main

import (
    "context"
    "fmt"
    "net/http"

    "github.com/defjs/defgo"
    "github.com/defjs/defgo/defgotest"
)

type Order struct {
    ID string `json:"id"`
}

type OrderError struct {
    Message string `json:"message"`
}

func main() {
	op := defgo.GET("getOrder", defgo.QuerySpec[string, Order, OrderError]{
		Path: "/orders/:id",
		Builder: func(id string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Path: map[string]string{"id": id}}, nil
		},
	})
	client := defgotest.NewClient(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	order, err := op.Do(context.Background(), client, "42")
	if err != nil {
		panic(err)
	}
	fmt.Println(order.ID)
	// Output: 42
}
```

For a real service, use
`defgo.NewClient(defgo.WithEndpoints("https://api.example.com"))` with the same
operation. Builders place path parameters, query values, headers, and bodies
explicitly. `op.Do(ctx, client, in)` returns the typed result and an ordinary error.
Both `/orders/{id}` and `/orders/:id` are supported path templates; substituted
values are escaped as path segments.

### Optional fields and wire JSON

`*string` with `omitzero` has two request states: nil omits the field; `new("...")`
sends a value. `defgo.Patch[T]` adds explicit null: `PatchOmit` omits, `PatchNull`
sends null, and `PatchValue` sends a value. Use `omitzero` on patch fields so their
unset state is omitted. These are field semantics, independent of the HTTP verb.

Using the imports and types above, this is the runnable `ExamplePOST` from
[`example_test.go`](example_test.go). It asserts the actual encoded request body:

```go
func ExamplePOST() {
	type UpdateOrder struct {
		Name    defgo.Patch[string] `json:"name,omitzero"`
		Note    defgo.Patch[string] `json:"note,omitzero"`
		Label   defgo.Patch[string] `json:"label,omitzero"`
		Contact *string             `json:"contact,omitzero"`
	}
	op := defgo.POST("updateOrder", defgo.BodySpec[UpdateOrder, Order, OrderError]{
		Path: "/orders/42",
		Builder: func(in UpdateOrder) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in}, nil
		},
	})
	transport := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, Order{ID: "42"}))
	client := defgotest.NewClient(transport)
	_, err := op.Do(context.Background(), client, UpdateOrder{
		Name:    defgo.PatchValue("updated"),
		Note:    defgo.PatchNull[string](),
		Label:   defgo.PatchOmit[string](),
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
	// {"name":"updated","note":null,"contact":"ops@example.com"}
}
```

### Typed status errors

Using the GET operation above, the following excerpt from
`ExampleRequest_AsStatusError` extracts `*defgo.StatusFault[OrderError]`:

```go
client := defgotest.NewClient(defgotest.JSONResponse(http.StatusNotFound, OrderError{Message: "order not found"}))
_, err := op.Do(context.Background(), client, "missing")
fault, ok := op.AsStatusError(err) // *defgo.StatusFault[OrderError]
if !ok {
    panic(fmt.Sprintf("expected a status fault, got %v", err))
}
fmt.Println(fault.Status, fault.Data.Message)
fmt.Println(defgo.CodeOf(err))
// Output:
// 404 order not found
// HTTP_STATUS
```

`defgo.CodeOf(err)` returns a `defgo.FaultCode`, such as `defgo.FaultHTTPStatus`,
`defgo.FaultNetTimeout`, or `defgo.FaultResDecodeFailed`. Status faults retain the
response status and typed `Data`; use `op.AsStatusError(err)` instead of parsing
error strings. `defgo.AsFault(err)`, `defgo.AsStatus[OrderError](err)`, and
`defgo.CodeOf(err)` use Go 1.27's `errors.AsType` to inspect wrapped errors.
For direct extraction, use `errors.AsType[*defgo.StatusFault[OrderError]](err)`.

### Replayable stream bodies

For HTTP uploads, `defgo.StreamBody.GetBody` has type
`func() (io.ReadCloser, error)` and supplies a fresh body for replay. Without a
factory, a `StreamBody.Reader` that also implements `io.Seeker` is rewound to its
initial offset. A non-seekable reader can be sent once; if an otherwise eligible
retry needs to replay it, the returned error includes `defgo.ErrStreamNotSeekable`
(check with `errors.Is`). Replayability does not enable retries by itself.
This HTTP replay support does not enable SSE reconnects for streaming request bodies.

## Pre-compiled struct-tag contracts (`bind`)

Import `github.com/defjs/defgo/bind` to replace handwritten placement builders
with contracts compiled when operations are constructed. For example, using the
`Order` and `OrderError` types above:

```go
type OrderKey struct {
    ID     string `path:"id"`
    Expand string `query:"expand,omitzero"`
}

type OrderUpdate struct {
    ID   string              `path:"id"`
    Name defgo.Patch[string] `json:"name,omitzero"`
}

var GetOrder = bind.GET[OrderKey, Order, OrderError]("getOrder", "/orders/{id}")
var UpdateOrder = bind.PATCH[OrderUpdate, Order, OrderError]("updateOrder", "/orders/:id")
```

These return ordinary `*defgo.Request[In, Out, Err]` operations: call
`GetOrder.Do(ctx, client, OrderKey{ID: "42"})`. Constructor families are:

| Protocol | Constructors | Result / invocation |
| --- | --- | --- |
| HTTP | `bind.GET`, `bind.POST`, `bind.PATCH` (also `HEAD`, `PUT`, `DELETE`) | `*defgo.Request[In, Out, Err]`; `Do` |
| SSE | `bind.SSEGet`, `bind.SSEPost` | `*sse.EventStreamOp[In, Event, Err]`; `Open` |
| WebSocket | `bind.WS` | `*ws.WebSocketOp[In, InMsg, OutMsg]`; `Connect` |

HTTP and WS constructors take `(name, path, opts...)`; SSE constructors take
`(name, path, events, opts...)`, where `events` is a non-nil `*sse.EventMux[Event]`.
Every constructor has `Try*` and `Must*` forms, such as `TryGET` / `MustGET`,
`TrySSEGet` / `MustSSEGet`, and `TryWS` / `MustWS`. `Try*` returns an operation
and error; `Must*` and the unprefixed forms panic on invalid contracts. Declare
operations at package scope to catch errors during initialization.

| Struct tag | Placement |
| --- | --- |
| `path:"id"` | Required path parameter; no `omitzero` |
| `query:"k"`, `query:"k,omitzero"` | Query value; omit zero values when requested |
| `header:"X-Request-ID"`, `cookie:"session"` | Header or cookie; optional `,omitzero` |
| `body:"json"` | One JSON body field |
| `body:"raw"` | `string`, `defgo.Text`, `[]byte`, `defgo.Bytes`, or `url.Values` body |
| `body:"stream"`, `body:"multipart"` | `defgo.StreamBody` or `defgo.MultipartBody` |
| `json:"name,omitzero"` | Project a field into the JSON body |
| `json:"-"`, `defgo:"-"` | Exclude JSON projection, or skip the field entirely |

Use one placement tag per exported field. `json:"-"` can accompany a non-JSON
placement; a `-` in another placement tag is not a general skip marker. Explicit
`body` fields and projected `json` fields cannot coexist. GET, HEAD, and WS reject
body tags and JSON body projection.

Construction validates both directions of the path contract: every `{id}` or
`:id` needs a `path:"id"` field, and every path field must occur in the template.
Missing, orphaned, conflicting, or unexported bindings fail before the first call.
There is zero tag parsing on the hot path; execution uses compiled field access
and encoding steps, including reflection.

## Resilience and middleware

[`ExampleNewClient_failover`](example_test.go) starts two local HTTP servers,
receives a 503, ejects that endpoint, and succeeds on attempt 2. Its client setup is:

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

Here `unhealthy`, `healthy`, and the atomic `failures` counter come from the runnable
example. The health override makes the demonstration deterministic; omit it for
ordinary P2C selection. Configure request deadlines with `context.Context`.

- `balancer.NewP2C` chooses among sampled endpoints using latency and pending load.
  `OutlierOptions` enables failure ejection; `balancer.OutlierDetection` can also
  wrap another balancer.
- `balancer.NewPickFirst(nil)` is the default sticky strategy;
  `balancer.NewRoundRobin(nil)` rotates endpoints.
- `defgo.WithRetry(defgo.RetryOptions{...})` enables bounded retries, backoff,
  `Retry-After`, and a shared client `balancer.RetryBudget`. Configure that budget
  through `RetryOptions.Budget` (`*balancer.RetryBudgetConfig`). There are no retries
  unless configured; `MaxRetries: 0` selects the default of 3, while `NoRetries: true`
  disables them. `Jitter: -1` disables jitter, as in the deterministic example.
- Default retry methods exclude POST and PATCH. Enable them via `RetryOptions.Methods`
  only when the service supports safe replay; bodies must also be replayable.

Install middleware through `defgo.WithInterceptors(...)`:

| Middleware | Behavior |
| --- | --- |
| `middleware.BasicAuthHTTP(user, pass)` | Supplies Basic authorization when absent |
| `middleware.ConcurrencyLimitHTTP(maxConcurrent, maxQueued)` | Bounds concurrent attempts and queued waiters |
| `middleware.IdempotencyKeyHTTP("Idempotency-Key")` | Supplies a stable key across POST/PATCH retries; the server must enforce it |
| `middleware.RefreshingBearerHTTP(...)` | Coordinates token refresh after a 401 using `WithTokenReader` and `WithTokenRefresher` |

The bearer callbacks have signatures `func() string` and
`func(context.Context, string) (string, error)`. Middleware is opt-in; select the
authentication scheme appropriate to the service.

## Typed POST and GET SSE

A POST stream can carry an LLM prompt or deployment request as JSON. Go 1.27's
generic `OnJSON` method decodes each named payload into a common event type;
`OnText` handles text events. This is the complete function from
[`sse/example_test.go`](sse/example_test.go), using `context`, `fmt`, `defgo`,
`defgotest`, and `github.com/defjs/defgo/sse`:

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
	op := sse.POST("deploy", sse.BodySpec[DeployInput, DeployEvent, defgo.NoBody]{
		Path:   "/deploys",
		Events: events,
		Builder: func(in DeployInput) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in}, nil
		},
	})
	client := defgotest.NewClient(defgotest.SSEResponse(
		defgotest.SSEFrame{Event: "progress", Data: `{"percent":50}`},
		defgotest.SSEFrame{Event: "done", Data: "deployed"},
	))
	ctx := context.Background()
	in := DeployInput{Service: "orders"}
	stream, err := op.Open(ctx, client, in)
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

For GET streams, define `sse.GET` with `sse.QuerySpec` and a builder returning
`defgo.QueryPlacement`; opening and consumption use the same API.
`stream.Events()` returns `iter.Seq2[Event, error]` and allows one consumer.
Close the stream when finished. Clean EOF ends iteration without reconnecting.

Configured retries can reconnect interrupted, replayable streams, forwarding
`Last-Event-ID` and rerunning SSE interceptors on every connection attempt.
For replay-safe POST streams, explicitly include `"POST"` in `RetryOptions.Methods`;
`WithRetry` defaults do not enable POST reconnects. Use SSE-specific interceptors
(such as `middleware.BasicAuthSSE`) for stream handshakes.

## WebSockets

Import `github.com/defjs/defgo/ws` from the zero-dependency root module. Its default
engine uses Go 1.27's standard-library `net/http` HTTP/1.1 `101` upgrade and a
pure-stdlib RFC 6455 implementation. Compression is available through the optional
`adapter/ws-coder` module.

Define an operation with `ws.DefineWebSocket(name, ws.Spec[In, InMsg, OutMsg]{...})`;
its builder returns `defgo.WSPlacement`. Alternatively, use
`bind.WS[In, InMsg, OutMsg](name, path, opts...)` for a struct-tag handshake.
Call `op.Connect(ctx, client, in)` to obtain a typed `*ws.Session[InMsg, OutMsg]`,
or capture the client with `ws.Bind` / `ws.Bind0`.
`ws.WithClientDialer` supplies a client default; `ws.WithDialer` overrides it for
one connection and its reconnects.

- Set `Spec.Reconnect` to `*defgo.RetryOptions` to configure reconnects, or inherit
  the client's retry policy. Normal closure ends the session.
- Set `Spec.Heartbeat` to `*ws.HeartbeatConfig[InMsg, OutMsg]` with `Interval`,
  `Timeout`, `Message func() OutMsg`, and `IsAck func(InMsg) bool` for application
  heartbeat messages. Acknowledgments are consumed internally.
- Bound buffering with `MaxIncomingQueueSize` and `MaxOutgoingQueueSize`.
  Incoming defaults to 1024; outgoing defaults to 0 (no disconnected buffering).
  Queue overflow reports `defgo.FaultCapBufferExceeded`.
- Send with `session.Send(ctx, msg)` and consume
  `for msg, err := range session.Messages()` (`iter.Seq2[InMsg, error]`). Handle
  each error and `defer session.Close()` after connecting.

See [`ws/example_test.go`](ws/example_test.go) for executable examples:
`ExampleDefineWebSocket0`, `ExampleWithClientDialer`, and `ExampleBind`.

## Client derivation, functional DI, and pluggable protocol adapters

`(*defgo.Client).With(opts...)` derives an independent configuration by copying
configuration slices, maps, and retry settings before applying options. The parent
configuration is unchanged. Transports, adapter values, and the balancer remain
shared; the retry budget is shared unless the retry policy is replaced.

Using the `op` and `client` from the first GET example:

```go
derived := client.With(defgo.WithHeaders(http.Header{"X-Tenant": {"orders"}}))
getOrder := defgo.Bind(derived, op)
order, err := getOrder(context.Background(), "42")
if err != nil {
    panic(err)
}
fmt.Println(order.ID)
```

Pass the bound function into application code as a dependency. `defgo.Bind` and
`defgo.Bind0` return functions yielding `(Out, error)`; `defgo.BindMeta` and
`defgo.BindMeta0` also return `defgo.ResponseMeta`. `sse.Bind` / `sse.Bind0` return
stream-opening functions, and `ws.Bind` / `ws.Bind0` return connection functions.
The `0` forms accept operations without input. All capture the client and default
options; invocation options are applied last.

Switch protocol implementations without changing operation contracts:

| Protocol | Client default | Per-call override | Implementation |
| --- | --- | --- | --- |
| HTTP | `defgo.WithTransport`, `defgo.WithTransportFunc` | `defgo.WithCallTransport` | `http.RoundTripper`, or a `defgo.RoundTripperFunc` |
| SSE | `sse.WithClientTransport` | `sse.WithTransport` | `http.RoundTripper`; falls back to `c.HTTPTransport()` |
| WebSocket | `ws.WithClientDialer` | `ws.WithDialer` | `ws.WSDialer`, returning a `ws.WSConn` |

For HTTP or SSE, pass `reqadapter.NewRoundTripper(...)`,
`restyadapter.NewRoundTripper(...)`, or a custom `http.RoundTripper` to the
corresponding option. Their import paths and package names are in the Modules
table. The req adapter uses the underlying transport and default headers; it does
not run req's client-level retries, redirects, cookies, or request middleware.

For WebSockets, pass `wscoder.NewDialer(...)` or a custom `ws.WSDialer`.
`wscoder.WithCompressionMode` and `wscoder.WithCompressionThreshold` configure
`permessage-deflate` through `github.com/coder/websocket`. Per-stream and
per-connect overrides also apply to reconnects.

`defgo.WithAdapter[T](adapter)` and `defgo.AdapterOf[T](client)` provide typed
adapter registration and lookup (`(T, bool)`). The key is exactly `T`; register
interfaces explicitly, for example `defgo.WithAdapter[ws.WSDialer](dialer)`.
Protocol-specific options above handle this registration for callers.

## Observability

### Zero-dependency logging and HTTP tracing

Use `log/slog` with `github.com/defjs/defgo/middleware`:

```go
client := defgo.NewClient(
    defgo.WithEndpoints("https://api.example.com"),
    defgo.WithInterceptors(
        middleware.SlogOperation(slog.Default()),
        middleware.HTTPTraceInterceptor(slog.Default()),
    ),
)
```

`SlogOperation` records logical operation completion. `HTTPTraceInterceptor`
records HTTP attempts with `net/http/httptrace` DNS, connection, TLS, first-byte,
and connection-reuse details when the transport supplies those hooks. Both redact
sensitive headers, query keys, and URL credentials; operation metadata is also
redacted. Extend the sensitive-key lists with `WithSlogSensitiveHeaders` and
`WithSlogSensitiveQueryKeys`, or disable headers/metadata with
`WithSlogIncludeHeaders(false)` / `WithSlogIncludeMeta(false)`.

### OpenTelemetry

Import `github.com/defjs/defgo/oteldefgo` and attach both instrumentation layers:

```go
client := defgo.NewClient(
    defgo.WithEndpoints("https://api.example.com"),
    defgo.WithInterceptors(oteldefgo.WithOpenTelemetry()...),
)
```

`WithOpenTelemetry` returns operation and per-attempt interceptors for HTTP, SSE,
and WebSockets. This separates logical calls from transport attempts and supports
tracing, metrics, and optional logging. Configure providers with options such as
`oteldefgo.WithTracerProvider`; provider setup and shutdown remain caller-owned.

## Offline tests without a mock framework

`defgotest.NewClient` uses an offline `http.RoundTripper` and supplies a default
endpoint. `JSONResponse` and `SSEResponse` create repeatable fixtures;
`NewMockTransport` records the method, URL, headers, and encoded body.
`defgotest.Sequence` serves one supplied transport per request, then returns an
error when exhausted. Compose it with response fixtures to test retries and failures.
The HTTP and SSE examples above are executable documentation with `// Output:`
assertions; they need no external service.

## OpenAPI: Go contracts ↔ export ↔ generate

### Zero-dependency export from Go

`github.com/defjs/defgo/openapiexport` exports OpenAPI **3.1.0** without adding
external dependencies. Using `GetOrder` from the `bind` example above:

```go
doc := openapiexport.NewDocument("Orders", "1.0.0")
if err := openapiexport.AddRequest(doc, GetOrder); err != nil {
    panic(err)
}
data, err := doc.JSON()
if err != nil {
    panic(err)
}
fmt.Println(string(data))
```

Register HTTP operations with `AddRequest` / `AddRequest0`, SSE operations with
`AddSSE` / `AddSSE0`, and WebSockets with `AddWS` / `AddWS0`. `doc.JSON()` returns
`([]byte, error)`; `doc.WriteTo(writer)` returns `(int64, error)`. Registration
inspects types and tags without invoking builders or opening connections. See
[`openapiexport/example_test.go`](openapiexport/example_test.go) for a combined
HTTP, SSE, and WebSocket example.

| Go contract | OpenAPI representation |
| --- | --- |
| `defgo.Patch[T]` | Optional, nullable field |
| `*T` with `json:"field,omitzero"` | Optional field without adding null solely for the pointer |
| `time.Time`, standard-library `uuid.UUID` | Strings with `date-time` and `uuid` formats |
| Numeric field with `json:",string"` | String schema matching its wire encoding |
| Typed error / `defgo.StatusFault[T]` | Error payload schema (`Data` for `StatusFault`); default response or statuses from `WithErrorStatuses` |
| SSE | `text/event-stream`; `SSEEvent[Payload](name)` can describe named payload variants |
| WebSocket | `101` handshake and `x-defgo-ws` incoming/outgoing message schemas |

Use tagged inputs for exact parameter/body placement. Arbitrary handwritten
builder logic is not introspected: untagged inputs use type-based conventions.
`NewDocument` accepts `WithDescription` and `WithServer`; registration options
include `WithSummary`, `WithSuccessStatus`, and `WithErrorStatuses`.

### CLI round-trip

Install the isolated development-time CLI, export an importable Go contracts
package, then generate an SDK:

```sh
GOWORK=off go install github.com/defjs/defgo/cmd/defgo@latest
defgo openapi export --pkg ./contracts --out openapi.json --title Orders --version 1.0.0
defgo openapi generate -i openapi.json -o ./sdk --pkg sdk --mode sync --strict-required --error-strategy union
defgo openapi generate -i openapi.json -o ./sdk --pkg sdk --mode sync --strict-required --error-strategy union --check
```

Export discovers exported package-level operation variables, including the `0`
forms. It runs package initialization in an isolated Go subprocess, then validates
the OpenAPI document/model with `libopenapi` before writing the output. Package
initialization therefore runs as it would under `go run`; the target cannot be a
`main` package.

Export flags:

| Flag | Meaning |
| --- | --- |
| `--pkg`, `-p` | Required Go package pattern or directory |
| `--dir` | Working directory for package loading |
| `-o`, `--out` | OpenAPI JSON file; stdout when omitted |
| `--title` | API title; defaults to the first target package name |
| `--version` | API version; defaults to `0.1.0` (not the OpenAPI specification version) |
| `--description` | API description |
| `--server` | Server URL; repeatable |

Generate flags:

| Flag | Meaning |
| --- | --- |
| `-c`, `--config` | JSON or YAML configuration file; explicit flags override it |
| `-i`, `--input` | OpenAPI input |
| `-o`, `--output` | Output directory |
| `--pkg` | Generated package name |
| `-m`, `--mode` | `sync` (default) or `scaffold` |
| `--error-strategy` | `none` (default) or `union` for typed documented JSON errors |
| `--mixed-2xx` | `omit` (default) or `split` for mixed success responses |
| `--strict-required` | Reject missing required response fields |
| `--check` | Report generated-file drift without writing; drift exits nonzero |

`sync` updates owned `*_gen.go` files and removes stale files carrying the generator
ownership header. It refuses to overwrite unmanaged files. `scaffold` creates missing
files and skips existing destinations, allowing manual ownership afterward.
`--check` compares desired generated content without writing (including in scaffold
mode). Keep handwritten WebSocket operations and custom code in separate files
alongside generated operations, for example `socket.go` beside `orders_gen.go`.

## Development and quality gates

Use Go 1.27+. From the repository root, verify all seven modules independently:

```sh
for module in . ./adapter/ws-coder ./adapter/req ./adapter/resty ./oteldefgo ./cmd/defgo ./bench; do
    (cd "$module" &&
        GOWORK=off go vet ./... &&
        GOWORK=off go test -count=1 -race ./...
    ) || exit 1
done
```

Use the same module list without `-race` on Windows. Run all documentation
examples across the root module with:

```sh
GOWORK=off go test -count=1 -v -race -run=Example ./...
```

Run the v0.2.0 release gate with:

```sh
bash scripts/check_coverage.sh
```

Set `RACE=""` on Windows. The script checks `gofmt -l .`, verifies that
`GOWORK=off go list -m all` outputs only `github.com/defjs/defgo`, and runs
`GOWORK=off go test -json -count=1` with **NoSkip** enforcement (rejecting every
`"Action":"skip"` event). It enforces **100.0% statement coverage** across all
11 core packages and all 3 `./adapter/*` modules, **>=90.0% statement coverage**
across every package in `./cmd/defgo/...`, and these seven design red lines:

1. No runtime schema DSL.
2. No replacement concurrency package.
3. No two-state optional wrapper or discriminator registry; use Go pointers,
   `defgo.Patch[T]`, and JSON v2 hooks.
4. No JSON v1 or default unbounded read-all buffering.
5. No JSON `format:` struct-tag options.
6. Standard protocol adapter interfaces with third-party dependencies isolated in
   their own modules.
7. Zero external dependencies in the root module.

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs formatting,
zero-dependency and red-line checks, `go vet`, and `scripts/check_coverage.sh`
across Linux, macOS, and Windows (`RACE=""` on Windows), plus smoke fuzzing on Linux.

## v0.2.0 release tags

Publish coordinated tags for the root and each distributed optional module:

```text
v0.2.0
oteldefgo/v0.2.0
cmd/defgo/v0.2.0
adapter/ws-coder/v0.2.0
adapter/req/v0.2.0
adapter/resty/v0.2.0
```

There is no separate `ws/v0.2.0` tag: `ws` ships with the root. `bench/` remains
an internal development module and is not published.
