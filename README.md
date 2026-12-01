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

## Modules

| Module | Packages / purpose | External dependencies |
| --- | --- | --- |
| `github.com/defjs/defgo` | `defgo`, `balancer`, `middleware`, `sse`, `defgotest` | **0** (`go 1.27`) |
| `github.com/defjs/defgo/ws` | Typed reconnecting WebSockets | `github.com/coder/websocket` |
| `github.com/defjs/defgo/oteldefgo` | OpenTelemetry instrumentation | OpenTelemetry |
| `github.com/defjs/defgo/cmd/defgo` | OpenAPI CLI | `libopenapi` and supporting parser packages |

Optional modules keep their dependencies out of the root module. `bench/` is a
separate development module for benchmarks. Always use `GOWORK=off` when verifying
an individual module.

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
error strings.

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

Import the separate `github.com/defjs/defgo/ws` module. Define an operation with
`ws.DefineWebSocket(name, ws.Spec[In, InMsg, OutMsg]{...})`; its builder returns
`defgo.WSPlacement`. Call `op.Connect(ctx, client, in)` to obtain a typed
`*ws.Session[InMsg, OutMsg]`.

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

## OpenTelemetry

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

## OpenAPI and handwritten code

Install the isolated CLI and generate an SDK:

```sh
GOWORK=off go install github.com/defjs/defgo/cmd/defgo@latest
defgo openapi generate -i openapi.yaml -o ./sdk --pkg sdk --mode sync
defgo openapi generate -i openapi.yaml -o ./sdk --pkg sdk --mode sync --check
```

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

## Development

Use Go 1.27+. From the repository root, verify each module independently:

```sh
GOWORK=off go vet ./...
GOWORK=off go test -count=1 -race ./...
(cd ws && GOWORK=off go vet ./... && GOWORK=off go test -count=1 -race ./...)
(cd oteldefgo && GOWORK=off go vet ./... && GOWORK=off go test -count=1 -race ./...)
(cd cmd/defgo && GOWORK=off go vet ./... && GOWORK=off go test -count=1 -race ./...)
(cd bench && GOWORK=off go vet ./... && GOWORK=off go test -count=1 -race ./...)
```

Run only the documentation examples and check the root dependency boundary:

```sh
gofmt -l example_test.go sse/example_test.go
GOWORK=off go list -m all
GOWORK=off go vet . ./sse
GOWORK=off go test -count=1 -v -race -run=Example . ./sse
```

The module list must contain only `github.com/defjs/defgo`. CI checks formatting and
JSON/API red lines, then vets and tests every module on Linux, macOS, and Windows.
Linux and macOS use `-race`; Windows runs the same commands without `-race` under
Git Bash.
