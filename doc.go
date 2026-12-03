// Package defgo defines and executes typed HTTP operations using the Go standard
// library. A [Client] shares endpoint selection, transports, and retry policies
// across HTTP, server-sent events, and WebSockets.
//
// Operation inputs bind wire locations through struct tags (`path`, `query`,
// `header`, `cookie`, `body` (`json`, `form`, `raw`, `stream`, `multipart`),
// `json`, `defgo:"-"`) compiled at construction time via [NewRequest], [Define],
// [GET], [HEAD], [POST], [PUT], [PATCH], and [DELETE]. Pass optional logical
// metadata (such as `"name"` or `"operationId"`) via [WithMeta]. Use Go
// `struct{}` for empty requests or responses, `*T` with `omitzero` for nullable
// or optional JSON fields, and [errors.AsType] with [*HTTPError] to inspect
// non-2xx responses.
//
// HTTP and SSE calls compose standard [Middleware]
// (`func(http.RoundTripper) http.RoundTripper`) at either the outer logical
// layer ([WithMiddleware]) or per-attempt transport layer ([WithAttemptMiddleware]).
//
// The root module includes [github.com/ecospec/defgo/balancer] for endpoint
// selection and outlier detection, [github.com/ecospec/defgo/sse] for typed
// event streams, [github.com/ecospec/defgo/ws] for typed WebSocket sessions,
// [github.com/ecospec/defgo/middleware] for authentication, concurrency limits,
// idempotency, and logging, and [github.com/ecospec/defgo/defgotest] for offline
// testing.
//
// The separate [github.com/ecospec/defgo/ext/otel] module adds OpenTelemetry
// tracing, metrics, and logging. The standalone [github.com/ecospec/defgo/cmd/defgo]
// module provides the defgo generate command for Swagger 2.0 and OpenAPI 3.0–3.2
// specifications.
package defgo
