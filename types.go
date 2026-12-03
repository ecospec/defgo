package defgo

import (
	"context"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
)

// Middleware wraps an http.RoundTripper to implement cross-cutting behaviors such
// as authentication, logging, tracing, rate limiting, or idempotency keys.
type Middleware func(http.RoundTripper) http.RoundTripper

// RoundTripperFunc adapts an ordinary function into an http.RoundTripper.
type RoundTripperFunc func(*http.Request) (*http.Response, error)

// RoundTrip invokes f(req).
func (f RoundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// StreamBody represents a streaming request or response body.
// If Rewind is set (or Reader implements io.Seeker), retries and auth refresh
// middleware can replay the body across attempts.
type StreamBody struct {
	Reader        io.ReadCloser
	ContentType   string
	ContentLength int64
	Rewind        func() (io.ReadCloser, error)
}

// MultipartBody streams a multipart/form-data payload built freshly per attempt.
type MultipartBody struct {
	Build func(*multipart.Writer) error
}

// Validator validates non-zero operation inputs before dispatch or decoded JSON
// outputs before returning to callers.
type Validator interface {
	Validate() error
}

// ResponseMeta captures execution details from the final transport attempt.
type ResponseMeta struct {
	Status        int
	Headers       http.Header
	URL           string
	Endpoint      string
	Attempt       int
	CorrelationID string
}

// CallInfo describes the current logical operation or transport attempt stored
// in the outgoing request's context.
type CallInfo struct {
	Kind          string
	Method        string
	Path          string
	Endpoint      string
	Attempt       int
	CorrelationID string
	Meta          map[string]any
}

type callInfoKey struct{}

// WithCallInfo attaches a copy of info to ctx. Request.Do and operations in sse
// and ws attach CallInfo automatically before dispatching transport requests.
// Callers typically read it with [CallInfoFromContext] and use WithCallInfo
// directly in custom transport adapters or middleware tests.
func WithCallInfo(ctx context.Context, info CallInfo) context.Context {
	info.Meta = maps.Clone(info.Meta)
	return context.WithValue(ctx, callInfoKey{}, info)
}

// CallInfoFromContext extracts CallInfo attached to ctx, if present.
func CallInfoFromContext(ctx context.Context) (CallInfo, bool) {
	if ctx == nil {
		return CallInfo{}, false
	}
	info, ok := ctx.Value(callInfoKey{}).(CallInfo)
	if !ok {
		return CallInfo{}, false
	}
	info.Meta = maps.Clone(info.Meta)
	return info, true
}
