package defgo

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
)

var (
	// ErrBodyTooLarge reports that a response body, SSE event/stream, or
	// WebSocket message exceeded the configured byte limit.
	ErrBodyTooLarge = errors.New("defgo: body limit exceeded")

	// ErrStreamNotSeekable reports that a StreamBody cannot be replayed across retries.
	ErrStreamNotSeekable = errors.New("defgo: stream body is not seekable")

	// ErrInvalidMediaType reports an unexpected Content-Type when decoding JSON or SSE.
	ErrInvalidMediaType = errors.New("defgo: unexpected media type")
)

// HTTPError represents a completed HTTP response with a non-2xx status code.
// Use errors.AsType[*defgo.HTTPError](err) to inspect status codes, headers,
// raw body bytes, or decode structured error payloads via DecodeJSON.
type HTTPError struct {
	StatusCode    int
	Header        http.Header
	Body          []byte
	Method        string
	URL           string
	Endpoint      string
	CorrelationID string
	Attempt       int
}

// Error implements the error interface.
func (e *HTTPError) Error() string {
	if e == nil {
		return "defgo: <nil HTTPError>"
	}
	if e.Method != "" && e.URL != "" {
		return fmt.Sprintf("defgo: %s %s: HTTP %d", e.Method, e.URL, e.StatusCode)
	}
	return fmt.Sprintf("defgo: HTTP %d", e.StatusCode)
}

// DecodeJSON unmarshals the raw error response body into dst using optional json/v2 options.
func (e *HTTPError) DecodeJSON(dst any, opts ...jsonv2.Options) error {
	if e == nil {
		return errors.New("defgo: nil HTTPError")
	}
	return jsonv2.Unmarshal(e.Body, dst, opts...)
}
