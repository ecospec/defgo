// Package defgotest provides offline HTTP transports, request recording,
// SSE fixtures, and goroutine leak assertions.
package defgotest

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/ecospec/defgo"
)

// DefaultBaseURL is the fallback endpoint URL supplied by NewClient when opts
// configure no endpoints.
const DefaultBaseURL = "https://test.defgo.local"

// NewClient constructs a *defgo.Client configured to send traffic through handler
// and defaults to DefaultBaseURL when opts specify no endpoints.
func NewClient(handler http.RoundTripper, opts ...defgo.ClientOption) *defgo.Client {
	options := make([]defgo.ClientOption, 0, len(opts)+1)
	if handler != nil {
		options = append(options, defgo.WithTransport(handler))
	}
	options = append(options, opts...)
	client := defgo.NewClient(options...)
	if len(client.Endpoints()) == 0 {
		client = client.With(defgo.WithEndpoints(DefaultBaseURL))
	}
	return client
}

// RecordedRequest is an independent snapshot of a dispatched HTTP request.
type RecordedRequest struct {
	Method        string
	URL           *url.URL
	Path          string
	RawQuery      string
	Query         url.Values
	Headers       http.Header
	Body          []byte
	ContentLength int64
	Truncated     bool
}

// DecodeJSON unmarshals the recorded request body into dst.
func (r RecordedRequest) DecodeJSON(dst any, opts ...jsonv2.Options) error {
	return jsonv2.Unmarshal(r.Body, dst, opts...)
}

func (r RecordedRequest) clone() RecordedRequest {
	if r.URL != nil {
		r.URL = r.URL.Clone()
	}
	r.Query = r.Query.Clone()
	r.Headers = r.Headers.Clone()
	r.Body = bytes.Clone(r.Body)
	return r
}

type recorder struct {
	mu           sync.RWMutex
	requests     []RecordedRequest
	maxBodyBytes int64
}

func newRecorder(maxBytes int64) *recorder {
	return &recorder{maxBodyBytes: max(0, maxBytes)}
}

func (r *recorder) wrap(next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = TextResponse(http.StatusNotFound, "defgotest: no handler configured")
	}
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		snapshot := RecordedRequest{
			Method:        req.Method,
			Headers:       req.Header.Clone(),
			ContentLength: req.ContentLength,
		}
		if req.URL != nil {
			snapshot.URL = req.URL.Clone()
			snapshot.Path, snapshot.RawQuery = req.URL.Path, req.URL.RawQuery
			snapshot.Query = req.URL.Query()
		}
		var captureErr error
		if req.Body != nil {
			original := req.Body
			limit := r.maxBodyBytes
			if limit < math.MaxInt64 {
				limit++
			}
			var buf bytes.Buffer
			_, captureErr = io.Copy(&buf, io.LimitReader(original, limit))
			captured := buf.Bytes()
			snapshot.Truncated = int64(len(captured)) > r.maxBodyBytes
			snapshot.Body = bytes.Clone(captured[:min(int64(len(captured)), r.maxBodyBytes)])
			if snapshot.Truncated && captureErr == nil {
				req.Body = &replayBody{
					Reader: io.MultiReader(bytes.NewReader(captured), original),
					Closer: original,
				}
			} else {
				captureErr = errors.Join(captureErr, original.Close())
				req.Body = io.NopCloser(bytes.NewReader(captured))
			}
		}
		r.mu.Lock()
		r.requests = append(r.requests, snapshot)
		r.mu.Unlock()
		if captureErr != nil {
			return nil, fmt.Errorf("defgotest: capture request body: %w", captureErr)
		}
		return next.RoundTrip(req)
	})
}

type replayBody struct {
	io.Reader
	io.Closer
}

func (r *recorder) count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.requests)
}

func (r *recorder) requestsList() []RecordedRequest {
	r.mu.RLock()
	defer r.mu.RUnlock()
	requests := make([]RecordedRequest, len(r.requests))
	for i, req := range r.requests {
		requests[i] = req.clone()
	}
	return requests
}

func (r *recorder) last() (RecordedRequest, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.requests) == 0 {
		return RecordedRequest{}, false
	}
	return r.requests[len(r.requests)-1].clone(), true
}

func (r *recorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = nil
}

// MockTransport records requests and dispatches them to an offline handler.
// Custom handlers must support concurrent calls if the transport is shared.
type MockTransport struct {
	rec     *recorder
	handler http.RoundTripper
}

// NewMockTransport returns a MockTransport capturing up to 16 MiB per request
// body before forwarding to handler (or an offline 404 when handler is nil).
func NewMockTransport(handler http.RoundTripper) *MockTransport {
	r := newRecorder(16 << 20)
	return &MockTransport{rec: r, handler: r.wrap(handler)}
}

// RoundTrip records req and dispatches it to the configured handler.
func (m *MockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return m.handler.RoundTrip(req)
}

// Count returns the number of recorded requests.
func (m *MockTransport) Count() int { return m.rec.count() }

// Requests returns cloned snapshots of all recorded requests in arrival order.
func (m *MockTransport) Requests() []RecordedRequest { return m.rec.requestsList() }

// Last returns a clone of the most recently recorded request.
func (m *MockTransport) Last() (RecordedRequest, bool) { return m.rec.last() }

// Reset clears all recorded requests.
func (m *MockTransport) Reset() { m.rec.reset() }

// NewClient creates a *defgo.Client wired to m with DefaultBaseURL unless opts set endpoints.
func (m *MockTransport) NewClient(opts ...defgo.ClientOption) *defgo.Client {
	return NewClient(m, opts...)
}

// ResponseOption customizes offline response headers built by fixture helpers.
type ResponseOption func(http.Header)

// WithHeader replaces key's header values on a fixture response.
func WithHeader(key, val string) ResponseOption {
	return func(h http.Header) { h.Set(key, val) }
}

// WithContentType sets the Content-Type header on a fixture response.
func WithContentType(ct string) ResponseOption { return WithHeader("Content-Type", ct) }

// JSONResponse returns an offline RoundTripper yielding a JSON response with status.
func JSONResponse(status int, body any, opts ...ResponseOption) defgo.RoundTripperFunc {
	data, err := jsonv2.Marshal(body)
	if err != nil {
		return ErrorResponse(err)
	}
	return BytesResponse(status, "application/json; charset=utf-8", data, opts...)
}

// TextResponse returns an offline RoundTripper yielding a UTF-8 plain text response.
func TextResponse(status int, body string, opts ...ResponseOption) defgo.RoundTripperFunc {
	return BytesResponse(status, "text/plain; charset=utf-8", []byte(body), opts...)
}

// BytesResponse snapshots body and opts and serves fresh responses per call.
func BytesResponse(status int, contentType string, body []byte, opts ...ResponseOption) defgo.RoundTripperFunc {
	data := bytes.Clone(body)
	h := make(http.Header)
	if contentType != "" {
		h.Set("Content-Type", contentType)
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	h = h.Clone()
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return response(req, status, h, io.NopCloser(bytes.NewReader(data)), int64(len(data))), nil
	})
}

func response(req *http.Request, status int, headers http.Header, body io.ReadCloser, length int64) *http.Response {
	closeRequest(req)
	return &http.Response{
		StatusCode:    status,
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        headers.Clone(),
		Body:          body,
		ContentLength: length,
		Request:       req,
	}
}

func closeRequest(req *http.Request) {
	if req != nil && req.Body != nil {
		_ = req.Body.Close()
	}
}

// ErrorResponse returns an offline RoundTripper that always returns err.
func ErrorResponse(err error) defgo.RoundTripperFunc {
	return func(req *http.Request) (*http.Response, error) {
		closeRequest(req)
		return nil, err
	}
}

// SSEFrame describes one SSE event. When Raw is non-empty, all other fields are ignored.
type SSEFrame struct {
	ID       string
	Event    string
	Data     string
	Retry    int
	Comments []string
	Raw      string
}

// formatSSEStream formats frames into an RFC-compliant text/event-stream payload.
func formatSSEStream(frames ...SSEFrame) []byte {
	var b strings.Builder
	for _, frame := range frames {
		if frame.Raw != "" {
			b.WriteString(frame.Raw)
			continue
		}
		for _, comment := range frame.Comments {
			for line := range strings.SplitSeq(strings.ReplaceAll(comment, "\r\n", "\n"), "\n") {
				fmt.Fprintf(&b, ": %s\n", line)
			}
		}
		if frame.ID != "" {
			fmt.Fprintf(&b, "id: %s\n", frame.ID)
		}
		if frame.Event != "" {
			fmt.Fprintf(&b, "event: %s\n", frame.Event)
		}
		if frame.Data != "" {
			for line := range strings.SplitSeq(strings.ReplaceAll(frame.Data, "\r\n", "\n"), "\n") {
				fmt.Fprintf(&b, "data: %s\n", line)
			}
		}
		if frame.Retry > 0 {
			fmt.Fprintf(&b, "retry: %d\n", frame.Retry)
		}
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

// SSEResponse streams each SSEFrame as an independent response chunk ending in io.EOF.
func SSEResponse(events ...SSEFrame) defgo.RoundTripperFunc {
	chunks := make([]string, len(events))
	for i, event := range events {
		chunks[i] = string(formatSSEStream(event))
	}
	return sseResponse(chunks, io.EOF)
}

func sseResponse(chunks []string, terminal error) defgo.RoundTripperFunc {
	headers := http.Header{
		"Content-Type":  {"text/event-stream; charset=utf-8"},
		"Cache-Control": {"no-cache"},
	}
	return func(req *http.Request) (*http.Response, error) {
		body := &chunkBody{chunks: chunks, terminal: terminal}
		return response(req, http.StatusOK, headers, body, -1), nil
	}
}

type chunkBody struct {
	mu       sync.Mutex
	chunks   []string
	index    int
	offset   int
	terminal error
	closed   bool
}

func (b *chunkBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, net.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	for b.index < len(b.chunks) {
		chunk := b.chunks[b.index]
		if b.offset == len(chunk) {
			b.index++
			b.offset = 0
			continue
		}
		n := copy(p, chunk[b.offset:])
		b.offset += n
		return n, nil
	}
	return 0, b.terminal
}

func (b *chunkBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

// Sequence assigns one handler per call in dispatch order. Handlers execute
// without holding the sequence lock; completion order may differ under concurrency.
func Sequence(handlers ...http.RoundTripper) http.RoundTripper {
	handlers = slices.Clone(handlers)
	var mu sync.Mutex
	index := 0
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		if index == len(handlers) {
			mu.Unlock()
			return ErrorResponse(errors.New("defgotest: sequence exhausted")).RoundTrip(req)
		}
		next, attempt := handlers[index], index
		index++
		mu.Unlock()
		if next == nil {
			return ErrorResponse(fmt.Errorf("defgotest: nil sequence handler at index %d", attempt)).RoundTrip(req)
		}
		return next.RoundTrip(req)
	})
}
