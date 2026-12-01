// Package defgotest provides offline HTTP transports, request recording, and SSE fixtures.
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

	"github.com/defjs/defgo"
)

const DefaultBaseURL = "https://test.defgo.local"

// NewClient supplies a default endpoint if opts supplies none. Options may override handler.
func NewClient(handler http.RoundTripper, opts ...defgo.ClientOption) *defgo.Client {
	options := make([]defgo.ClientOption, 0, len(opts)+2)
	if handler != nil {
		options = append(options, defgo.WithTransport(handler))
	}
	options = append(options, opts...)
	options = append(options, func(c *defgo.Client) {
		if len(c.Members()) == 0 {
			defgo.WithEndpoint(DefaultBaseURL)(c)
		}
	})
	return defgo.NewClient(options...)
}

// RecordedRequest is an independent snapshot of a request before dispatch.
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

func (r RecordedRequest) DecodeJSON(dst any, opts ...jsonv2.Options) error {
	return jsonv2.Unmarshal(r.Body, dst, opts...)
}

func DecodeJSON[T any](r RecordedRequest, opts ...jsonv2.Options) (T, error) {
	var dst T
	err := r.DecodeJSON(&dst, opts...)
	return dst, err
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

type RecorderOption func(*Recorder)

// WithMaxCapturedBodyBytes limits each snapshot, not the body delivered to the handler.
// Zero or negative limits disable body capture. The default is 16 MiB.
func WithMaxCapturedBodyBytes(limit int64) RecorderOption {
	return func(r *Recorder) { r.maxBodyBytes = max(0, limit) }
}

// Recorder keeps request snapshots in capture order. A zero Recorder captures no body bytes.
// Configure it before use and do not copy it after use.
type Recorder struct {
	mu           sync.RWMutex
	requests     []RecordedRequest
	maxBodyBytes int64
}

func NewRecorder(opts ...RecorderOption) *Recorder {
	r := &Recorder{maxBodyBytes: 16 << 20}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// Wrap captures requests before next runs; a nil next returns an offline 404.
// Complete captures close and replace the original body. Oversized bodies replay
// the prefix followed by the unread tail, leaving closure to next as usual.
// Capture errors are recorded and returned without invoking next.
func (r *Recorder) Wrap(next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = TextResponse(http.StatusNotFound, "defgotest: no handler configured")
	}
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		snapshot := RecordedRequest{Method: req.Method, Headers: req.Header.Clone(), ContentLength: req.ContentLength}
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
				req.Body = &replayBody{Reader: io.MultiReader(bytes.NewReader(captured), original), Closer: original}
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

func (r *Recorder) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.requests)
}

func (r *Recorder) Requests() []RecordedRequest {
	r.mu.RLock()
	defer r.mu.RUnlock()
	requests := make([]RecordedRequest, len(r.requests))
	for i, req := range r.requests {
		requests[i] = req.clone()
	}
	return requests
}

func (r *Recorder) Last() (RecordedRequest, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.requests) == 0 {
		return RecordedRequest{}, false
	}
	return r.requests[len(r.requests)-1].clone(), true
}

func (r *Recorder) At(index int) (RecordedRequest, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if index < 0 || index >= len(r.requests) {
		return RecordedRequest{}, false
	}
	return r.requests[index].clone(), true
}

func (r *Recorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = nil
}

// MockTransport records requests and dispatches them to an offline handler.
// Custom handlers must support concurrent calls if the transport is shared.
type MockTransport struct {
	recorder *Recorder
	handler  http.RoundTripper
}

func NewMockTransport(handler http.RoundTripper, opts ...RecorderOption) *MockTransport {
	r := NewRecorder(opts...)
	return &MockTransport{recorder: r, handler: r.Wrap(handler)}
}

func (m *MockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return m.handler.RoundTrip(req)
}
func (m *MockTransport) Recorder() *Recorder           { return m.recorder }
func (m *MockTransport) Count() int                    { return m.recorder.Count() }
func (m *MockTransport) Requests() []RecordedRequest   { return m.recorder.Requests() }
func (m *MockTransport) Last() (RecordedRequest, bool) { return m.recorder.Last() }
func (m *MockTransport) Reset()                        { m.recorder.Reset() }
func (m *MockTransport) NewClient(opts ...defgo.ClientOption) *defgo.Client {
	return NewClient(m, opts...)
}

type ResponseOption func(http.Header)

// WithHeader replaces the header's values. Later options take precedence.
func WithHeader(key, val string) ResponseOption {
	return func(h http.Header) { h.Set(key, val) }
}

// WithHeaders snapshots h and replaces each supplied header's values.
func WithHeaders(h http.Header) ResponseOption {
	h = h.Clone()
	return func(dst http.Header) {
		for key, values := range h {
			dst[http.CanonicalHeaderKey(key)] = slices.Clone(values)
		}
	}
}

func WithContentType(ct string) ResponseOption { return WithHeader("Content-Type", ct) }

// JSONResponse marshals once. Encoding failures are returned by every RoundTrip.
func JSONResponse(status int, body any, opts ...ResponseOption) defgo.RoundTripperFunc {
	data, err := jsonv2.Marshal(body)
	if err != nil {
		return ErrorResponse(err)
	}
	return BytesResponse(status, "application/json; charset=utf-8", data, opts...)
}

func TextResponse(status int, body string, opts ...ResponseOption) defgo.RoundTripperFunc {
	return BytesResponse(status, "text/plain; charset=utf-8", []byte(body), opts...)
}

// BytesResponse snapshots body and options; each call returns independent headers and a reader.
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
		StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: headers.Clone(), Body: body, ContentLength: length, Request: req,
	}
}

func closeRequest(req *http.Request) {
	if req != nil && req.Body != nil {
		req.Body.Close()
	}
}

func FaultyHTMLResponse(status int, htmlBody ...string) defgo.RoundTripperFunc {
	if status <= 0 {
		status = http.StatusBadGateway
	}
	body := "<!doctype html><html><head><title>502 Bad Gateway</title></head><body><h1>Bad Gateway</h1><p>The upstream server returned an invalid response.</p></body></html>"
	if len(htmlBody) > 0 {
		body = strings.Join(htmlBody, "")
	}
	return TextResponse(status, body, WithContentType("text/html; charset=utf-8"))
}

func ErrorResponse(err error) defgo.RoundTripperFunc {
	return func(req *http.Request) (*http.Response, error) {
		closeRequest(req)
		return nil, err
	}
}

// SSEFrame describes one event. Raw, when nonempty, bypasses all formatting.
type SSEFrame struct {
	ID       string
	Event    string
	Data     string
	Retry    int
	Comments []string
	Raw      string
}

func FormatSSEStream(frames ...SSEFrame) []byte {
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

func SSEResponse(events ...SSEFrame) defgo.RoundTripperFunc {
	chunks := make([]string, len(events))
	for i, event := range events {
		chunks[i] = string(FormatSSEStream(event))
	}
	return sseResponse(chunks, io.EOF)
}

func SSEAbruptEOF(chunk string, partial string, err error) defgo.RoundTripperFunc {
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return sseResponse([]string{chunk, partial}, err)
}

func SSEAbruptEOFFrames(frames []SSEFrame, partial string, err error) defgo.RoundTripperFunc {
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	chunks := make([]string, 0, len(frames)+1)
	for _, frame := range frames {
		chunks = append(chunks, string(FormatSSEStream(frame)))
	}
	return sseResponse(append(chunks, partial), err)
}

func sseResponse(chunks []string, terminal error) defgo.RoundTripperFunc {
	headers := http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}, "Cache-Control": {"no-cache"}}
	return func(req *http.Request) (*http.Response, error) {
		body := &chunkBody{chunks: chunks, terminal: terminal}
		return response(req, http.StatusOK, headers, body, -1), nil
	}
}

// Each Read stays within one nonempty chunk, even if the caller has a larger buffer.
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

// Sequence assigns one handler per call in dispatch order. Handlers execute without
// holding the sequence lock; completion order may differ under concurrency.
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
