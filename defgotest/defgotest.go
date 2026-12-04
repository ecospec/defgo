package defgotest

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
)

const DefaultBaseURL = "https://test.defgo.local"

func NewClient(handler http.RoundTripper, opts ...defgo.ClientOption) *defgo.Client {
	if handler != nil {
		opts = append([]defgo.ClientOption{defgo.WithTransport(handler)}, opts...)
	}
	c := defgo.NewClient(opts...)
	if len(c.Endpoints()) == 0 {
		return c.With(defgo.WithEndpoints(DefaultBaseURL))
	}
	return c
}

type (
	RecordedRequest struct {
		Method, Path, RawQuery string
		URL                    *url.URL
		Query                  url.Values
		Headers                http.Header
		Body                   []byte
		ContentLength          int64
		Truncated              bool
	}
	MockTransport struct {
		mu           sync.RWMutex
		requests     []RecordedRequest
		maxBodyBytes int64
		handler      http.RoundTripper
	}
	ResponseOption func(http.Header)
	SSEFrame       struct {
		ID, Event, Data, Raw string
		Retry                int
		Comments             []string
	}
	chunkBody struct {
		mu       sync.Mutex
		chunks   []string
		terminal error
		closed   bool
	}
)

func (r RecordedRequest) DecodeJSON(dst any, opts ...jsonv2.Options) error {
	return jsonv2.Unmarshal(r.Body, dst, opts...)
}
func (r RecordedRequest) clone() RecordedRequest {
	if r.URL != nil {
		r.URL = r.URL.Clone()
	}
	r.Query, r.Headers, r.Body = r.Query.Clone(), r.Headers.Clone(), bytes.Clone(r.Body)
	return r
}
func NewMockTransport(handler http.RoundTripper) *MockTransport {
	if handler == nil {
		handler = TextResponse(http.StatusNotFound, "defgotest: no handler configured")
	}
	return &MockTransport{maxBodyBytes: 16 << 20, handler: handler}
}
func (m *MockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	snap := RecordedRequest{Method: req.Method, Headers: req.Header.Clone(), ContentLength: req.ContentLength}
	if req.URL != nil {
		snap.URL, snap.Path, snap.RawQuery, snap.Query = req.URL.Clone(), req.URL.Path, req.URL.RawQuery, req.URL.Query()
	}
	var capErr error
	if orig := req.Body; orig != nil {
		buf, err := io.ReadAll(io.LimitReader(orig, min(m.maxBodyBytes, 1<<63-2)+1))
		snap.Truncated = int64(len(buf)) > m.maxBodyBytes
		if snap.Body = buf[:min(int64(len(buf)), m.maxBodyBytes)]; snap.Truncated && err == nil {
			req.Body = struct {
				io.Reader
				io.Closer
			}{io.MultiReader(bytes.NewReader(buf), orig), orig}
		} else {
			err = errors.Join(err, orig.Close())
			req.Body = io.NopCloser(bytes.NewReader(buf))
		}
		capErr = err
	}
	m.mu.Lock()
	m.requests = append(m.requests, snap)
	m.mu.Unlock()
	if capErr != nil {
		return nil, fmt.Errorf("defgotest: capture request body: %w", capErr)
	}
	return m.handler.RoundTrip(req)
}
func (m *MockTransport) Count() int { m.mu.RLock(); defer m.mu.RUnlock(); return len(m.requests) }
func (m *MockTransport) Reset()     { m.mu.Lock(); m.requests = nil; m.mu.Unlock() }
func (m *MockTransport) NewClient(opts ...defgo.ClientOption) *defgo.Client {
	return NewClient(m, opts...)
}
func (m *MockTransport) Requests() []RecordedRequest {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]RecordedRequest, len(m.requests))
	for i, r := range m.requests {
		out[i] = r.clone()
	}
	return out
}
func (m *MockTransport) Last() (RecordedRequest, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.requests) == 0 {
		return RecordedRequest{}, false
	}
	return m.requests[len(m.requests)-1].clone(), true
}
func WithHeader(key, val string) ResponseOption { return func(h http.Header) { h.Set(key, val) } }
func WithContentType(ct string) ResponseOption  { return WithHeader("Content-Type", ct) }
func JSONResponse(status int, body any, opts ...ResponseOption) defgo.RoundTripperFunc {
	if data, err := jsonv2.Marshal(body); err != nil {
		return ErrorResponse(err)
	} else {
		return BytesResponse(status, "application/json; charset=utf-8", data, opts...)
	}
}
func TextResponse(status int, body string, opts ...ResponseOption) defgo.RoundTripperFunc {
	return BytesResponse(status, "text/plain; charset=utf-8", []byte(body), opts...)
}
func BytesResponse(status int, contentType string, body []byte, opts ...ResponseOption) defgo.RoundTripperFunc {
	data, h := bytes.Clone(body), make(http.Header)
	if contentType != "" {
		h.Set("Content-Type", contentType)
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	return func(req *http.Request) (*http.Response, error) {
		return newResp(req, status, h, io.NopCloser(bytes.NewReader(data)), int64(len(data))), nil
	}
}
func ErrorResponse(err error) defgo.RoundTripperFunc {
	return func(req *http.Request) (*http.Response, error) { newResp(req, 0, nil, nil, 0); return nil, err }
}
func newResp(req *http.Request, status int, h http.Header, body io.ReadCloser, n int64) *http.Response {
	if req != nil && req.Body != nil {
		_ = req.Body.Close()
	}
	if status == 0 {
		return nil
	}
	return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: h.Clone(), Body: body, ContentLength: n, Request: req}
}
func formatSSEStream(frames ...SSEFrame) []byte {
	var b strings.Builder
	writeLines := func(p, s string) {
		for l := range strings.SplitSeq(strings.ReplaceAll(s, "\r\n", "\n"), "\n") {
			b.WriteString(p + l + "\n")
		}
	}
	for _, f := range frames {
		if f.Raw != "" {
			b.WriteString(f.Raw)
			continue
		}
		for _, c := range f.Comments {
			writeLines(": ", c)
		}
		for _, kv := range [2][2]string{{"id: ", f.ID}, {"event: ", f.Event}} {
			if kv[1] != "" {
				b.WriteString(kv[0] + kv[1] + "\n")
			}
		}
		if f.Data != "" {
			writeLines("data: ", f.Data)
		}
		if f.Retry > 0 {
			fmt.Fprintf(&b, "retry: %d\n", f.Retry)
		}
		b.WriteByte('\n')
	}
	return []byte(b.String())
}
func SSEResponse(events ...SSEFrame) defgo.RoundTripperFunc {
	chunks := make([]string, len(events))
	for i, ev := range events {
		chunks[i] = string(formatSSEStream(ev))
	}
	return sseResponse(chunks, io.EOF)
}
func sseResponse(chunks []string, terminal error) defgo.RoundTripperFunc {
	h := http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}, "Cache-Control": {"no-cache"}}
	return func(req *http.Request) (*http.Response, error) {
		return newResp(req, http.StatusOK, h, &chunkBody{chunks: slices.Clone(chunks), terminal: terminal}, -1), nil
	}
}
func (b *chunkBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, net.ErrClosed
	}
	for len(b.chunks) > 0 && len(b.chunks[0]) == 0 {
		b.chunks = b.chunks[1:]
	}
	if len(p) == 0 {
		return 0, nil
	}
	if len(b.chunks) == 0 {
		return 0, b.terminal
	}
	n := copy(p, b.chunks[0])
	b.chunks[0] = b.chunks[0][n:]
	return n, nil
}
func (b *chunkBody) Close() error { b.mu.Lock(); b.closed = true; b.mu.Unlock(); return nil }
func Sequence(handlers ...http.RoundTripper) http.RoundTripper {
	handlers = slices.Clone(handlers)
	var next atomic.Int64
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		i := int(next.Add(1) - 1)
		if i >= len(handlers) {
			return ErrorResponse(errors.New("defgotest: sequence exhausted")).RoundTrip(req)
		}
		if handlers[i] == nil {
			return ErrorResponse(fmt.Errorf("defgotest: nil sequence handler at index %d", i)).RoundTrip(req)
		}
		return handlers[i].RoundTrip(req)
	})
}
func AssertNoGoroutineLeaks(t testing.TB) {
	t.Helper()
	for deadline := time.Now().Add(200 * time.Millisecond); ; time.Sleep(10 * time.Millisecond) {
		if leaks := leakedGoroutines(); len(leaks) == 0 {
			return
		} else if !time.Now().Before(deadline) {
			t.Errorf("leaked goroutines:\n%s", strings.Join(leaks, "\n\n"))
			return
		}
	}
}
func leakedGoroutines() []string {
	for size := 64 << 10; ; size *= 2 {
		buf := make([]byte, size)
		if n := runtime.Stack(buf, true); n < len(buf) {
			return parseLeakedGoroutines(string(buf[:n]))
		}
	}
}
func parseLeakedGoroutines(snapshot string) []string {
	prefixes := []string{"testing.tRunner(", "testing.runFuzzing.gowrap", "testing.(*M).startAlarm.func", "runtime.", "os/signal.loop(", "os/signal.signal_recv("}
	var leaks []string
	for stack := range strings.SplitSeq(strings.TrimSpace(snapshot), "\n\n") {
		frames, _, _ := strings.Cut(stack, "\ncreated by ")
		if lines := strings.Split(frames, "\n"); len(lines) >= 3 {
			e := lines[len(lines)-2]
			if !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(e, p) }) &&
				!(strings.HasPrefix(e, "main.main(") && strings.Contains(frames, "\ntesting.(*M).Run(")) {
				leaks = append(leaks, stack)
			}
		}
	}
	return leaks
}
