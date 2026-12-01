package defgotest_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/defgotest"
)

type message struct {
	Name string `json:"name"`
}

func request(t *testing.T, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, defgotest.DefaultBaseURL+"/items?q=one&q=two", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Test", "original")
	return req
}

func roundTrip(t *testing.T, rt http.RoundTripper) *http.Response {
	t.Helper()
	resp, err := rt.RoundTrip(request(t, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func readBody(t *testing.T, body io.Reader) string {
	t.Helper()
	var b bytes.Buffer
	if _, err := io.Copy(&b, io.LimitReader(body, 32<<20)); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestNewClientOptions(t *testing.T) {
	first := defgotest.TextResponse(200, "first")
	second := defgotest.TextResponse(200, "second")
	for _, tc := range []struct {
		name string
		opts []defgo.ClientOption
		want []string
	}{
		{"default", nil, []string{defgotest.DefaultBaseURL}},
		{"empty", []defgo.ClientOption{nil, defgo.WithEndpoints()}, []string{defgotest.DefaultBaseURL}},
		{"explicit", []defgo.ClientOption{defgo.WithEndpoint("https://custom.test/api")}, []string{"https://custom.test/api"}},
		{"multiple", []defgo.ClientOption{defgo.WithEndpoints("https://one.test", "https://two.test")}, []string{"https://one.test", "https://two.test"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			opts := append(tc.opts, func(*defgo.Client) { calls++ })
			c := defgotest.NewClient(first, opts...)
			if calls != 1 {
				t.Fatalf("options applied %d times", calls)
			}
			var endpoints []string
			for _, member := range c.Members() {
				endpoints = append(endpoints, member.URL)
			}
			if !reflect.DeepEqual(endpoints, tc.want) {
				t.Fatalf("endpoints = %v, want %v", endpoints, tc.want)
			}
			if got := readBody(t, roundTrip(t, c.HTTPTransport()).Body); got != "first" {
				t.Fatalf("body = %q", got)
			}
		})
	}
	c := defgotest.NewClient(first, defgo.WithTransport(second))
	if got := readBody(t, roundTrip(t, c.HTTPTransport()).Body); got != "second" {
		t.Fatalf("transport option did not override handler: %q", got)
	}
	c = defgotest.NewClient(nil, defgo.WithTransport(first))
	if got := readBody(t, roundTrip(t, c.HTTPTransport()).Body); got != "first" {
		t.Fatalf("nil handler replaced supplied transport: %q", got)
	}
	if defgotest.NewClient(nil).HTTPTransport() != http.DefaultTransport {
		t.Fatal("nil handler changed the root default transport")
	}
}

func TestOfflineJSONRoundTrips(t *testing.T) {
	m := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, message{Name: "returned"}))
	c := m.NewClient()
	get := defgo.GET[string, message, message]("get", defgo.QuerySpec[string, message, message]{
		Path: "/items/:id",
		Builder: func(id string) (defgo.QueryPlacement, error) {
			return defgo.QueryPlacement{Path: map[string]string{"id": id}, Query: url.Values{"q": {"one", "two"}}, Headers: http.Header{"X-Test": {"get"}}}, nil
		},
	})
	out, err := get.Do(t.Context(), c, "42")
	if err != nil || out.Name != "returned" {
		t.Fatalf("GET = %+v, %v", out, err)
	}
	r, ok := m.Last()
	if !ok || r.Method != "GET" || r.Path != "/items/42" || r.RawQuery != "q=one&q=two" || r.URL.Host != "test.defgo.local" || r.Headers.Get("X-Test") != "get" || len(r.Body) != 0 {
		t.Fatalf("GET snapshot = %+v", r)
	}
	post := defgo.POST[message, message, message]("post", defgo.BodySpec[message, message, message]{
		Path: "/items", Builder: func(in message) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in}, nil
		},
	})
	out, err = post.Do(t.Context(), c, message{Name: "sent"})
	if err != nil || out.Name != "returned" {
		t.Fatalf("POST = %+v, %v", out, err)
	}
	r, ok = m.Recorder().Last()
	var decoded message
	if !ok || r.DecodeJSON(&decoded) != nil || decoded.Name != "sent" || r.Method != "POST" || r.ContentLength != int64(len(r.Body)) || r.Truncated {
		t.Fatalf("POST snapshot = %+v, decoded = %+v", r, decoded)
	}
	decoded, err = defgotest.DecodeJSON[message](r)
	if err != nil || decoded.Name != "sent" || m.Count() != 2 {
		t.Fatalf("generic decode = %+v, %v; count = %d", decoded, err, m.Count())
	}
}

func TestDecodeJSONOptionsAndErrors(t *testing.T) {
	r := defgotest.RecordedRequest{Body: []byte(`{"NAME":"case-insensitive"}`)}
	var got message
	if err := r.DecodeJSON(&got, jsonv2.MatchCaseInsensitiveNames(true)); err != nil || got.Name != "case-insensitive" {
		t.Fatalf("DecodeJSON options: %+v, %v", got, err)
	}
	got, err := defgotest.DecodeJSON[message](r, jsonv2.MatchCaseInsensitiveNames(true))
	if err != nil || got.Name != "case-insensitive" {
		t.Fatalf("generic options: %+v, %v", got, err)
	}
	if _, err := defgotest.DecodeJSON[message](defgotest.RecordedRequest{Body: []byte(`{`)}); err == nil {
		t.Fatal("invalid JSON accepted")
	}
}

func TestJSONStatusErrors(t *testing.T) {
	op := defgo.GET[defgo.NoBody, message, message]("get", defgo.QuerySpec[defgo.NoBody, message, message]{Path: "/missing"})
	for _, status := range []int{404, 422} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			m := defgotest.NewMockTransport(defgotest.JSONResponse(status, message{Name: "problem"}))
			_, err := op.Do(t.Context(), m.NewClient(), defgo.NoBody{})
			fault, ok := op.AsStatusError(err)
			if !ok || defgo.CodeOf(err) != defgo.FaultHTTPStatus || fault.Status != status || fault.Data.Name != "problem" {
				t.Fatalf("status error = %#v, %v", fault, err)
			}
		})
	}
}

type trackedBody struct {
	io.Reader
	read     int64
	closed   bool
	closeErr error
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += int64(n)
	return n, err
}
func (b *trackedBody) Close() error { b.closed = true; return b.closeErr }

func TestFaultyHTMLDrainCap(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(strconv.FormatBool(large), func(t *testing.T) {
			fixture := defgotest.FaultyHTMLResponse(502)
			if large {
				fixture = defgotest.FaultyHTMLResponse(502, "<html>", strings.Repeat("x", 32<<10), "</html>")
			}
			var tracked *trackedBody
			var length int64
			handler := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := fixture.RoundTrip(req)
				length = resp.ContentLength
				tracked = &trackedBody{Reader: resp.Body}
				resp.Body = tracked
				return resp, err
			})
			c := defgotest.NewClient(handler)
			op := defgo.GET0[message, message]("html", defgo.QuerySpec0[message, message]{Path: "/"})
			_, err := op.Do(t.Context(), c)
			if defgo.CodeOf(err) != defgo.FaultResMediaTypeInvalid {
				t.Fatalf("fault = %v", err)
			}
			if !tracked.closed || tracked.read != min(length, c.MaxDrainBytes()) {
				t.Fatalf("drain = %d, closed = %v, cap = %d", tracked.read, tracked.closed, c.MaxDrainBytes())
			}
		})
	}
	resp := roundTrip(t, defgotest.FaultyHTMLResponse(0))
	if resp.StatusCode != 502 || resp.Header.Get("Content-Type") != "text/html; charset=utf-8" || !strings.Contains(readBody(t, resp.Body), "Bad Gateway") {
		t.Fatal("default HTML response is incomplete")
	}
}

func TestRetrySequence(t *testing.T) {
	m := defgotest.NewMockTransport(defgotest.Sequence(
		defgotest.JSONResponse(503, message{Name: "busy"}, defgotest.WithHeader("X-Step", "1")),
		defgotest.JSONResponse(429, message{Name: "slow down"}, defgotest.WithHeader("Retry-After", "0"), defgotest.WithHeader("X-Step", "2")),
		defgotest.JSONResponse(200, message{Name: "done"}),
	))
	var retries []defgo.RetryContext
	c := m.NewClient(defgo.WithRetry(defgo.RetryOptions{
		MaxRetries: 2, BaseDelay: time.Nanosecond, MaxDelay: time.Nanosecond, Jitter: -1,
		ShouldRetry: func(rc defgo.RetryContext) (bool, error) {
			retries = append(retries, rc)
			return rc.Retryable, nil
		},
	}), defgo.WithInterceptors(defgo.HTTPInterceptor(func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
		req.Headers.Set("X-Attempt", strconv.Itoa(req.Attempt))
		return next(ctx, req)
	})))
	op := defgo.GET0[message, message]("retry", defgo.QuerySpec0[message, message]{Path: "/retry"})
	out, err := op.Do(t.Context(), c)
	if err != nil || out.Name != "done" || m.Count() != 3 {
		t.Fatalf("retry = %+v, %v; count = %d", out, err, m.Count())
	}
	if len(retries) != 2 || retries[0].Status != 503 || retries[1].Status != 429 || !retries[1].HasRetryAfter || retries[1].RetryAfter != 0 || retries[1].Headers.Get("X-Step") != "2" {
		t.Fatalf("retry contexts = %+v", retries)
	}
	for i, req := range m.Requests() {
		if req.Headers.Get("X-Attempt") != strconv.Itoa(i+1) || req.Path != "/retry" {
			t.Fatalf("attempt %d = %+v", i+1, req)
		}
	}
}

func TestRecorderSnapshotsAndReset(t *testing.T) {
	r := defgotest.NewRecorder(nil)
	if _, ok := r.Last(); ok {
		t.Fatal("empty recorder has a last request")
	}
	for _, index := range []int{-1, 0, 1} {
		if _, ok := r.At(index); ok {
			t.Fatalf("empty At(%d) succeeded", index)
		}
	}
	original := &trackedBody{Reader: strings.NewReader(`{"name":"sent"}`)}
	req := request(t, original)
	req.ContentLength = int64(len(`{"name":"sent"}`))
	rt := r.Wrap(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if r.Count() != 1 || !original.closed {
			t.Fatal("capture and close must precede dispatch")
		}
		if got := readBody(t, req.Body); got != `{"name":"sent"}` {
			t.Fatalf("body not restored: %q", got)
		}
		req.URL.Path = "/changed"
		req.URL.RawQuery = "q=changed"
		req.Header.Set("X-Test", "changed")
		return defgotest.TextResponse(200, "ok").RoundTrip(req)
	}))
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	mutate := func(snapshot defgotest.RecordedRequest) {
		snapshot.URL.Path = "/mutated"
		snapshot.Query["q"][0] = "mutated"
		snapshot.Headers["X-Test"][0] = "mutated"
		snapshot.Body[0] = '!'
	}
	last, _ := r.Last()
	mutate(last)
	at, _ := r.At(0)
	mutate(at)
	all := r.Requests()
	mutate(all[0])
	all[0] = defgotest.RecordedRequest{}
	got, _ := r.Last()
	if got.URL.Path != "/items" || got.URL.RawQuery != "q=one&q=two" || got.Query["q"][0] != "one" || got.Headers.Get("X-Test") != "original" || string(got.Body) != `{"name":"sent"}` {
		t.Fatalf("snapshot aliases caller data: %+v", got)
	}
	r.Reset()
	if r.Count() != 0 || len(r.Requests()) != 0 {
		t.Fatal("Reset did not empty recorder")
	}
	if _, ok := r.Last(); ok {
		t.Fatal("Reset left a last request")
	}
	if _, ok := r.At(0); ok {
		t.Fatal("Reset left an indexed request")
	}
	m := defgotest.NewMockTransport(nil)
	if resp := roundTrip(t, m); resp.StatusCode != 404 || m.Count() != 1 {
		t.Fatal("nil handler did not return a recorded offline 404")
	}
	m.Reset()
	if m.Count() != 0 {
		t.Fatal("MockTransport.Reset did not forward")
	}
}

func TestRecorderBoundedCapturePreservesBody(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int64
		body  string
	}{
		{"below", 4, "abc"}, {"exact", 4, "abcd"}, {"over", 4, "abcdef"},
		{"zero", 0, "abc"}, {"negative", -1, "abc"}, {"empty", 4, ""},
		{"max-int", math.MaxInt64, "abc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := defgotest.NewRecorder(defgotest.WithMaxCapturedBodyBytes(tc.limit))
			body := &trackedBody{Reader: strings.NewReader(tc.body)}
			req := request(t, body)
			req.ContentLength = int64(len(tc.body))
			limit := max(0, tc.limit)
			rt := r.Wrap(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				maxRead := limit
				if maxRead < math.MaxInt64 {
					maxRead++
				}
				if body.read > maxRead {
					t.Fatalf("capture read %d > %d", body.read, maxRead)
				}
				if got := readBody(t, req.Body); got != tc.body {
					t.Fatalf("handler body = %q, want %q", got, tc.body)
				}
				return defgotest.TextResponse(200, "ok").RoundTrip(req)
			}))
			resp, err := rt.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			got, ok := r.Last()
			want := tc.body[:min(int64(len(tc.body)), limit)]
			if !ok || string(got.Body) != want || got.Truncated != (int64(len(tc.body)) > limit) || !body.closed || got.ContentLength != int64(len(tc.body)) {
				t.Fatalf("capture = %+v, closed = %v", got, body.closed)
			}
		})
	}
	m := defgotest.NewMockTransport(nil)
	body := &trackedBody{Reader: strings.NewReader(strings.Repeat("x", (16<<20)+2))}
	resp, err := m.RoundTrip(request(t, body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	got, _ := m.Last()
	if !got.Truncated || len(got.Body) != 16<<20 || body.read != (16<<20)+1 || !body.closed {
		t.Fatalf("default limit: captured=%d read=%d truncated=%v closed=%v", len(got.Body), body.read, got.Truncated, body.closed)
	}
}

type failedReader struct{ err error }

func (r failedReader) Read(p []byte) (int, error) { return copy(p, "bad"), r.err }

func TestRecorderCaptureErrors(t *testing.T) {
	readErr, closeErr := errors.New("read failed"), errors.New("close failed")
	for _, tc := range []struct {
		name   string
		reader io.Reader
		want   error
	}{
		{"read", failedReader{readErr}, readErr},
		{"close", strings.NewReader("ok"), closeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := defgotest.NewRecorder()
			body := &trackedBody{Reader: tc.reader, closeErr: closeErr}
			rt := r.Wrap(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				t.Error("handler invoked after capture failure")
				return nil, nil
			}))
			resp, err := rt.RoundTrip(request(t, body))
			if resp != nil || !errors.Is(err, tc.want) || !errors.Is(err, closeErr) || !body.closed || r.Count() != 1 {
				t.Fatalf("capture failure: response=%v err=%v closed=%v count=%d", resp, err, body.closed, r.Count())
			}
		})
	}
}

func TestResponseBuildersReplayAndSnapshot(t *testing.T) {
	data := []byte("binary\x00")
	headers := http.Header{"X-Multi": {"one", "two"}}
	option := defgotest.WithHeaders(headers)
	headers["X-Multi"][0] = "mutated"
	bytesResponse := defgotest.BytesResponse(201, "application/octet-stream", data, option, nil, defgotest.WithHeader("X-Test", "yes"))
	data[0] = '!'
	jsonBody := map[string]string{"name": "before"}
	jsonResponse := defgotest.JSONResponse(202, jsonBody)
	jsonBody["name"] = "after"
	for _, tc := range []struct {
		name, body, contentType string
		status                  int
		handler                 http.RoundTripper
	}{
		{"bytes", "binary\x00", "application/octet-stream", 201, bytesResponse},
		{"text", "hello", "text/plain; charset=utf-8", 200, defgotest.TextResponse(200, "hello")},
		{"json", `{"name":"before"}`, "application/json; charset=utf-8", 202, jsonResponse},
		{"override", "text", "custom/type", 200, defgotest.TextResponse(200, "text", defgotest.WithContentType("custom/type"))},
		{"empty-type", "", "", 204, defgotest.BytesResponse(204, "", nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var previous *http.Response
			for range 3 {
				resp := roundTrip(t, tc.handler)
				if resp == previous || resp.StatusCode != tc.status || resp.Header.Get("Content-Type") != tc.contentType || resp.ContentLength != int64(len(tc.body)) || resp.Status != strconv.Itoa(tc.status)+" "+http.StatusText(tc.status) || resp.Request == nil {
					t.Fatalf("response = %+v", resp)
				}
				if tc.name == "bytes" && !reflect.DeepEqual(resp.Header.Values("X-Multi"), []string{"one", "two"}) {
					t.Fatalf("headers were not snapshotted: %v", resp.Header)
				}
				if got := readBody(t, resp.Body); got != tc.body {
					t.Fatalf("body = %q, want %q", got, tc.body)
				}
				resp.Header.Set("Content-Type", "mutated")
				if tc.name == "bytes" {
					resp.Header["X-Multi"][0] = "mutated"
				}
				resp.Body.Close()
				previous = resp
			}
		})
	}
	boom := errors.New("transport failure")
	for range 2 {
		body := &trackedBody{Reader: strings.NewReader("request")}
		resp, err := defgotest.ErrorResponse(boom).RoundTrip(request(t, body))
		if resp != nil || !errors.Is(err, boom) || !body.closed {
			t.Fatalf("ErrorResponse = %v, %v, closed=%v", resp, err, body.closed)
		}
	}
	badJSON := defgotest.JSONResponse(200, make(chan int))
	for range 2 {
		resp, err := badJSON.RoundTrip(request(t, nil))
		if resp != nil || err == nil {
			t.Fatalf("JSON marshal failure = %v, %v", resp, err)
		}
	}
}

func TestSSEFormattingAndChunks(t *testing.T) {
	frames := []defgotest.SSEFrame{
		{ID: "42", Event: "update", Data: "first\r\nsecond\n", Retry: 1200, Comments: []string{"heartbeat", "two\r\nlines"}},
		{Raw: ": raw\r\ndata: verbatim\r\n\r\n", ID: "ignored", Data: "ignored"},
		{Comments: []string{""}, Retry: -1},
		{},
	}
	want := []string{
		": heartbeat\n: two\n: lines\nid: 42\nevent: update\ndata: first\ndata: second\ndata: \nretry: 1200\n\n",
		": raw\r\ndata: verbatim\r\n\r\n", ": \n\n", "\n",
	}
	if got := string(defgotest.FormatSSEStream(frames...)); got != strings.Join(want, "") {
		t.Fatalf("SSE format = %q", got)
	}
	fixture := defgotest.SSEResponse(frames...)
	frames[0].Comments[0] = "mutated"
	frames[0].Data = "mutated"
	for range 2 {
		resp := roundTrip(t, fixture)
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" || resp.Header.Get("Cache-Control") != "no-cache" || resp.ContentLength != -1 {
			t.Fatalf("SSE headers = %+v", resp)
		}
		assertChunks(t, resp.Body, want, io.EOF)
		resp.Header.Set("Cache-Control", "mutated")
	}
	resp := roundTrip(t, fixture)
	var b bytes.Buffer
	buf := make([]byte, 3)
	for {
		n, err := resp.Body.Read(buf)
		b.Write(buf[:n])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || n == 0 {
			t.Fatalf("small buffer read = %d, %v", n, err)
		}
	}
	if b.String() != strings.Join(want, "") {
		t.Fatal("small reads lost chunk bytes")
	}
	assertChunks(t, roundTrip(t, defgotest.SSEResponse()).Body, nil, io.EOF)
}

func assertChunks(t *testing.T, body io.Reader, chunks []string, terminal error) {
	t.Helper()
	buf := make([]byte, 4096)
	for _, want := range chunks {
		if n, err := body.Read(nil); n != 0 || err != nil {
			t.Fatalf("zero-byte read = %d, %v", n, err)
		}
		n, err := body.Read(buf)
		if err != nil || string(buf[:n]) != want {
			t.Fatalf("chunk = %q, %v; want %q", buf[:n], err, want)
		}
	}
	for range 2 {
		if n, err := body.Read(buf); n != 0 || !errors.Is(err, terminal) {
			t.Fatalf("terminal read = %d, %v; want %v", n, err, terminal)
		}
	}
}

func TestSSEAbruptEOFAndClose(t *testing.T) {
	frame := defgotest.SSEFrame{ID: "1", Data: "ready"}
	chunk := string(defgotest.FormatSSEStream(frame))
	partial := "data: incom"
	customErr := errors.New("connection dropped")
	for _, tc := range []struct {
		name    string
		handler http.RoundTripper
		chunks  []string
		err     error
	}{
		{"raw", defgotest.SSEAbruptEOF(chunk, partial, nil), []string{chunk, partial}, io.ErrUnexpectedEOF},
		{"frames", defgotest.SSEAbruptEOFFrames([]defgotest.SSEFrame{frame, frame}, partial, nil), []string{chunk, chunk, partial}, io.ErrUnexpectedEOF},
		{"custom", defgotest.SSEAbruptEOF(chunk, partial, customErr), []string{chunk, partial}, customErr},
		{"frames-custom", defgotest.SSEAbruptEOFFrames([]defgotest.SSEFrame{frame}, partial, customErr), []string{chunk, partial}, customErr},
		{"empty-chunks", defgotest.SSEAbruptEOF("", "", nil), nil, io.ErrUnexpectedEOF},
		{"partial-only", defgotest.SSEAbruptEOFFrames(nil, partial, nil), []string{partial}, io.ErrUnexpectedEOF},
		{"normal", defgotest.SSEResponse(frame), []string{chunk}, io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 2 {
				assertChunks(t, roundTrip(t, tc.handler).Body, tc.chunks, tc.err)
			}
			resp := roundTrip(t, tc.handler)
			if err := resp.Body.Close(); err != nil {
				t.Fatal(err)
			}
			if err := resp.Body.Close(); err != nil {
				t.Fatal(err)
			}
			if n, err := resp.Body.Read(make([]byte, 128)); n != 0 || !errors.Is(err, net.ErrClosed) {
				t.Fatalf("read after early Close = %d, %v", n, err)
			}
		})
	}
}

func TestSequenceExhaustionAndHandlerSnapshot(t *testing.T) {
	handlers := []http.RoundTripper{defgotest.TextResponse(200, "one"), defgotest.TextResponse(201, "two")}
	seq := defgotest.Sequence(handlers...)
	handlers[0] = defgotest.TextResponse(500, "mutated")
	for _, want := range []string{"one", "two"} {
		if got := readBody(t, roundTrip(t, seq).Body); got != want {
			t.Fatalf("sequence body = %q, want %q", got, want)
		}
	}
	for _, rt := range []http.RoundTripper{seq, defgotest.Sequence(), defgotest.Sequence(nil)} {
		body := &trackedBody{Reader: strings.NewReader("request")}
		resp, err := rt.RoundTrip(request(t, body))
		if resp != nil || err == nil || !strings.Contains(err.Error(), "sequence") || !body.closed {
			t.Fatalf("sequence failure = %v, %v, closed=%v", resp, err, body.closed)
		}
	}
}

func TestConcurrentMockRecorderSequence(t *testing.T) {
	const workers = 32
	handlers := make([]http.RoundTripper, workers)
	var hits [workers]atomic.Int32
	shared := defgotest.JSONResponse(200, message{Name: "ok"}, defgotest.WithHeader("X-Shared", "original"))
	for i := range workers {
		handlers[i] = defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			hits[i].Add(1)
			resp, err := shared.RoundTrip(req)
			resp.Header.Set("X-Sequence", strconv.Itoa(i))
			return resp, err
		})
	}
	m := defgotest.NewMockTransport(defgotest.Sequence(handlers...))
	c := m.NewClient()
	op := defgo.POST[message, message, message]("concurrent", defgo.BodySpec[message, message, message]{
		Path: "/concurrent", Builder: func(in message) (defgo.BodyPlacement, error) {
			return defgo.BodyPlacement{Body: in, Headers: http.Header{"X-Caller": {in.Name}}}, nil
		},
	})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			var meta defgo.ResponseMeta
			out, err := op.Do(t.Context(), c, message{Name: strconv.Itoa(i)}, defgo.WithResponseMeta(&meta))
			if err != nil || out.Name != "ok" || meta.Headers.Get("X-Shared") != "original" {
				t.Errorf("concurrent request %d = %+v, %v, %v", i, out, err, meta.Headers)
			}
			meta.Headers.Set("X-Shared", "mutated")
			m.Count()
			m.Recorder().At(0)
			m.Last()
			for _, snapshot := range m.Requests() {
				snapshot.URL.Path = "/mutated"
				snapshot.Headers.Set("X-Caller", "mutated")
				if len(snapshot.Body) > 0 {
					snapshot.Body[0] = '!'
				}
			}
		})
	}
	wg.Wait()
	if m.Count() != workers {
		t.Fatalf("count = %d", m.Count())
	}
	seen := make(map[string]bool)
	for _, snapshot := range m.Requests() {
		got, err := defgotest.DecodeJSON[message](snapshot)
		if err != nil || snapshot.Path != "/concurrent" || snapshot.URL.Path != "/concurrent" || snapshot.Headers.Get("X-Caller") != got.Name || seen[got.Name] {
			t.Fatalf("corrupted concurrent snapshot: %+v, %v", snapshot, err)
		}
		seen[got.Name] = true
	}
	for i := range workers {
		if hits[i].Load() != 1 {
			t.Fatalf("sequence handler %d called %d times", i, hits[i].Load())
		}
	}
	if resp, err := m.RoundTrip(request(t, nil)); resp != nil || err == nil || m.Count() != workers+1 {
		t.Fatalf("concurrent sequence exhaustion: %v, %v, count=%d", resp, err, m.Count())
	}
}

func TestConcurrentResetAndStreamClose(t *testing.T) {
	m := defgotest.NewMockTransport(defgotest.SSEResponse(defgotest.SSEFrame{Data: "event"}))
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			resp, err := m.RoundTrip(request(t, nil))
			if err != nil {
				t.Error(err)
				return
			}
			var readers sync.WaitGroup
			readers.Go(func() { resp.Body.Read(make([]byte, 64)) })
			readers.Go(func() { resp.Body.Close() })
			m.Count()
			m.Last()
			m.Recorder().At(0)
			m.Requests()
			m.Reset()
			readers.Wait()
		})
	}
	wg.Wait()
	m.Reset()
	if m.Count() != 0 {
		t.Fatal("final Reset did not clear concurrent records")
	}
}
