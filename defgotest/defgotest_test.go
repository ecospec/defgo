package defgotest_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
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
	t.Cleanup(func() { _ = resp.Body.Close() })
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
		{"explicit", []defgo.ClientOption{defgo.WithEndpoints("https://custom.test/api")}, []string{"https://custom.test/api"}},
		{"multiple", []defgo.ClientOption{defgo.WithEndpoints("https://one.test", "https://two.test")}, []string{"https://one.test", "https://two.test"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			opts := append(tc.opts, func(*defgo.Client) { calls++ })
			c := defgotest.NewClient(first, opts...)
			if calls != 1 {
				t.Fatalf("options applied %d times", calls)
			}
			if !reflect.DeepEqual(c.Endpoints(), tc.want) {
				t.Fatalf("endpoints = %v, want %v", c.Endpoints(), tc.want)
			}
			if got := readBody(t, roundTrip(t, c.Transport()).Body); got != "first" {
				t.Fatalf("body = %q", got)
			}
		})
	}
	c := defgotest.NewClient(first, defgo.WithTransport(second))
	if got := readBody(t, roundTrip(t, c.Transport()).Body); got != "second" {
		t.Fatalf("transport option did not override handler: %q", got)
	}
	c = defgotest.NewClient(nil, defgo.WithTransport(first))
	if got := readBody(t, roundTrip(t, c.Transport()).Body); got != "first" {
		t.Fatalf("nil handler replaced supplied transport: %q", got)
	}
	if defgotest.NewClient(nil).Transport() != http.DefaultTransport {
		t.Fatal("nil handler changed the root default transport")
	}
}

func TestOfflineJSONRoundTrips(t *testing.T) {
	m := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, message{Name: "returned"}))
	c := m.NewClient()
	type getIn struct {
		ID string   `path:"id"`
		Q  []string `query:"q"`
		H  string   `header:"X-Test"`
	}
	get := defgo.GET[getIn, message]("/items/{id}", defgo.WithMeta(map[string]any{"name": "get"}))
	out, err := get.Do(t.Context(), c, getIn{ID: "42", Q: []string{"one", "two"}, H: "get"})
	if err != nil || out.Name != "returned" {
		t.Fatalf("GET = %+v, %v", out, err)
	}
	r, ok := m.Last()
	if !ok || r.Method != "GET" || r.Path != "/items/42" || r.RawQuery != "q=one&q=two" || r.URL.Host != "test.defgo.local" || r.Headers.Get("X-Test") != "get" || len(r.Body) != 0 {
		t.Fatalf("GET snapshot = %+v", r)
	}
	post := defgo.POST[struct {
		Body message `body:"json"`
	}, message]("/items")
	out, err = post.Do(t.Context(), c, struct {
		Body message `body:"json"`
	}{Body: message{Name: "sent"}})
	if err != nil || out.Name != "returned" {
		t.Fatalf("POST = %+v, %v", out, err)
	}
	r, ok = m.Last()
	var decoded message
	if !ok || r.DecodeJSON(&decoded) != nil || decoded.Name != "sent" || r.Method != "POST" || r.ContentLength != int64(len(r.Body)) || r.Truncated {
		t.Fatalf("POST snapshot = %+v, decoded = %+v", r, decoded)
	}
	if m.Count() != 2 {
		t.Fatalf("count = %d", m.Count())
	}
}

func TestDecodeJSONOptionsAndErrors(t *testing.T) {
	r := defgotest.RecordedRequest{Body: []byte(`{"NAME":"case-insensitive"}`)}
	var got message
	if err := r.DecodeJSON(&got, jsonv2.MatchCaseInsensitiveNames(true)); err != nil || got.Name != "case-insensitive" {
		t.Fatalf("DecodeJSON options: %+v, %v", got, err)
	}
	if err := (defgotest.RecordedRequest{Body: []byte(`{`)}).DecodeJSON(&got); err == nil {
		t.Fatal("invalid JSON accepted")
	}
}

func TestJSONStatusErrors(t *testing.T) {
	op := defgo.GET[struct{}, message]("/missing")
	for _, status := range []int{404, 422} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			m := defgotest.NewMockTransport(defgotest.JSONResponse(status, message{Name: "problem"}))
			_, err := op.Do(t.Context(), m.NewClient(), struct{}{})
			httpErr, ok := errors.AsType[*defgo.HTTPError](err)
			if !ok || httpErr.StatusCode != status {
				t.Fatalf("status error = %v", err)
			}
			var problem message
			if err := httpErr.DecodeJSON(&problem); err != nil || problem.Name != "problem" {
				t.Fatalf("DecodeJSON = %+v, %v", problem, err)
			}
		})
	}
}

func TestRetrySequence(t *testing.T) {
	m := defgotest.NewMockTransport(defgotest.Sequence(
		defgotest.JSONResponse(503, message{Name: "busy"}, defgotest.WithHeader("X-Step", "1")),
		defgotest.JSONResponse(429, message{Name: "slow down"}, defgotest.WithHeader("Retry-After", "0"), defgotest.WithHeader("X-Step", "2")),
		defgotest.JSONResponse(200, message{Name: "done"}),
	))
	var retries []defgo.RetryContext
	c := m.NewClient(
		defgo.WithRetry(defgo.RetryOptions{
			MaxRetries: 2, BaseDelay: time.Nanosecond, MaxDelay: time.Nanosecond, Jitter: -1,
			ShouldRetry: func(rc defgo.RetryContext) (bool, error) {
				retries = append(retries, rc)
				return rc.Retryable, nil
			},
		}),
		defgo.WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
			return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				req2 := req.Clone(req.Context())
				if info, ok := defgo.CallInfoFromContext(req.Context()); ok {
					req2.Header.Set("X-Attempt", strconv.Itoa(info.Attempt))
				}
				return next.RoundTrip(req2)
			})
		}),
	)
	op := defgo.GET[struct{}, message]("/retry")
	out, err := op.Do(t.Context(), c, struct{}{})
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

func TestResponseBuildersReplayAndSnapshot(t *testing.T) {
	data := []byte("binary\x00")
	bytesResponse := defgotest.BytesResponse(201, "application/octet-stream", data, nil, defgotest.WithHeader("X-Test", "yes"), defgotest.WithHeader("X-Multi", "one"))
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
				if got := readBody(t, resp.Body); got != tc.body {
					t.Fatalf("body = %q, want %q", got, tc.body)
				}
				resp.Header.Set("Content-Type", "mutated")
				_ = resp.Body.Close()
				previous = resp
			}
		})
	}
	boom := errors.New("transport failure")
	for range 2 {
		resp, err := defgotest.ErrorResponse(boom).RoundTrip(request(t, strings.NewReader("request")))
		if resp != nil || !errors.Is(err, boom) {
			t.Fatalf("ErrorResponse = %v, %v", resp, err)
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
	fixture := defgotest.SSEResponse(frames...)
	frames[0].Comments[0] = "mutated"
	frames[0].Data = "mutated"
	for range 2 {
		resp := roundTrip(t, fixture)
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" || resp.Header.Get("Cache-Control") != "no-cache" || resp.ContentLength != -1 {
			t.Fatalf("SSE headers = %+v", resp)
		}
		var b bytes.Buffer
		buf := make([]byte, 4096)
		for _, wantChunk := range want {
			n, err := resp.Body.Read(buf)
			if err != nil || string(buf[:n]) != wantChunk {
				t.Fatalf("chunk = %q, %v; want %q", buf[:n], err, wantChunk)
			}
			b.Write(buf[:n])
		}
		if n, err := resp.Body.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("EOF read = %d, %v", n, err)
		}
		resp.Header.Set("Cache-Control", "mutated")
	}
	resp := roundTrip(t, defgotest.SSEResponse())
	if n, err := resp.Body.Read(make([]byte, 16)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("empty SSE = %d, %v", n, err)
	}
}

func TestSequenceAndMockTransportConcurrency(t *testing.T) {
	handlers := []http.RoundTripper{defgotest.TextResponse(200, "one"), defgotest.TextResponse(201, "two")}
	seq := defgotest.Sequence(handlers...)
	handlers[0] = defgotest.TextResponse(500, "mutated")
	for _, want := range []string{"one", "two"} {
		if got := readBody(t, roundTrip(t, seq).Body); got != want {
			t.Fatalf("sequence body = %q, want %q", got, want)
		}
	}
	for _, rt := range []http.RoundTripper{seq, defgotest.Sequence(), defgotest.Sequence(nil)} {
		resp, err := rt.RoundTrip(request(t, strings.NewReader("request")))
		if resp != nil || err == nil || !strings.Contains(err.Error(), "sequence") {
			t.Fatalf("sequence failure = %v, %v", resp, err)
		}
	}

	const workers = 32
	concHandlers := make([]http.RoundTripper, workers)
	var hits [workers]atomic.Int32
	shared := defgotest.JSONResponse(200, message{Name: "ok"}, defgotest.WithHeader("X-Shared", "original"))
	for i := range workers {
		concHandlers[i] = defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			hits[i].Add(1)
			resp, err := shared.RoundTrip(req)
			resp.Header.Set("X-Sequence", strconv.Itoa(i))
			return resp, err
		})
	}
	m := defgotest.NewMockTransport(defgotest.Sequence(concHandlers...))
	c := m.NewClient()
	type concIn struct {
		Name string `json:"name"`
		H    string `header:"X-Caller"`
	}
	op := defgo.POST[concIn, message]("/concurrent")
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			var meta defgo.ResponseMeta
			out, err := op.Do(t.Context(), c, concIn{Name: strconv.Itoa(i), H: strconv.Itoa(i)}, defgo.WithResponseMeta(&meta))
			if err != nil || out.Name != "ok" || meta.Headers.Get("X-Shared") != "original" {
				t.Errorf("concurrent request %d = %+v, %v, %v", i, out, err, meta.Headers)
			}
			m.Count()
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
		var got message
		err := snapshot.DecodeJSON(&got)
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
	m.Reset()
	if m.Count() != 0 || len(m.Requests()) != 0 {
		t.Fatal("Reset did not empty MockTransport")
	}
	if _, ok := m.Last(); ok {
		t.Fatal("empty MockTransport returned Last")
	}
	nilM := defgotest.NewMockTransport(nil)
	if resp := roundTrip(t, nilM); resp.StatusCode != 404 || nilM.Count() != 1 {
		t.Fatal("nil handler did not return 404")
	}
	var urlReq = &http.Request{Method: http.MethodGet, Header: make(http.Header)}
	_, _ = nilM.RoundTrip(urlReq)
	if last, ok := nilM.Last(); !ok || last.URL != nil {
		t.Fatalf("nil URL request = %+v", last)
	}
	_ = url.Values{}
}
