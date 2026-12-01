package defgo

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/defjs/defgo/balancer"
)

type edgeBody struct {
	io.Reader
	closed bool
}

func (b *edgeBody) Close() error { b.closed = true; return nil }

type edgeReader func([]byte) (int, error)

func (r edgeReader) Read(p []byte) (int, error) { return r(p) }

type edgeTimeout struct{}

func (edgeTimeout) Error() string   { return "timeout" }
func (edgeTimeout) Timeout() bool   { return true }
func (edgeTimeout) Temporary() bool { return true }

func TestClientOptionEdges(t *testing.T) {
	c := NewClient(WithTransportFunc(nil), WithJSONOptions(jsonv2.RejectUnknownMembers(true)))
	if c.HTTPTransport() != http.DefaultTransport {
		t.Fatal("nil transport replaced default")
	}
	var dst struct{}
	if err := jsonv2.Unmarshal([]byte(`{"unknown":true}`), &dst, c.JSONOptions()); err == nil {
		t.Fatal("JSONOptions lost strictness")
	}
	if u, err := c.ResolveEndpointURL("ftp://invalid", "/", nil, false); u != nil || CodeOf(err) != FaultReqBuildFailed {
		t.Fatal(u, err)
	}
}

func TestInvalidPickedEndpointReleasesCallbacks(t *testing.T) {
	for _, callbacks := range []bool{false, true} {
		var events []string
		var reports []balancer.DoneInfo
		c := NewClient(WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
			p := balancer.PickResult{Endpoint: "ftp://invalid"}
			if callbacks {
				p.Start = func() { events = append(events, "start") }
				p.End = func(d balancer.DoneInfo) { events = append(events, "end"); reports = append(reports, d) }
				p.Done = func(d balancer.DoneInfo) { events = append(events, "done"); reports = append(reports, d) }
			}
			return p, nil
		})))
		p, u, err := c.PickEndpoint(nil, "GET", "/", 1)
		if p.Endpoint != "" || u != nil || CodeOf(err) != FaultReqBuildFailed {
			t.Fatal(p, u, err)
		}
		if callbacks {
			if !slices.Equal(events, []string{"start", "end", "done"}) || len(reports) != 2 {
				t.Fatal(events, reports)
			}
			for _, report := range reports {
				if report.Attempted || report.Err != err {
					t.Fatal(report)
				}
			}
		}
	}
}

func TestDecodeByteSliceAndBufferedStream(t *testing.T) {
	c := NewClient()
	var data []byte
	body := &edgeBody{Reader: strings.NewReader("bytes")}
	if err := c.decode(body, 5, "application/octet-stream", nil, &data); err != nil || string(data) != "bytes" || !body.closed {
		t.Fatal(data, err, body.closed)
	}
	var stream StreamBody
	body = &edgeBody{Reader: strings.NewReader("stream")}
	if err := c.decode(body, 6, "text/custom", nil, &stream); err != nil || !body.closed || stream.ContentLength != 6 || stream.ContentType != "text/custom" {
		t.Fatal(stream, err, body.closed)
	}
	defer stream.Reader.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(stream.Reader); err != nil || buf.String() != "stream" {
		t.Fatal(buf.String(), err)
	}
	boom := errors.New("broken body")
	body = &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, boom })}
	if err := c.decode(body, 1, "text/plain", nil, &data); CodeOf(err) != FaultNetBodyIncomplete || !errors.Is(err, boom) || !body.closed {
		t.Fatal(err, body.closed)
	}
	var no NoBody
	body = &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, boom })}
	if err := c.decode(body, 1, "", nil, &no); CodeOf(err) != FaultNetBodyIncomplete || !errors.Is(err, boom) || !body.closed {
		t.Fatal(err, body.closed)
	}
}

func TestDecodeReaderEdges(t *testing.T) {
	c := NewClient()
	body := &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, nil })}
	if _, err := c.readBytes(body, 0, nil); CodeOf(err) != FaultNetBodyIncomplete || !errors.Is(err, io.ErrNoProgress) || !body.closed {
		t.Fatal(err, body.closed)
	}
	boom := errors.New("unclassified decode error")
	if err := decodeReadFault(boom, &errTrackingReader{}, 0); CodeOf(err) != FaultResDecodeFailed || !errors.Is(err, boom) {
		t.Fatal(err)
	}
	var dst struct {
		Value string `json:"value"`
	}
	body = &edgeBody{Reader: strings.NewReader(`{"value":"ok"}`)}
	if err := c.decode(body, 100, "application/json", nil, &dst); CodeOf(err) != FaultNetBodyIncomplete || !body.closed {
		t.Fatal(err, body.closed)
	}
}

func TestRoundTripBuildFailures(t *testing.T) {
	c := NewClient(WithTransportFunc(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected transport"); return nil, nil }))
	for _, tc := range []struct {
		name string
		ctx  context.Context
		req  *HTTPRequest
	}{
		{"nil context", nil, &HTTPRequest{}}, {"nil request", t.Context(), nil},
		{"bad endpoint", t.Context(), &HTTPRequest{BaseEndpoint: "ftp://bad"}},
		{"JSON encoding", t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "POST", Body: make(chan int)}},
		{"bad method", t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "bad method"}},
		{"GET body", t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "get", Body: "forbidden"}},
		{"HEAD raw body", t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "head", RawBody: []byte("forbidden")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if resp, err := c.roundTrip(tc.ctx, tc.req, callOptions{}); resp != nil || CodeOf(err) != FaultReqBuildFailed {
				t.Fatal(resp, err)
			}
		})
	}
	body := &edgeBody{Reader: strings.NewReader("body")}
	var streams []*streamBody
	_, err := c.roundTrip(t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "bad method", Body: StreamBody{Reader: body}}, callOptions{streams: &streams})
	if CodeOf(err) != FaultReqBuildFailed || !body.closed {
		t.Fatal(err, body.closed)
	}
}

func TestRoundTripFallbacks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer server.Close()
	defer http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	c := new(Client)
	resp, err := c.roundTrip(t.Context(), &HTTPRequest{BaseEndpoint: server.URL, Method: "GET"}, callOptions{})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 204 || resp.Request == nil || resp.Request.Header == nil {
		t.Fatal(resp)
	}
	c = NewClient(WithTransportFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 204}, nil }))
	resp, err = c.roundTrip(t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "GET"}, callOptions{})
	if err != nil || resp.Body != http.NoBody || resp.Header == nil || resp.Request == nil || resp.Request.Header == nil {
		t.Fatal(resp, err)
	}
}

func TestRoundTripTransportFailures(t *testing.T) {
	boom := errors.New("transport")
	for _, tc := range []struct {
		name  string
		cause error
		want  FaultCode
	}{
		{"network", boom, FaultNetUnreachable}, {"timeout", edgeTimeout{}, FaultNetTimeout},
		{"coded", NewFault(FaultEnvUnsupported, "unsupported", boom), FaultEnvUnsupported},
		{"nil response", nil, FaultNetUnreachable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &edgeBody{Reader: strings.NewReader("discard")}
			c := NewClient(WithTransportFunc(func(*http.Request) (*http.Response, error) {
				if tc.cause == nil {
					return nil, nil
				}
				return &http.Response{Body: body}, tc.cause
			}))
			resp, err := c.roundTrip(t.Context(), &HTTPRequest{BaseEndpoint: "http://test", Method: "GET"}, callOptions{})
			if resp != nil || CodeOf(err) != tc.want || (tc.cause != nil && (!errors.Is(err, tc.cause) || !body.closed)) {
				t.Fatal(resp, err, body.closed)
			}
		})
	}
}

func TestPrepareBodyErrors(t *testing.T) {
	boom := errors.New("multipart builder")
	for _, tc := range []struct {
		body  any
		cause error
	}{
		{MultipartBody{}, nil},
		{MultipartBody{Build: func(*multipart.Writer) error { return boom }}, boom},
		{make(chan int), nil},
	} {
		_, err := NewClient().prepareBody(tc.body, nil)
		if CodeOf(err) != FaultReqBuildFailed || (tc.cause != nil && !errors.Is(err, tc.cause)) {
			t.Fatal(err)
		}
	}
	body := &edgeBody{Reader: strings.NewReader("discard")}
	s := &streamBody{body: StreamBody{GetBody: func() (io.ReadCloser, error) { return body, boom }}}
	if r, err := s.open(); r != nil || !errors.Is(err, boom) || !body.closed {
		t.Fatal(r, err, body.closed)
	}
}

func TestCallRetryCustomBudget(t *testing.T) {
	calls := 0
	c := NewClient(WithEndpoint("http://test"), WithTransportFunc(func(*http.Request) (*http.Response, error) { calls++; return &http.Response{StatusCode: 503}, nil }))
	budget := &balancer.RetryBudgetConfig{PercentCanRetry: -1, MinRetriesPerSecond: 1, TTL: time.Second, Now: func() time.Duration { return 0 }}
	option := WithCallRetry(RetryOptions{MaxRetries: 5, BaseDelay: time.Nanosecond, Jitter: -1, Budget: budget})
	budget.Disabled = true
	op := GET0[NoBody, NoBody]("budget", QuerySpec0[NoBody, NoBody]{Path: "/"})
	for _, want := range []int{2, 3} {
		_, err := op.Do(t.Context(), c, option)
		if CodeOf(err) != FaultHTTPStatus || calls != want {
			t.Fatal(err, calls, want)
		}
	}
	if !c.RetryBudget().AllowRetry() {
		t.Fatal("call budget consumed client budget")
	}
}

func TestZeroInputBuilders(t *testing.T) {
	c := NewClient(WithEndpoint("http://test"), WithTransportFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 204}, nil }))
	for _, method := range []string{"GET", "HEAD", "PATCH", "DELETE"} {
		for _, mode := range []string{"nil", "success", "error"} {
			t.Run(method+"/"+mode, func(t *testing.T) {
				boom := errors.New("builder")
				calls := 0
				q := QuerySpec0[NoBody, NoBody]{Path: "/"}
				b := BodySpec0[NoBody, NoBody]{Path: "/"}
				if mode != "nil" {
					q.Builder = func() (QueryPlacement, error) {
						calls++
						if mode == "error" {
							return QueryPlacement{}, boom
						}
						return QueryPlacement{}, nil
					}
					b.Builder = func() (BodyPlacement, error) {
						calls++
						if mode == "error" {
							return BodyPlacement{}, boom
						}
						return BodyPlacement{}, nil
					}
				}
				ops := map[string]*Request0[NoBody, NoBody]{"GET": GET0("get", q), "HEAD": HEAD0("head", q), "PATCH": PATCH0("patch", b), "DELETE": DELETE0("delete", b)}
				_, err := ops[method].Do(t.Context(), c)
				if mode == "error" {
					if CodeOf(err) != FaultReqBuildFailed || !errors.Is(err, boom) {
						t.Fatal(err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				want := 1
				if mode == "nil" {
					want = 0
				}
				if calls != want {
					t.Fatal(calls, want)
				}
			})
		}
	}
}

type edgeWriter func([]byte) (int, error)

func (w edgeWriter) Write(p []byte) (int, error) { return w(p) }

func TestMultipartBuilderReplacesWriter(t *testing.T) {
	boom := errors.New("replacement writer failed")
	_, err := NewClient().prepareBody(MultipartBody{Build: func(w *multipart.Writer) error {
		*w = *multipart.NewWriter(edgeWriter(func([]byte) (int, error) { return 0, boom }))
		return nil
	}}, nil)
	if CodeOf(err) != FaultReqBuildFailed || !errors.Is(err, boom) || !strings.Contains(err.Error(), "multipart close failed") {
		t.Fatal(err)
	}
}

func TestCancellationBeforeAttempt(t *testing.T) {
	for _, where := range []string{"operation", "builder", "start", "panic start"} {
		t.Run(where, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := NewClient(WithTransportFunc(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected transport"); return nil, nil }),
				WithBalancer(balancer.BalancerFunc(func(balancer.PickInfo) (balancer.PickResult, error) {
					return balancer.PickResult{Endpoint: "http://test", Start: func() {
						if where == "start" {
							cancel()
						}
						if where == "panic start" {
							panic("start")
						}
					}}, nil
				})))
			if where == "operation" {
				c = c.With(WithInterceptors(OperationInterceptor(func(_ context.Context, _ OperationInfo, next func(context.Context) error) error { return next(nil) })))
			}
			op := GET0[NoBody, NoBody]("cancel", QuerySpec0[NoBody, NoBody]{Path: "/", Builder: func() (QueryPlacement, error) {
				if where == "builder" {
					cancel()
				}
				return QueryPlacement{}, nil
			}})
			_, err := op.Do(ctx, c)
			want := FaultNetAborted
			if where == "operation" {
				want = FaultReqBuildFailed
			}
			if where == "panic start" {
				want = FaultExtInterceptorFailed
			}
			if CodeOf(err) != want {
				t.Fatal(err, want)
			}
		})
	}
}

func TestCancellationDuringRetryDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clockCalls, attempts := 0, 0
	c := NewClient(WithEndpoint("http://test"), WithTransportFunc(func(*http.Request) (*http.Response, error) {
		attempts++
		return &http.Response{StatusCode: 503}, nil
	}), WithRetry(RetryOptions{BaseDelay: time.Hour, MaxDelay: time.Hour, Jitter: -1, Budget: &balancer.RetryBudgetConfig{Now: func() time.Duration {
		clockCalls++
		if clockCalls == 2 {
			cancel()
		}
		return 0
	}}}))
	_, err := GET0[NoBody, NoBody]("cancel delay", QuerySpec0[NoBody, NoBody]{Path: "/"}).Do(ctx, c)
	if CodeOf(err) != FaultNetAborted || attempts != 1 || clockCalls != 2 {
		t.Fatal(err, attempts, clockCalls)
	}
}

func TestHTTPInterceptorFailures(t *testing.T) {
	boom := errors.New("interceptor")
	for _, mode := range []string{"error", "nil", "body read", "fault meta", "GET body"} {
		t.Run(mode, func(t *testing.T) {
			body := &edgeBody{Reader: edgeReader(func([]byte) (int, error) { return 0, boom })}
			c := NewClient(WithEndpoint("http://test"), WithTransportFunc(func(*http.Request) (*http.Response, error) {
				if mode != "body read" {
					t.Fatal("unexpected transport")
				}
				return &http.Response{StatusCode: 200, Body: body}, nil
			}), WithInterceptors(HTTPInterceptor(func(ctx context.Context, req *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
				switch mode {
				case "error":
					return nil, boom
				case "nil":
					return nil, nil
				case "fault meta":
					return nil, NewFault(FaultNetUnreachable, "upstream", boom).WithMeta(ResponseMeta{Status: 502, URL: "http://test/upstream", Attempt: 1})
				case "GET body":
					req.Body = "forbidden"
				}
				return next(ctx, req)
			})))
			_, meta, err := GET0[NoBody, NoBody]("hook", QuerySpec0[NoBody, NoBody]{Path: "/"}).DoMeta(t.Context(), c)
			want := FaultExtInterceptorFailed
			if mode == "body read" {
				want = FaultNetBodyIncomplete
			}
			if mode == "fault meta" {
				want = FaultNetUnreachable
			}
			if mode == "GET body" {
				want = FaultReqBuildFailed
			}
			if CodeOf(err) != want {
				t.Fatal(err, want)
			}
			if mode == "body read" && (!body.closed || meta.Status != 200 || !errors.Is(err, boom)) {
				t.Fatal(meta, err, body.closed)
			}
			if mode == "fault meta" && (meta.Status != 502 || meta.URL != "http://test/upstream") {
				t.Fatal(meta)
			}
			if mode == "error" && !errors.Is(err, boom) {
				t.Fatal(err)
			}
		})
	}
}

func TestStreamThroughHTTPInterceptor(t *testing.T) {
	for _, hooked := range []bool{false, true} {
		body := &edgeBody{Reader: strings.NewReader("stream")}
		c := NewClient(WithEndpoint("http://test"), WithTransportFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: body, ContentLength: 6, Header: http.Header{"Content-Type": {"text/plain"}}}, nil
		}))
		if hooked {
			c = c.With(WithInterceptors(HTTPInterceptor(func(ctx context.Context, req *HTTPRequest, next HTTPNext) (*HTTPResponse, error) {
				return next(ctx, req)
			})))
		}
		var loaded int64
		out, err := GET0[StreamBody, NoBody]("stream", QuerySpec0[StreamBody, NoBody]{Path: "/"}).Do(t.Context(), c, WithDownloadProgress(func(n, total int64) {
			loaded = n
			if total != 6 {
				t.Errorf("total = %d", total)
			}
		}))
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		_, err = buf.ReadFrom(out.Reader)
		closeErr := out.Reader.Close()
		if err != nil || closeErr != nil || buf.String() != "stream" || loaded != 6 || !body.closed || out.ContentLength != 6 || out.ContentType != "text/plain" {
			t.Fatal(err, closeErr, buf.String(), loaded, body.closed, out)
		}
	}
}
