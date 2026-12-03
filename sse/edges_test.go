package sse_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/sse"
)

func TestDefaultEventError(t *testing.T) {
	cause := errors.New("unknown event payload")
	var invalid []sse.InvalidEvent
	events := mux().OnDefault(func(sse.RawEvent) (string, error) { return "", cause })
	c := client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("event: unknown\ndata: bad\n\ndata: ok\n\n")), nil
	})
	stream, err := sse.GET[struct{}, string]("/", sse.WithMeta(map[string]any{"name": "fallback"}), sse.WithEvents(events)).
		Open(t.Context(), c, struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { invalid = append(invalid, e) }))
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, stream); len(got) != 1 || got[0] != "ok" {
		t.Fatal(got)
	}
	if len(invalid) != 1 || invalid[0].Reason != "decode-failed" || invalid[0].Event != "unknown" || invalid[0].Data != "bad" || !errors.Is(invalid[0].Cause, cause) {
		t.Fatal(invalid)
	}
}

func TestDescriptorsAndInputErrors(t *testing.T) {
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic for non-struct input")
			}
		}()
		_ = sse.GET[int, string]("/events", sse.WithEvents(mux()))
	}()
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if _, err := sse.New[struct {
			Body string `body:"raw"`
		}, string](method, "/events", sse.WithEvents(mux())); err == nil || !strings.Contains(err.Error(), "cannot have a body") {
			t.Fatalf("%s expected body rejection error, got %v", method, err)
		}
	}

	type ignoredIn struct {
		Unused int `defgo:"-"`
	}
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", nil), nil })
	var firstOp *sse.EventStreamOp[ignoredIn, string]
	for _, opItem := range []*sse.EventStreamOp[ignoredIn, string]{
		sse.GET[ignoredIn, string]("/events", sse.WithEvents(mux()), sse.WithMeta(map[string]any{"name": "events", "owner": "test"})),
		sse.Define[ignoredIn, string](http.MethodPost, "/events", sse.WithEvents(mux()), sse.WithMeta(map[string]any{"name": "events", "owner": "test"})),
	} {
		if firstOp == nil {
			firstOp = opItem
		}
		if opItem.Path() != "/events" || opItem.Meta()["name"] != "events" || opItem.Meta()["owner"] != "test" {
			t.Fatal("descriptors")
		}
		opItem.Meta()["owner"] = "changed"
		if opItem.Meta()["owner"] != "test" {
			t.Fatal("metadata aliased")
		}
		stream, err := opItem.Open(t.Context(), c, ignoredIn{Unused: 1})
		if err != nil {
			t.Fatal(err)
		}
		if got := collect(t, stream); len(got) != 0 {
			t.Fatal(got)
		}
	}

	cErr := client(func(*http.Request) (*http.Response, error) {
		return response(409, "application/json", body(`{"message":"conflict"}`)), nil
	})
	_, err := firstOp.Open(t.Context(), cErr, ignoredIn{})
	httpErr, ok := errors.AsType[*defgo.HTTPError](err)
	if !ok || httpErr.StatusCode != 409 {
		t.Fatalf("expected 409 HTTPError, got %v", err)
	}
	var decoded apiError
	if err := httpErr.DecodeJSON(&decoded); err != nil || decoded.Message != "conflict" {
		t.Fatalf("DecodeJSON = %+v, %v", decoded, err)
	}
}

func TestMiddlewareContextAndErrors(t *testing.T) {
	for _, mode := range []string{"canceled context", "short-circuit", "plain error", "nil response"} {
		t.Run(mode, func(t *testing.T) {
			b := body("data: ok\n\n")
			calls := 0
			cause := errors.New("middleware error")
			c := client(func(*http.Request) (*http.Response, error) {
				calls++
				return response(200, "text/event-stream", b), nil
			}, defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
				return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
					switch mode {
					case "canceled context":
						child, cancel := context.WithCancel(req.Context())
						cancel()
						return next.RoundTrip(req.Clone(child))
					case "short-circuit":
						return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: body("data: mocked\n\n")}, nil
					case "plain error":
						return nil, cause
					default:
						return nil, nil
					}
				})
			}))
			stream, err := op().Open(t.Context(), c, struct{}{})
			if mode == "short-circuit" {
				if err != nil || calls != 0 {
					t.Fatal(err, calls)
				}
				if got := collect(t, stream); len(got) != 1 || got[0] != "mocked" {
					t.Fatal(got)
				}
				return
			}
			if err == nil || stream != nil {
				t.Fatal(err, stream)
			}
			if mode == "canceled context" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if mode == "plain error" && !errors.Is(err, cause) {
				t.Fatal(err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if stream, err := op().Open(ctx, &defgo.Client{}, struct{}{}); !errors.Is(err, context.Canceled) || stream != nil {
		t.Fatal(stream, err)
	}
}

func TestTransportFailures(t *testing.T) {
	for _, mode := range []string{"response and error", "timeout", "nil response"} {
		t.Run(mode, func(t *testing.T) {
			b := body("discard")
			c := client(func(*http.Request) (*http.Response, error) {
				switch mode {
				case "response and error":
					return response(503, "text/plain", b), errors.New("transport failed")
				case "timeout":
					return nil, &timeoutError{}
				default:
					return nil, nil
				}
			})
			_, err := op().Open(t.Context(), c, struct{}{})
			if err == nil {
				t.Fatal("expected error")
			}
			if mode == "response and error" && b.closed.Load() != 1 {
				t.Fatal(b.closed.Load())
			}
		})
	}
}

type timeoutError struct{}

func (*timeoutError) Error() string   { return "timeout" }
func (*timeoutError) Timeout() bool   { return true }
func (*timeoutError) Temporary() bool { return true }

func TestCanceledBeforeStreamInstall(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := body("")
	var done int
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil }, defgo.WithBalancer(balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
		return balancer.PickResult{Endpoint: info.Members[0].URL, End: func(balancer.DoneInfo) { cancel() }, Done: func(info balancer.DoneInfo) {
			done++
			if info.Code != balancer.PickFaultOK {
				t.Error(info)
			}
		}}, nil
	})))
	stream, err := op().Open(ctx, c, struct{}{})
	if !errors.Is(err, context.Canceled) || stream != nil || b.closed.Load() != 1 || done != 1 {
		t.Fatal(err, stream, b.closed.Load(), done)
	}
}

func TestClosedStreamEvents(t *testing.T) {
	b := body("data: unused\n\n")
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	stream, err := op().Open(t.Context(), c, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, err := range stream.Events() {
		count++
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	if count != 1 || b.closed.Load() != 1 || b.read.Load() != 0 {
		t.Fatal(count, b.closed.Load(), b.read.Load())
	}
}

func TestPointerInputAndBodyValidation(t *testing.T) {
	c := client(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid input reached transport")
		return nil, nil
	})
	operation := sse.POST[*payload, string]("/", sse.WithEvents(mux()))
	_, err := operation.Open(t.Context(), c, &payload{Text: "invalid"})
	if err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatal(err)
	}
	type bodyIn struct {
		Body *payload `body:"json"`
	}
	bodyOp := sse.POST[bodyIn, string]("/", sse.WithEvents(mux()))
	_, err = bodyOp.Open(t.Context(), c, bodyIn{Body: &payload{Text: "invalid"}})
	if err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatal(err)
	}
}

func TestErrorBodyNoProgressAndTruncated(t *testing.T) {
	b := &trackedBody{reader: noProgressReader{}}
	c := client(func(*http.Request) (*http.Response, error) { return response(400, "application/json", b), nil })
	if _, err := op().Open(t.Context(), c, struct{}{}); !errors.Is(err, io.ErrNoProgress) || b.closed.Load() != 1 {
		t.Fatal(err, b.closed.Load())
	}

	truncResp := response(400, "application/json", body("short"))
	truncResp.ContentLength = 20
	cTrunc := client(func(*http.Request) (*http.Response, error) { return truncResp, nil })
	if _, err := op().Open(t.Context(), cTrunc, struct{}{}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected ErrUnexpectedEOF, got %v", err)
	}

	readErr := errors.New("boom read")
	cErr := client(func(*http.Request) (*http.Response, error) {
		return response(400, "application/json", &trackedBody{reader: errReader{err: readErr}}), nil
	})
	if _, err := op().Open(t.Context(), cErr, struct{}{}); !errors.Is(err, readErr) {
		t.Fatalf("expected readErr, got %v", err)
	}
}

type noProgressReader struct{}

func (noProgressReader) Read([]byte) (int, error) { return 0, nil }

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

type seekerBody struct {
	*bytes.Reader
	failNextSeek bool
	failErr      error
	closed       int
}

func (s *seekerBody) Seek(offset int64, whence int) (int64, error) {
	if s.failNextSeek {
		return 0, s.failErr
	}
	return s.Reader.Seek(offset, whence)
}

func (s *seekerBody) Close() error {
	s.closed++
	return nil
}

func runRetryBodyTest[In any](t *testing.T, name string, in In, retryOpt sse.OpenOption) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		attempt := 0
		var seen []string
		c := client(func(r *http.Request) (*http.Response, error) {
			attempt++
			raw, _ := io.ReadAll(r.Body)
			seen = append(seen, string(raw))
			if attempt == 1 {
				return response(503, "text/plain", body("retry")), nil
			}
			return response(200, "text/event-stream", body("data: ok\n\n")), nil
		})
		s, err := sse.POST[In, string]("/events", sse.WithEvents(mux())).Open(t.Context(), c, in, retryOpt)
		if err != nil {
			t.Fatalf("%s failed: %v", name, err)
		}
		if got := collect(t, s); len(got) != 1 || got[0] != "ok" || len(seen) != 2 || seen[0] == "" || seen[1] == "" {
			t.Fatalf("%s got=%v seen=%v", name, got, seen)
		}
	})
}

func TestStreamAndTypedBodyRetries(t *testing.T) {
	retryOpt := sse.WithRetry(defgo.RetryOptions{
		MaxRetries: 1,
		BaseDelay:  time.Millisecond,
		Jitter:     -1,
		Methods:    []string{http.MethodPost},
		Budget:     &defgo.RetryBudgetOptions{MinRetriesPerSecond: 10},
	})

	type rawTextIn struct {
		Body string `body:"raw"`
	}
	type rawBytesIn struct {
		Body []byte `body:"raw"`
	}
	type formIn struct {
		Body url.Values `body:"form"`
	}
	type jsonIn struct {
		Body map[string]string `body:"json"`
	}
	type multipartIn struct {
		Body defgo.MultipartBody `body:"multipart"`
	}
	type multipartMapIn struct {
		Body map[string]string `body:"multipart"`
	}
	runRetryBodyTest(t, "raw-string", rawTextIn{Body: "text payload"}, retryOpt)
	runRetryBodyTest(t, "raw-bytes", rawBytesIn{Body: []byte("byte payload")}, retryOpt)
	runRetryBodyTest(t, "form", formIn{Body: url.Values{"k": {"v"}}}, retryOpt)
	runRetryBodyTest(t, "json", jsonIn{Body: map[string]string{"a": "b"}}, retryOpt)
	runRetryBodyTest(t, "multipart", multipartIn{Body: defgo.MultipartBody{Build: func(w *multipart.Writer) error { return w.WriteField("k", "v") }}}, retryOpt)
	runRetryBodyTest(t, "multipart-map", multipartMapIn{Body: map[string]string{"k": "v"}}, retryOpt)

	// MultipartBody failing on second Build during retry.
	mpCalls := 0
	mpFailOp := sse.POST[multipartIn, string]("/events", sse.WithEvents(mux()))
	cMP := client(func(*http.Request) (*http.Response, error) {
		return response(503, "text/plain", body("retry")), nil
	})
	if _, err := mpFailOp.Open(t.Context(), cMP, multipartIn{Body: defgo.MultipartBody{Build: func(w *multipart.Writer) error {
		mpCalls++
		if mpCalls == 2 {
			return errors.New("retry build fail")
		}
		return w.WriteField("k", "v")
	}}}, retryOpt); err == nil {
		t.Fatal("expected multipart retry build error")
	}

	// StreamBody with Reader + Rewind.
	type streamIn struct {
		Body defgo.StreamBody `body:"stream"`
	}
	r1 := body("hello")
	r2 := body("hello")
	calls := 0
	sbRewindOp := sse.POST[streamIn, string]("/events", sse.WithEvents(mux()))
	cSB := client(func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return response(503, "text/plain", body("retry")), nil
		}
		return response(200, "text/event-stream", body("data: rewound\n\n")), nil
	})
	s, err := sbRewindOp.Open(t.Context(), cSB, streamIn{Body: defgo.StreamBody{
		Reader: r1,
		Rewind: func() (io.ReadCloser, error) { return r2, nil },
	}}, retryOpt)
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, s); len(got) != 1 || got[0] != "rewound" || r1.closed.Load() != 1 || r2.closed.Load() != 1 {
		t.Fatalf("got=%v closes=%d/%d", got, r1.closed.Load(), r2.closed.Load())
	}

	// StreamBody Rewind edge cases (nil initial Reader, errors, nil returned reader).
	for _, mode := range []string{"ok", "init err", "init nil", "retry err", "retry nil"} {
		t.Run("rewind_"+mode, func(t *testing.T) {
			n := 0
			rewindOp := sse.POST[streamIn, string]("/events", sse.WithEvents(mux()))
			a := 0
			c := client(func(*http.Request) (*http.Response, error) {
				a++
				if a == 1 {
					return response(503, "text/plain", body("retry")), nil
				}
				return response(200, "text/event-stream", body("data: ok\n\n")), nil
			})
			s, err := rewindOp.Open(t.Context(), c, streamIn{Body: defgo.StreamBody{Rewind: func() (io.ReadCloser, error) {
				n++
				switch mode {
				case "init err":
					return body("unused"), errors.New("init rewind err")
				case "init nil":
					return nil, nil
				case "retry err":
					if n == 2 {
						return body("unused"), errors.New("retry rewind err")
					}
				case "retry nil":
					if n == 2 {
						return nil, nil
					}
				}
				return body("ok"), nil
			}}}, retryOpt)
			if mode == "ok" {
				if err != nil || len(collect(t, s)) != 1 {
					t.Fatal(err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected error for mode", mode)
			}
		})
	}

	// StreamBody io.ReadSeeker variants: retry seek ok, retry seek fails, initial seek fails.
	sbOk := &seekerBody{Reader: bytes.NewReader([]byte("seekable"))}
	sCalls := 0
	sSeekOp := sse.POST[streamIn, string]("/events", sse.WithEvents(mux()))
	sStream, err := sSeekOp.Open(t.Context(), client(func(r *http.Request) (*http.Response, error) {
		sCalls++
		_, _ = io.ReadAll(r.Body)
		if sCalls == 1 {
			return response(503, "text/plain", body("retry")), nil
		}
		return response(200, "text/event-stream", body("data: seeked\n\n")), nil
	}), streamIn{Body: defgo.StreamBody{Reader: sbOk}}, retryOpt)
	if err != nil || len(collect(t, sStream)) != 1 || sbOk.closed != 1 {
		t.Fatal(err, sbOk.closed)
	}

	sbFailRetry := &seekerBody{Reader: bytes.NewReader([]byte("x")), failErr: errors.New("seek fail")}
	if _, err := sse.POST[streamIn, string]("/events", sse.WithEvents(mux())).
		Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
			sbFailRetry.failNextSeek = true
			return response(503, "text/plain", body("retry")), nil
		}), streamIn{Body: defgo.StreamBody{Reader: sbFailRetry}}, retryOpt); !errors.Is(err, defgo.ErrStreamNotSeekable) {
		t.Fatalf("expected ErrStreamNotSeekable, got %v", err)
	}

	sbInitFail := &seekerBody{Reader: bytes.NewReader([]byte("x")), failNextSeek: true, failErr: errors.New("no seek")}
	if _, err := sse.POST[streamIn, string]("/events", sse.WithEvents(mux())).
		Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
			return response(200, "text/event-stream", body("data: nonseek\n\n")), nil
		}), streamIn{Body: defgo.StreamBody{Reader: sbInitFail}}); err != nil {
		t.Fatal(err)
	}

	// Non-prepared StreamBody Reader gets closed if template.Expand fails.
	type pathStreamIn struct {
		ID   string           `path:"id"`
		Body defgo.StreamBody `body:"stream"`
	}
	unprepared := body("unused")
	if _, err := sse.POST[pathStreamIn, string]("/{id}", sse.WithEvents(mux())).
		Open(t.Context(), client(nil), pathStreamIn{ID: "..", Body: defgo.StreamBody{Reader: unprepared}}); err == nil || unprepared.closed.Load() != 1 {
		t.Fatalf("err=%v closed=%d", err, unprepared.closed.Load())
	}
}

type requiredPathIn struct {
	ID *string `path:"id"`
}

func TestOpenEdgeBranches(t *testing.T) {
	// OnJSON with pointer Payload exercising value-level validator branch, plus WithMeta(nil).
	ptrMux := sse.NewEventMux[string]().OnJSON("v", func(v *payload) string { return v.Text })
	var invalidPtr []sse.InvalidEvent
	ptrOp := sse.GET[struct{}, string]("/", sse.WithMeta(nil), sse.WithBufferSize(4096), sse.WithEvents(ptrMux))
	ptrStream, err := ptrOp.Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("event: v\ndata: {\"text\":\"invalid\"}\n\n")), nil
	}), struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { invalidPtr = append(invalidPtr, e) }))
	if err != nil || len(collect(t, ptrStream)) != 0 || len(invalidPtr) != 1 || invalidPtr[0].Reason != "validation-failed" {
		t.Fatalf("err=%v invalid=%+v", err, invalidPtr)
	}

	// Binding fails on a nil required path parameter.
	if _, err := sse.GET[requiredPathIn, string]("/{id}", sse.WithEvents(mux())).Open(t.Context(), client(nil), requiredPathIn{}); err == nil {
		t.Fatal("expected Build error")
	}

	// Bad builder or nil Transport? Uninitialized client has no endpoints configured.
	if _, err := op().Open(t.Context(), &defgo.Client{}, struct{}{}); err == nil {
		t.Fatal("expected uninitialized client error")
	}

	// ResolveEndpointURL error in dialOnce via ws:// endpoint on HTTP SSE call.
	cWS := defgo.NewClient(defgo.WithEndpoints("wss://example.com"))
	if _, err := op().Open(t.Context(), cWS, struct{}{}); err == nil {
		t.Fatal("expected ResolveEndpointURL error")
	}

	// AttemptTimeout + balancer End called on handshake timeout.
	endCalls := 0
	cTimeout := client(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, context.Cause(r.Context())
	}, defgo.WithBalancer(balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
		return balancer.PickResult{Endpoint: info.Members[0].URL, End: func(balancer.DoneInfo) { endCalls++ }}, nil
	})))
	if _, err := op().Open(t.Context(), cTimeout, struct{}{}, sse.WithRetry(defgo.RetryOptions{NoRetries: true, AttemptTimeout: 5 * time.Millisecond})); !errors.Is(err, context.DeadlineExceeded) || endCalls != 1 {
		t.Fatalf("err=%v endCalls=%d", err, endCalls)
	}

	// ShouldRetry returning an error when conn != nil aborts cleanly and closes conn.
	bRetry := body("wait")
	shouldErr := errors.New("should-retry error")
	cShould := client(func(*http.Request) (*http.Response, error) { return response(503, "text/plain", bRetry), nil })
	if _, err := op().Open(t.Context(), cShould, struct{}{}, sse.WithRetry(defgo.RetryOptions{
		MaxRetries: 1,
		ShouldRetry: func(defgo.RetryContext) (bool, error) {
			return false, shouldErr
		},
	})); !errors.Is(err, shouldErr) || bRetry.closed.Load() != 1 {
		t.Fatalf("err=%v closed=%d", err, bRetry.closed.Load())
	}

	// Response with Header == nil in dialOnce and reconnect failing with 400 + truncated/error body.
	calls := 0
	var meta defgo.ResponseMeta
	cNilHdr := client(func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return &http.Response{StatusCode: 200}, nil // nil Header + nil Body
		}
		return nil, nil
	})
	_, _ = op().Open(t.Context(), cNilHdr, struct{}{}, sse.WithResponseMeta(&meta))

	// Reconnect returning 400 with read error (truncated) and 400 with valid JSON body.
	for _, trunc := range []bool{true, false} {
		step := 0
		s, err := op().Open(t.Context(), client(func(*http.Request) (*http.Response, error) {
			step++
			if step == 1 {
				return response(200, "text/event-stream", &trackedBody{reader: io.MultiReader(strings.NewReader("data: a\n\n"), errReader{err: errors.New("drop")})}), nil
			}
			r := response(400, "application/json", body(`{"message":"recon"}`))
			if trunc {
				r.ContentLength = 100
			}
			return r, nil
		}, defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1})), struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		got := collectErrs(t, s)
		if len(got) == 0 {
			t.Fatal("expected error from reconnect")
		}
	}

	// Outer middleware calling next twice (closes prevConn), returning (resp, err), (nil, nil), and short-circuiting with nil header/body & Request URL.
	bFirst, bSecond := body("data: first\n\n"), body("data: second\n\n")
	inner := 0
	cDup := client(func(*http.Request) (*http.Response, error) {
		inner++
		if inner == 1 {
			return response(200, "text/event-stream", bFirst), nil
		}
		return response(200, "text/event-stream", bSecond), nil
	}, defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			resp1, err1 := next.RoundTrip(r)
			if err1 != nil {
				return resp1, err1
			}
			return next.RoundTrip(r)
		})
	}))
	sDup, err := op().Open(t.Context(), cDup, struct{}{})
	if err != nil || len(collect(t, sDup)) != 1 || bFirst.closed.Load() != 1 || bSecond.closed.Load() != 1 {
		t.Fatalf("err=%v closes=%d/%d", err, bFirst.closed.Load(), bSecond.closed.Load())
	}

	mwErrResp := body("mw err body")
	innerResp := body("unused inner")
	var errMeta defgo.ResponseMeta
	cMWErr := client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", innerResp), nil
	}, defgo.WithMiddleware(func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			_, _ = next.RoundTrip(r)
			return &http.Response{StatusCode: 500, Body: mwErrResp}, errors.New("mw fail")
		})
	}))
	if _, err := op().Open(t.Context(), cMWErr, struct{}{}, sse.WithResponseMeta(&errMeta)); err == nil || mwErrResp.closed.Load() != 1 || innerResp.closed.Load() != 1 || errMeta.CorrelationID == "" {
		t.Fatalf("err=%v closes=%d/%d meta=%+v", err, mwErrResp.closed.Load(), innerResp.closed.Load(), errMeta)
	}

	var nilMeta defgo.ResponseMeta
	cNilMW := client(nil, defgo.WithMiddleware(func(http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	}))
	if _, err := op().Open(t.Context(), cNilMW, struct{}{}, sse.WithResponseMeta(&nilMeta)); err == nil || nilMeta.CorrelationID == "" {
		t.Fatalf("err=%v meta=%+v", err, nilMeta)
	}

	var scMeta defgo.ResponseMeta
	scURL, _ := url.Parse("https://override.test/stream")
	cShortNil := client(nil, defgo.WithMiddleware(func(http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 204, Request: &http.Request{URL: scURL}}, nil
		})
	}))
	if _, err := op().Open(t.Context(), cShortNil, struct{}{}, sse.WithResponseMeta(&scMeta)); !errors.Is(err, defgo.ErrInvalidMediaType) || scMeta.URL != scURL.String() {
		t.Fatalf("err=%v meta=%+v", err, scMeta)
	}
}

func collectErrs(t *testing.T, s *sse.Stream[string]) []error {
	t.Helper()
	var errs []error
	for _, err := range s.Events() {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}
