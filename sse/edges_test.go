package sse_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/sse"
)

func TestDefaultEventError(t *testing.T) {
	cause := errors.New("unknown event payload")
	var invalid []sse.InvalidEvent
	events := mux().OnDefault(func(sse.RawEvent) (string, error) { return "", cause })
	c := client(func(*http.Request) (*http.Response, error) {
		return response(200, "text/event-stream", body("event: unknown\ndata: bad\n\ndata: ok\n\n")), nil
	})
	stream, err := sse.GET0("fallback", sse.QuerySpec0[string, apiError]{Events: events}).Open(t.Context(), c, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { invalid = append(invalid, e) }))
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

func TestNilBuildersAndDescriptors(t *testing.T) {
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", nil), nil })
	operation := sse.GET("input", sse.QuerySpec[int, string, apiError]{Path: "/events", Events: mux()})
	stream, err := operation.Open(t.Context(), c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, stream); len(got) != 0 {
		t.Fatal(got)
	}
	for _, operation := range []*sse.EventStreamOp0[string, apiError]{
		sse.GET0("events", sse.QuerySpec0[string, apiError]{Path: "/events", Events: mux(), Meta: map[string]any{"owner": "test"}, Builder: func() (defgo.QueryPlacement, error) { return defgo.QueryPlacement{}, nil }}),
		sse.DefineEventStream0("events", sse.Spec0[string, apiError]{Method: "POST", Path: "/events", Events: mux(), Meta: map[string]any{"owner": "test"}}),
	} {
		if operation.Name() != "events" || operation.Path() != "/events" || operation.Meta()["owner"] != "test" {
			t.Fatal("descriptors")
		}
		operation.Meta()["owner"] = "changed"
		if operation.Meta()["owner"] != "test" {
			t.Fatal("metadata aliased")
		}
		stream, err := operation.Open(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		if got := collect(t, stream); len(got) != 0 {
			t.Fatal(got)
		}
	}
	c = client(func(*http.Request) (*http.Response, error) {
		return response(409, "application/json", body(`{"message":"conflict"}`)), nil
	})
	_, err = operation.Open(t.Context(), c, 1)
	fault, ok := operation.AsStatusError(err)
	if !ok || fault.Data.Message != "conflict" || fault.Status != 409 {
		t.Fatal(err)
	}
	if _, ok := operation.AsStatusError(errors.New("other")); ok {
		t.Fatal("non-status accepted")
	}
}

func TestOperationContinuationEdges(t *testing.T) {
	for _, mode := range []string{"nil context", "canceled context", "twice"} {
		t.Run(mode, func(t *testing.T) {
			b := body("")
			calls := 0
			c := client(func(*http.Request) (*http.Response, error) {
				calls++
				return response(200, "text/event-stream", b), nil
			}, defgo.WithInterceptors(defgo.OperationInterceptor(func(ctx context.Context, _ defgo.OperationInfo, next func(context.Context) error) error {
				switch mode {
				case "nil context":
					return next(nil)
				case "canceled context":
					child, cancel := context.WithCancel(ctx)
					cancel()
					return next(child)
				default:
					if err := next(ctx); err != nil {
						return err
					}
					return next(ctx)
				}
			})))
			stream, err := op().Open(t.Context(), c)
			want := defgo.FaultReqBuildFailed
			if mode == "canceled context" {
				want = defgo.FaultNetAborted
			}
			requireCode(t, err, want)
			if stream != nil {
				t.Fatal("stream on failure")
			}
			if mode == "twice" {
				if calls != 1 || b.closed.Load() != 1 {
					t.Fatal(calls, b.closed.Load())
				}
			} else if calls != 0 {
				t.Fatal(calls)
			}
		})
	}
	// A zero client uses the transport fallback but must still honor cancellation.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stream, err := op().Open(ctx, &defgo.Client{})
	requireCode(t, err, defgo.FaultNetAborted)
	if stream != nil {
		t.Fatal("stream on cancellation")
	}
}

func TestSSEInterceptorRequestEdges(t *testing.T) {
	for _, mode := range []string{"nil context", "nil request", "twice", "GET body", "invalid endpoint", "invalid body", "invalid method", "invalid stream method", "stream", "nil headers", "plain error", "nil info body"} {
		t.Run(mode, func(t *testing.T) {
			responseBody, requestBody := body(""), body("upload")
			calls := 0
			cause := errors.New("interceptor error")
			c := client(func(req *http.Request) (*http.Response, error) {
				calls++
				if mode == "nil headers" && req.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
					t.Fatal(req.Header)
				}
				if mode == "stream" {
					var data bytes.Buffer
					_, err := data.ReadFrom(req.Body)
					if err != nil || data.String() != "upload" || req.ContentLength != 6 || req.Header.Get("Content-Type") != "custom/type" {
						t.Fatal(data.String(), err, req.Header)
					}
					req.Body.Close()
				}
				return response(200, "text/event-stream", responseBody), nil
			}, defgo.WithInterceptors(defgo.SSEInterceptor(func(ctx context.Context, req *defgo.SSERequest, next defgo.SSENext) (*defgo.SSEOpenInfo, error) {
				switch mode {
				case "nil context":
					return next(nil, req)
				case "nil request":
					return next(ctx, nil)
				case "twice":
					info, err := next(ctx, req)
					if err != nil {
						return info, err
					}
					_, err = next(ctx, req)
					return info, err
				case "GET body":
					req.Body = "forbidden"
				case "invalid endpoint":
					req.BaseEndpoint = "://invalid"
				case "invalid body":
					req.Method = "POST"
					req.Body = defgo.StreamBody{}
				case "invalid method":
					req.Method = "bad method"
				case "invalid stream method":
					req.Method = "bad method"
					req.Body = defgo.StreamBody{Reader: requestBody}
				case "stream":
					req.Method = "POST"
					req.Body = defgo.StreamBody{Reader: requestBody, ContentType: "custom/type", ContentLength: 6}
				case "nil headers":
					req.Method = "POST"
					req.Headers = nil
					req.Body = defgo.Text("text")
				case "plain error":
					return nil, cause
				case "nil info body":
					return &defgo.SSEOpenInfo{Status: 200, Headers: http.Header{"Content-Type": {"text/event-stream"}}}, nil
				}
				return next(ctx, req)
			})))
			stream, err := op().Open(t.Context(), c)
			success := mode == "stream" || mode == "nil headers" || mode == "nil info body"
			if success {
				if err != nil {
					t.Fatal(err)
				}
				collect(t, stream)
			} else {
				want := defgo.FaultReqBuildFailed
				if mode == "plain error" {
					want = defgo.FaultExtInterceptorFailed
					if !errors.Is(err, cause) {
						t.Fatal(err)
					}
				}
				requireCode(t, err, want)
				if stream != nil {
					t.Fatal("stream on failure")
				}
			}
			wantCalls := 0
			if mode == "twice" || mode == "stream" || mode == "nil headers" {
				wantCalls = 1
			}
			if calls != wantCalls {
				t.Fatalf("transport calls = %d", calls)
			}
			if calls > 0 && responseBody.closed.Load() != 1 {
				t.Fatalf("response closes = %d", responseBody.closed.Load())
			}
			if (mode == "invalid stream method" || mode == "stream") && requestBody.closed.Load() != 1 {
				t.Fatalf("request closes = %d", requestBody.closed.Load())
			}
		})
	}
}

func TestTransportFailures(t *testing.T) {
	for _, mode := range []string{"response and error", "typed fault", "timeout", "nil response"} {
		t.Run(mode, func(t *testing.T) {
			b := body("discard")
			cause := defgo.NewFault(defgo.FaultNetUnreachable, "transport", nil)
			c := client(func(*http.Request) (*http.Response, error) {
				switch mode {
				case "response and error":
					return response(503, "text/plain", b), errors.New("transport failed")
				case "typed fault":
					return nil, cause
				case "timeout":
					return nil, &timeoutError{}
				default:
					return nil, nil
				}
			})
			_, err := op().Open(t.Context(), c)
			want := defgo.FaultNetUnreachable
			if mode == "timeout" {
				want = defgo.FaultNetTimeout
			}
			requireCode(t, err, want)
			if mode == "typed fault" && !errors.Is(err, cause) {
				t.Fatal(err)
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
	stream, err := op().Open(ctx, c)
	requireCode(t, err, defgo.FaultNetAborted)
	if stream != nil || b.closed.Load() != 1 || done != 1 {
		t.Fatal(stream, b.closed.Load(), done)
	}
}

func TestClosedStreamEvents(t *testing.T) {
	b := body("data: unused\n\n")
	c := client(func(*http.Request) (*http.Response, error) { return response(200, "text/event-stream", b), nil })
	stream, err := op().Open(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, err := range stream.Events() {
		count++
		requireCode(t, err, defgo.FaultNetAborted)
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
	operation := sse.POST("pointer", sse.BodySpec[*payload, string, apiError]{Events: mux()})
	_, err := operation.Open(t.Context(), c, &payload{Text: "invalid"})
	requireCode(t, err, defgo.FaultReqInputInvalid)
	bodyOp := sse.POST0("body", sse.BodySpec0[string, apiError]{Events: mux(), Builder: func() (defgo.BodyPlacement, error) { return defgo.BodyPlacement{Body: &payload{Text: "invalid"}}, nil }})
	_, err = bodyOp.Open(t.Context(), c)
	requireCode(t, err, defgo.FaultReqInputInvalid)
}

func TestErrorTextAndBytes(t *testing.T) {
	c := client(func(*http.Request) (*http.Response, error) { return response(400, "text/plain", body("denied")), nil })
	textOp := sse.GET0("text", sse.QuerySpec0[string, defgo.Text]{Events: mux()})
	_, err := textOp.Open(t.Context(), c)
	textFault, ok := textOp.AsStatusError(err)
	if !ok || textFault.Data != "denied" {
		t.Fatal(err)
	}
	bytesOp := sse.GET0("bytes", sse.QuerySpec0[string, []byte]{Events: mux()})
	_, err = bytesOp.Open(t.Context(), c)
	bytesFault, ok := bytesOp.AsStatusError(err)
	if !ok || string(bytesFault.Data) != "denied" {
		t.Fatal(err)
	}
}

func TestErrorBodyNoProgress(t *testing.T) {
	b := &trackedBody{reader: noProgressReader{}}
	c := client(func(*http.Request) (*http.Response, error) { return response(400, "application/json", b), nil })
	_, err := op().Open(t.Context(), c)
	requireCode(t, err, defgo.FaultNetBodyIncomplete)
	if !errors.Is(err, io.ErrNoProgress) || b.closed.Load() != 1 {
		t.Fatal(err, b.closed.Load())
	}
}

type noProgressReader struct{}

func (noProgressReader) Read([]byte) (int, error) { return 0, nil }

// A custom decoder can return an I/O error from an ancillary JSON source.
func TestCustomErrorDecoderIOFailure(t *testing.T) {
	cause := errors.New("ancillary JSON unavailable")
	c := client(func(*http.Request) (*http.Response, error) {
		return response(400, "application/json", body(`{"message":"denied"}`)), nil
	}, defgo.WithJSONOptions(jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, dst *apiError) error {
		if _, err := dec.ReadValue(); err != nil {
			return err
		}
		_, err := jsontext.NewDecoder(failingJSONReader{cause}).ReadValue()
		return err
	}))))
	_, err := op().Open(t.Context(), c)
	requireCode(t, err, defgo.FaultResDecodeFailed)
	if !errors.Is(err, cause) {
		t.Fatal(err)
	}
}

type failingJSONReader struct{ err error }

func (r failingJSONReader) Read([]byte) (int, error) { return 0, r.err }
