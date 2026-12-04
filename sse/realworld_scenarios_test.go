package sse_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
	"github.com/ecospec/defgo/sse"
)

func http1Transport(t *testing.T) *http.Transport {
	t.Helper()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	return tr
}

func hijackWriteSSE(t *testing.T, w http.ResponseWriter, statusLine, headers string, writeFn func(net.Conn)) {
	t.Helper()
	conn, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(rw, statusLine+headers+"\r\n"); err != nil {
		return
	}
	if err := rw.Flush(); err != nil {
		return
	}
	writeFn(conn)
}

type chunkedWireReader struct {
	chunks [][]byte
	tail   error
}

func (r *chunkedWireReader) Read(p []byte) (int, error) {
	for len(r.chunks) > 0 && len(r.chunks[0]) == 0 {
		r.chunks = r.chunks[1:]
	}
	if len(r.chunks) == 0 {
		if r.tail != nil {
			return 0, r.tail
		}
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	return n, nil
}

// TestS36_StreamS27_LineEndingNormalization covers S36 (stream S27).
// References:
//   - https://github.com/tmaxmax/go-sse (WHATWG HTML §9.2.6 line-ending state machine)
//   - https://github.com/r3labs/sse/issues/158 (double-newline delimiter across chunks)
//   - https://github.com/openai/openai-go/issues/556 (stray \r corrupting JSON decode)
func TestS36_StreamS27_LineEndingNormalization(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	var handlers sync.WaitGroup
	t.Cleanup(handlers.Wait)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		hijackWriteSSE(t, w,
			"HTTP/1.1 200 OK\r\n",
			"Content-Type: text/event-stream\r\nConnection: close\r\n",
			func(conn net.Conn) {
				// Split \r\n, standalone \r, and \r\n\r\n across individual TCP writes.
				parts := []string{
					"data: {\"a\":\r",
					"\ndata: 1}\r",
					"\r",
					"data: {\"a\":2}\r",
					"\n\r",
					"\n",
					"event: ping\rdata: {\"a\":3}\n\n",
				}
				for _, part := range parts {
					if _, err := io.WriteString(conn, part); err != nil {
						return
					}
					time.Sleep(time.Millisecond)
				}
			},
		)
	}))
	t.Cleanup(srv.Close)

	type item struct {
		A int `json:"a"`
	}
	var invalid []sse.InvalidEvent
	evMux := sse.NewEventMux[item]().
		OnJSON("", func(v item) item { return v }).
		OnJSON("ping", func(v item) item { return v })
	op := sse.GET[struct{}, item]("/", sse.WithEvents(evMux))
	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))

	stream, err := op.Open(t.Context(), c, struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) {
		invalid = append(invalid, e)
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	var got []int
	for ev, err := range stream.Events() {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ev.A)
	}
	if !reflect.DeepEqual(got, []int{1, 2, 3}) || len(invalid) != 0 {
		t.Fatalf("got=%v invalid=%+v", got, invalid)
	}
}

// TestS37_StreamS28_BOMAndSplitUTF8 covers S37 (stream S28).
// References:
//   - https://github.com/openai/openai-go/issues/1056 (leading UTF-8 BOM drops first SSE event)
//   - https://github.com/tmaxmax/go-sse (leading-only BOM stripping & split multi-byte UTF-8)
func TestS37_StreamS28_BOMAndSplitUTF8(t *testing.T) {
	t.Run("S37_StreamS28_SplitBOMStrippedOnce", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			hijackWriteSSE(t, w,
				"HTTP/1.1 200 OK\r\n",
				"Content-Type: text/event-stream\r\nConnection: close\r\n",
				func(conn net.Conn) {
					// Split BOM byte-by-byte, then emit a second BOM which must NOT be stripped.
					for _, seg := range [][]byte{
						{0xef},
						{0xbb},
						[]byte("\xbfdata: {\"text\":\"first\"}\n\n"),
						[]byte("\xef\xbb\xbfdata: {\"text\":\"bad\"}\n\n"),
						[]byte("data: {\"text\":\"last\"}\n\n"),
					} {
						if _, err := conn.Write(seg); err != nil {
							return
						}
						time.Sleep(time.Millisecond)
					}
				},
			)
		}))
		t.Cleanup(srv.Close)

		evMux := sse.NewEventMux[string]().OnJSON("", func(p payload) string { return p.Text })
		op := sse.GET[struct{}, string]("/", sse.WithEvents(evMux))
		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		stream, err := op.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		if got := collect(t, stream); !reflect.DeepEqual(got, []string{"first", "last"}) {
			t.Fatalf("got=%v, want [first last]", got)
		}
	})

	t.Run("S37_StreamS28_4KBBoundarySplitUTF8", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		// Place 4-byte emoji 🚀 (F0 9F 9A 80) straddling the 4096-byte internal parser buffer.
		pad := strings.Repeat("a", 4082)
		line1 := "data: {\"text\":\"" + pad + "🚀界\"}\n\n"
		line2 := "data: bad-\xff-utf8\n\n"
		c := client(func(*http.Request) (*http.Response, error) {
			r := &chunkedWireReader{chunks: [][]byte{[]byte(line1[:4096]), []byte(line1[4096:]), []byte(line2)}}
			return response(200, "text/event-stream", io.NopCloser(r)), nil
		})
		evMux := sse.NewEventMux[string]().OnText("", func(s string) string { return s })
		stream, err := sse.GET[struct{}, string]("/", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		got := collect(t, stream)
		want1 := "{\"text\":\"" + pad + "🚀界\"}"
		if len(got) != 2 || got[0] != want1 || got[1] != "bad-\ufffd-utf8" {
			t.Fatalf("got=%q", got)
		}
	})
}

// TestS38_StreamS29_MultiLineDataEmptyDispatchAndComments covers S38 (stream S29).
// References:
//   - https://github.com/openai/openai-go/issues/556
//   - https://github.com/openai/openai-go/issues/618
//   - https://github.com/r3labs/sse/issues/101 (keep-alive ping comments)
func TestS38_StreamS29_MultiLineDataEmptyDispatchAndComments(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		for range 50 {
			_, _ = io.WriteString(w, ": keep-alive\n\n")
		}
		flusher.Flush()
		_, _ = io.WriteString(w, "event: custom\n\n")
		_, _ = io.WriteString(w, "data:\n\n")
		_, _ = io.WriteString(w, "data: {\ndata:  \"k\": \"v\"}\n\n")
		flusher.Flush()
	}))
	t.Cleanup(srv.Close)

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))

	t.Run("S38_StreamS29_OnText", func(t *testing.T) {
		var invalid []sse.InvalidEvent
		opText := sse.GET[struct{}, string]("/", sse.WithEvents(mux()))
		stream, err := opText.Open(t.Context(), c, struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) {
			invalid = append(invalid, e)
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		got := collect(t, stream)
		if !reflect.DeepEqual(got, []string{"", "{\n \"k\": \"v\"}"}) || len(invalid) != 0 {
			t.Fatalf("got=%q invalid=%+v", got, invalid)
		}
	})

	t.Run("S38_StreamS29_OnJSON", func(t *testing.T) {
		type kv struct {
			K string `json:"k"`
		}
		var invalid []sse.InvalidEvent
		evMux := sse.NewEventMux[string]().OnJSON("", func(v kv) string { return v.K })
		opJSON := sse.GET[struct{}, string]("/", sse.WithEvents(evMux))
		stream, err := opJSON.Open(t.Context(), c, struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) {
			invalid = append(invalid, e)
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		got := collect(t, stream)
		if !reflect.DeepEqual(got, []string{"v"}) {
			t.Fatalf("got=%q", got)
		}
		if len(invalid) != 1 || invalid[0].Reason != "decode-failed" || invalid[0].Data != "" {
			t.Fatalf("invalid=%+v", invalid)
		}
	})
}

// TestS39_StreamS30_LastEventIDLifecycleAndInjectionGuard covers S39 (stream S30).
// References:
//   - https://github.com/r3labs/sse/issues/147 (Last-Event-ID reconnect header)
//   - https://github.com/tmaxmax/go-sse (WHATWG §9.2.6 id: NUL ignore & empty reset)
func TestS39_StreamS30_LastEventIDLifecycleAndInjectionGuard(t *testing.T) {
	t.Run("S39_StreamS30_ReconnectLifecycle", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		var reqNum atomic.Int32
		var headerPresence [3]bool
		var headerVals [3]string

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			idx := int(reqNum.Add(1)) - 1
			if idx < 3 {
				vals := r.Header.Values("Last-Event-ID")
				headerPresence[idx] = len(vals) > 0
				headerVals[idx] = r.Header.Get("Last-Event-ID")
			}
			hijackWriteSSE(t, w,
				"HTTP/1.1 200 OK\r\n",
				"Content-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n",
				func(conn net.Conn) {
					writeChunk := func(s string) {
						_, _ = fmt.Fprintf(conn, "%x\r\n%s\r\n", len(s), s)
					}
					switch idx {
					case 0:
						writeChunk("id: evt-1\ndata: one\n\n")
						writeChunk("id: bad\x00id\ndata: two\n\n")
						writeChunk("id:\ndata: three\n\n")
						// Uncommitted id before abrupt truncated chunked EOF.
						writeChunk("id: uncommitted\ndata: partial")
					case 1:
						writeChunk("id: evt-4\n\n")
					default:
						writeChunk("data: final\n\n")
						_, _ = io.WriteString(conn, "0\r\n\r\n")
					}
				},
			)
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		stream, err := op().Open(
			t.Context(), c, struct{}{},
			sse.WithLastEventID("seed"),
			sse.WithRetry(defgo.RetryOptions{MaxRetries: 3, BaseDelay: time.Millisecond, Jitter: -1}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		got := collect(t, stream)
		if !reflect.DeepEqual(got, []string{"one", "two", "three", "final"}) {
			t.Fatalf("got=%v", got)
		}
		if !headerPresence[0] || headerVals[0] != "seed" {
			t.Fatalf("req1 Last-Event-ID present=%v val=%q", headerPresence[0], headerVals[0])
		}
		if headerPresence[1] || headerVals[1] != "" {
			t.Fatalf("req2 leaked Last-Event-ID after empty id: reset: present=%v val=%q", headerPresence[1], headerVals[1])
		}
		if !headerPresence[2] || headerVals[2] != "evt-4" {
			t.Fatalf("req3 Last-Event-ID present=%v val=%q", headerPresence[2], headerVals[2])
		}
	})

	t.Run("S39_StreamS30_HeaderInjectionGuard", func(t *testing.T) {
		called := false
		c := client(func(*http.Request) (*http.Response, error) {
			called = true
			return nil, nil
		})
		for _, badID := range []string{"bad\r\nid", "bad\nid", "bad\x00id"} {
			if _, err := op().Open(t.Context(), c, struct{}{}, sse.WithLastEventID(badID)); err == nil || called {
				t.Fatalf("expected upfront validation error for %q, got err=%v called=%v", badID, err, called)
			}
		}
	})
}

// TestS40_StreamS31_RetryFieldValidationAndOverflowCap covers S40 (stream S31).
// References:
//   - https://github.com/tmaxmax/go-sse (server retry: interval validation)
//   - https://github.com/r3labs/sse/issues/174 (reconnect backoff behavior)
func TestS40_StreamS31_RetryFieldValidationAndOverflowCap(t *testing.T) {
	t.Run("S40_StreamS31_ValidationAndPersistence", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var times []time.Time
			var calls atomic.Int32
			c := client(func(*http.Request) (*http.Response, error) {
				times = append(times, time.Now())
				switch calls.Add(1) {
				case 1:
					return response(200, "text/event-stream", io.NopCloser(&chunks{
						parts: []string{"retry: 25\ndata: ok\n\nretry: abc\nretry: +5\nretry:\n"},
						tail:  io.ErrUnexpectedEOF,
					})), nil
				case 2:
					return response(200, "text/event-stream", io.NopCloser(&chunks{
						parts: []string{"data: ok2\n\n"},
						tail:  io.ErrUnexpectedEOF,
					})), nil
				default:
					return response(200, "text/event-stream", body("data: ok3\n\n")), nil
				}
			})
			stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{
				MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1,
			}))
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()

			if got := collect(t, stream); !reflect.DeepEqual(got, []string{"ok", "ok2", "ok3"}) {
				t.Fatalf("got=%v", got)
			}
			if len(times) != 3 {
				t.Fatalf("calls=%d", len(times))
			}
			if d1 := times[1].Sub(times[0]); d1 != 25*time.Millisecond {
				t.Fatalf("reconnect 1 delay=%v, want 25ms", d1)
			}
			if d2 := times[2].Sub(times[1]); d2 != 25*time.Millisecond {
				t.Fatalf("reconnect 2 delay=%v, want persisted 25ms", d2)
			}
		})
	})

	t.Run("S40_StreamS31_OverflowCapStopsPromptly", func(t *testing.T) {
		for _, giant := range []string{"999999999999999999999999", "9999999999999999999", "9223372036854"} {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				c := client(func(*http.Request) (*http.Response, error) {
					calls.Add(1)
					return response(200, "text/event-stream", io.NopCloser(&chunks{
						parts: []string{"retry: " + giant + "\ndata: boom\n\n"},
						tail:  io.ErrUnexpectedEOF,
					})), nil
				})
				stream, err := op().Open(t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{
					MaxRetries:    1,
					BaseDelay:     10 * time.Millisecond,
					MaxDelay:      time.Second,
					MaxRetryAfter: 5 * time.Second,
					Jitter:        -1,
				}))
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Close()

				start := time.Now()
				var got []string
				var streamErr error
				for ev, err := range stream.Events() {
					if err != nil {
						streamErr = err
						break
					}
					got = append(got, ev)
				}
				elapsed := time.Since(start)
				if !errors.Is(streamErr, io.ErrUnexpectedEOF) || elapsed > 5*time.Second || calls.Load() != 1 || !reflect.DeepEqual(got, []string{"boom"}) {
					t.Fatalf("giant=%s: elapsed=%v calls=%d got=%v err=%v", giant, elapsed, calls.Load(), got, streamErr)
				}
			})
		}
	})
}

// TestS41_StreamS32_LargeEventsAndClientMaxResponseBytes covers S41 (stream S32).
// References:
//   - https://github.com/r3labs/sse/issues/97 (configurable buffer size)
//   - https://github.com/r3labs/sse/issues/158 (64KB drop handling)
//   - https://github.com/openai/openai-go/issues/368 (Responses API token > 64KB)
func TestS41_StreamS32_LargeEventsAndClientMaxResponseBytes(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	largeText := strings.Repeat("z", 256<<10)
	largePayload := fmt.Sprintf("data: {\"text\":%q}\n\n", largeText)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.URL.Path {
		case "/256k":
			_, _ = io.WriteString(w, largePayload)
		case "/200k":
			_, _ = io.WriteString(w, fmt.Sprintf("data: {\"text\":%q}\n\n", strings.Repeat("y", 200<<10)))
		case "/exact64k-payload":
			_, _ = io.WriteString(w, "data: "+strings.Repeat("x", 65536)+"\n\n")
		case "/exact64k-line":
			_, _ = io.WriteString(w, "data: "+strings.Repeat("x", 65536-6)+"\n\n")
		}
	}))
	t.Cleanup(srv.Close)

	t.Run("S41_StreamS32_Default64KRejectionVsWithBufferSize", func(t *testing.T) {
		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		evMux := sse.NewEventMux[string]().OnJSON("", func(p payload) string { return p.Text })
		defOp := sse.GET[struct{}, string]("/256k", sse.WithEvents(evMux))
		s1, err := defOp.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer s1.Close()
		var gotErr error
		for _, err := range s1.Events() {
			if err != nil {
				gotErr = err
			}
		}
		if !errors.Is(gotErr, defgo.ErrBodyTooLarge) {
			t.Fatalf("expected ErrBodyTooLarge at default 64KiB, got %v", gotErr)
		}

		bigOp := sse.GET[struct{}, string]("/256k", sse.WithBufferSize(1<<20), sse.WithEvents(evMux))
		s2, err := bigOp.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		if got := collect(t, s2); !reflect.DeepEqual(got, []string{largeText}) {
			t.Fatalf("len(got)=%d", len(got))
		}
	})

	t.Run("S41_StreamS32_Exact64KLineBoundary", func(t *testing.T) {
		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		// readLine bounds raw wire line (including 6-byte "data: " prefix) to maxBufferSize.
		opLine := sse.GET[struct{}, string]("/exact64k-line", sse.WithBufferSize(65536), sse.WithEvents(mux()))
		sLine, err := opLine.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sLine.Close()
		if got := collect(t, sLine); len(got) != 1 || len(got[0]) != 65536-6 {
			t.Fatalf("got=%d", len(got))
		}

		opOver := sse.GET[struct{}, string]("/exact64k-payload", sse.WithBufferSize(65536), sse.WithEvents(mux()))
		sOver, err := opOver.Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sOver.Close()
		var overErr error
		for _, err := range sOver.Events() {
			if err != nil {
				overErr = err
			}
		}
		if !errors.Is(overErr, defgo.ErrBodyTooLarge) {
			t.Fatalf("expected ErrBodyTooLarge for 65536+6 line, got %v", overErr)
		}
	})

	t.Run("S41_StreamS32_ClientMaxResponseBytesInherited", func(t *testing.T) {
		evMux := sse.NewEventMux[string]().OnJSON("", func(p payload) string { return p.Text })
		cAllow := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)), defgo.WithMaxResponseBytes(256<<10))
		sAllow, err := sse.GET[struct{}, string]("/200k", sse.WithEvents(evMux)).Open(t.Context(), cAllow, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sAllow.Close()
		if got := collect(t, sAllow); len(got) != 1 || len(got[0]) != 200<<10 {
			t.Fatalf("expected 200KiB event via WithMaxResponseBytes, got %d", len(got))
		}

		cCap := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)), defgo.WithMaxResponseBytes(512))
		sCap, err := sse.GET[struct{}, string]("/exact64k-line", sse.WithEvents(mux())).Open(t.Context(), cCap, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sCap.Close()
		var capErr error
		for _, err := range sCap.Events() {
			if err != nil {
				capErr = err
			}
		}
		if !errors.Is(capErr, defgo.ErrBodyTooLarge) {
			t.Fatalf("expected ErrBodyTooLarge under WithMaxResponseBytes(512), got %v", capErr)
		}
	})
}

// TestS42_StreamS33_AbruptEOFAndInfiniteReconnectPrevention covers S42 (stream S33).
// References:
//   - https://github.com/r3labs/sse/issues/147 (EOF reconnect)
//   - https://github.com/r3labs/sse/issues/64 (forcibly closed socket backoff)
//   - https://github.com/tmaxmax/go-sse (clean EOF vs abrupt mid-event drop)
//   - https://github.com/anthropics/anthropic-sdk-go/issues/255 (truncated stream chunk on drop)
func TestS42_StreamS33_AbruptEOFAndInfiniteReconnectPrevention(t *testing.T) {
	t.Run("S42_StreamS33_Immediate200ResetHonorsMaxRetries", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		var conns atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conns.Add(1)
			hijackWriteSSE(t, w,
				"HTTP/1.1 200 OK\r\n",
				"Content-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n",
				func(conn net.Conn) {
					// Truncated chunked stream with 0 events triggers io.ErrUnexpectedEOF.
				},
			)
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		stream, err := op().Open(ctx, c, struct{}{}, sse.WithRetry(defgo.RetryOptions{
			MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1,
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		var finalErr error
		for _, err := range stream.Events() {
			if err != nil {
				finalErr = err
			}
		}
		if finalErr == nil || errors.Is(finalErr, context.DeadlineExceeded) || conns.Load() != 3 {
			t.Fatalf("conns=%d err=%v (expected 3 attempts and non-timeout error)", conns.Load(), finalErr)
		}
	})

	t.Run("S42_StreamS33_CleanFINMidEventDetectedAsUnexpectedEOF", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			hijackWriteSSE(t, w,
				"HTTP/1.1 200 OK\r\n",
				"Content-Type: text/event-stream\r\nConnection: close\r\n",
				func(conn net.Conn) {
					_, _ = io.WriteString(conn, "data: {\"text\":\"ok\"}\n\nid: 99\ndata: {\"text\":\"truncated\"\n")
				},
			)
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		evMux := sse.NewEventMux[string]().OnJSON("", func(p payload) string { return p.Text })
		stream, err := sse.GET[struct{}, string]("/", sse.WithEvents(evMux)).Open(
			t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{NoRetries: true}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		var got []string
		var gotErr error
		for ev, err := range stream.Events() {
			if err != nil {
				gotErr = err
			} else {
				got = append(got, ev)
			}
		}
		if !reflect.DeepEqual(got, []string{"ok"}) || !errors.Is(gotErr, io.ErrUnexpectedEOF) || stream.LastEventID() != "" {
			t.Fatalf("got=%v err=%v lastID=%q", got, gotErr, stream.LastEventID())
		}
	})
}

// TestS43_StreamS34_NonSSEResponsesAndJSONErrors covers S43 (stream S34).
// References:
//   - https://github.com/openai/openai-go/issues/1258 (429 Retry-After vs AttemptTimeout)
//   - https://github.com/sashabaranov/go-openai (200 non-SSE gateway errors)
//   - https://github.com/coder/websocket/issues/528 (structured error body preservation)
func TestS43_StreamS34_NonSSEResponsesAndJSONErrors(t *testing.T) {
	t.Run("S43_StreamS34_POST429RetryAfterVsAttemptTimeout", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		type postReq struct {
			Prompt string `json:"prompt"`
		}
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"message":"rate_limited"}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: recovered\n\n")
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		postOp := sse.POST[postReq, string]("/", sse.WithEvents(mux()))

		// Default Methods does NOT retry POST -> returns *HTTPError with DecodeJSON support.
		_, err := postOp.Open(t.Context(), c, postReq{Prompt: "hi"})
		httpErr, ok := errors.AsType[*defgo.HTTPError](err)
		if !ok || httpErr.StatusCode != 429 {
			t.Fatalf("expected 429 HTTPError, got %v", err)
		}
		var ae apiError
		if decErr := httpErr.DecodeJSON(&ae); decErr != nil || ae.Message != "rate_limited" {
			t.Fatalf("DecodeJSON=%+v err=%v", ae, decErr)
		}

		// With POST in Methods and short AttemptTimeout: AttemptTimeout must not include backoff sleep.
		calls.Store(0)
		stream, err := postOp.Open(t.Context(), c, postReq{Prompt: "hi"}, sse.WithRetry(defgo.RetryOptions{
			MaxRetries: 1, Methods: []string{"POST"}, AttemptTimeout: 200 * time.Millisecond, BaseDelay: time.Millisecond, Jitter: -1,
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		if got := collect(t, stream); !reflect.DeepEqual(got, []string{"recovered"}) || calls.Load() != 2 {
			t.Fatalf("got=%v calls=%d", got, calls.Load())
		}
	})

	t.Run("S43_StreamS34_500OversizedHTMLAnd200JSONGatewayError", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/html500":
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, strings.Repeat("<html/>", 16384))
			case "/json200":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"error":{"message":"model overloaded"}}`)
			case "/big200":
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, strings.Repeat("E", 1024))
			}
		}))
		t.Cleanup(srv.Close)

		cBounded := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)), defgo.WithMaxResponseBytes(4096))
		if _, err := sse.GET[struct{}, string]("/html500", sse.WithEvents(mux())).Open(t.Context(), cBounded, struct{}{}); !errors.Is(err, defgo.ErrBodyTooLarge) {
			t.Fatalf("expected ErrBodyTooLarge, got %v", err)
		}

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))
		_, err := sse.GET[struct{}, string]("/json200", sse.WithEvents(mux())).Open(t.Context(), c, struct{}{})
		if !errors.Is(err, defgo.ErrInvalidMediaType) || !strings.Contains(err.Error(), "model overloaded") {
			t.Fatalf("expected ErrInvalidMediaType preserving JSON snippet, got %v", err)
		}
		_, err = sse.GET[struct{}, string]("/big200", sse.WithEvents(mux())).Open(t.Context(), c, struct{}{})
		if !errors.Is(err, defgo.ErrInvalidMediaType) || !strings.Contains(err.Error(), strings.Repeat("E", 32)) {
			t.Fatalf("expected ErrInvalidMediaType with truncated snippet, got %v", err)
		}
	})
}

// TestS44_StreamS35_LLMStreamingDoneAndEventError covers S44 (stream S35).
// References:
//   - https://github.com/sashabaranov/go-openai/issues/173 ([DONE] sentinel vs mid-stream errors)
//   - https://github.com/anthropics/anthropic-sdk-go/issues/200 (mid-stream event: error)
//   - https://github.com/anthropics/anthropic-sdk-go/issues/450 (unknown event variants)
//   - https://github.com/openai/openai-go/issues/556 (empty / [DONE] JSON lines)
func TestS44_StreamS35_LLMStreamingDoneAndEventError(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)

	type openAIChunk struct {
		ID      string `json:"id"`
		Choices []struct {
			Delta struct {
				Content *string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	type streamEvent struct {
		Done  bool
		Text  string
		Err   string
		Tags  []string
		PtrOK bool
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.URL.Path {
		case "/openai":
			_, _ = io.WriteString(w,
				"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n"+
					"data: {\"id\":\"2\",\"choices\":[]}\n\n"+
					"data: {\"id\":\"3\",\"choices\":[{\"delta\":{}}]}\n\n"+
					"data: [DONE]\n\n"+
					"data: {\"id\":\"4\",\"choices\":[{\"delta\":{\"content\":\"AFTER_DONE\"}}]}\n\n",
			)
		case "/anthropic":
			_, _ = io.WriteString(w,
				"event: message_start\ndata: {\"type\":\"message_start\"}\n\n"+
					"event: content_block_delta\ndata: {\"text\":\"Hello\"}\n\n"+
					"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n",
			)
		}
	}))
	t.Cleanup(srv.Close)

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)), defgo.WithJSONOptions(jsonv2.RejectUnknownMembers(true)))

	t.Run("S44_StreamS35_OpenAIDoneAndPoolZeroing", func(t *testing.T) {
		evMux := sse.NewEventMux[streamEvent]().OnDefault(func(raw sse.RawEvent) (streamEvent, error) {
			if raw.Data == "[DONE]" {
				return streamEvent{Done: true}, nil
			}
			var ch openAIChunk
			if err := jsonv2.Unmarshal([]byte(raw.Data), &ch); err != nil {
				return streamEvent{}, err
			}
			var txt string
			var ptrOK bool
			if len(ch.Choices) > 0 && ch.Choices[0].Delta.Content != nil {
				txt = *ch.Choices[0].Delta.Content
				ptrOK = true
			}
			return streamEvent{Text: ch.ID + ":" + txt, PtrOK: ptrOK}, nil
		})
		stream, err := sse.GET[struct{}, streamEvent]("/openai", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		var got []streamEvent
		for ev, err := range stream.Events() {
			if err != nil {
				t.Fatal(err)
			}
			if ev.Done {
				break
			}
			got = append(got, ev)
		}
		if len(got) != 3 || got[0].Text != "1:Hi" || got[1].Text != "2:" || got[1].PtrOK || got[2].Text != "3:" || got[2].PtrOK {
			t.Fatalf("unexpected OpenAI events (possible sync.Pool aliasing): %+v", got)
		}

		// Also observe [DONE] via OnJSON + WithOnInvalidEvent.
		var invalid []sse.InvalidEvent
		jsonMux := sse.NewEventMux[string]().OnJSON("", func(ch openAIChunk) string { return ch.ID })
		s2, err := sse.GET[struct{}, string]("/openai", sse.WithEvents(jsonMux)).Open(
			t.Context(), c, struct{}{},
			sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { invalid = append(invalid, e) }),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		ids := collect(t, s2)
		if !reflect.DeepEqual(ids, []string{"1", "2", "3", "4"}) || len(invalid) != 1 || invalid[0].Reason != "decode-failed" || invalid[0].Data != "[DONE]" {
			t.Fatalf("ids=%v invalid=%+v", ids, invalid)
		}
	})

	t.Run("S44_StreamS35_AnthropicErrorEvent", func(t *testing.T) {
		type antErr struct {
			Type  string `json:"type"`
			Error struct {
				Type string `json:"type"`
			} `json:"error"`
		}
		evMux := sse.NewEventMux[streamEvent]().
			OnJSON("content_block_delta", func(p payload) streamEvent { return streamEvent{Text: p.Text} }).
			OnJSON("error", func(e antErr) streamEvent { return streamEvent{Err: e.Error.Type} })
		s1, err := sse.GET[struct{}, streamEvent]("/anthropic", sse.WithEvents(evMux)).Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer s1.Close()

		var got []streamEvent
		for ev, err := range s1.Events() {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, ev)
		}
		if len(got) != 2 || got[0].Text != "Hello" || got[1].Err != "overloaded_error" {
			t.Fatalf("got=%+v", got)
		}

		var unhandled []sse.InvalidEvent
		minMux := sse.NewEventMux[streamEvent]().OnJSON("content_block_delta", func(p payload) streamEvent { return streamEvent{Text: p.Text} })
		s2, err := sse.GET[struct{}, streamEvent]("/anthropic", sse.WithEvents(minMux)).Open(
			t.Context(), c, struct{}{}, sse.WithOnInvalidEvent(func(e sse.InvalidEvent) { unhandled = append(unhandled, e) }),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		for _, err := range s2.Events() {
			if err != nil {
				t.Fatal(err)
			}
		}
		if len(unhandled) != 2 || unhandled[1].Event != "error" || unhandled[1].Reason != "unhandled-event" {
			t.Fatalf("unhandled=%+v", unhandled)
		}
	})
}

// TestS45_StreamS36_EarlyBreakPullStopAndContextCancel covers S45 (stream S36).
// References:
//   - https://github.com/openai/openai-go/issues/495 (connection leak on unclosed body)
//   - https://github.com/r3labs/sse/issues/101 (leaked goroutines on disconnect)
//   - https://github.com/golang/go/issues/68099 (stream context cancellation propagation)
func TestS45_StreamS36_EarlyBreakPullStopAndContextCancel(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	var activeHandlers sync.WaitGroup
	t.Cleanup(activeHandlers.Wait)

	serverDone := make(chan struct{}, 4)
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		activeHandlers.Add(1)
		defer activeHandlers.Done()
		if mode.Load() == 1 {
			hijackWriteSSE(t, w,
				"HTTP/1.1 200 OK\r\n",
				"Content-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n",
				func(conn net.Conn) {},
			)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		chunk := "data: " + strings.Repeat("k", 1024) + "\n\n"
		for {
			if _, err := io.WriteString(w, chunk); err != nil {
				serverDone <- struct{}{}
				return
			}
			flusher.Flush()
			select {
			case <-r.Context().Done():
				serverDone <- struct{}{}
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}))
	t.Cleanup(srv.Close)

	c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(http1Transport(t)))

	t.Run("S45_StreamS36_RangeBreakOnInfiniteLiveStream", func(t *testing.T) {
		stream, err := op().Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		for ev, err := range stream.Events() {
			if err != nil || len(ev) != 1024 {
				t.Fatalf("len=%d err=%v", len(ev), err)
			}
			break
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("break took too long: %v", elapsed)
		}
		select {
		case <-serverDone:
		case <-time.After(2 * time.Second):
			t.Fatal("server handler did not observe client disconnect")
		}
	})

	t.Run("S45_StreamS36_IterPull2Stop", func(t *testing.T) {
		stream, err := op().Open(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		next, stop := iter.Pull2(stream.Events())
		ev, err, ok := next()
		if !ok || err != nil || len(ev) != 1024 {
			t.Fatalf("ok=%v err=%v len=%d", ok, err, len(ev))
		}
		stop()
		select {
		case <-serverDone:
		case <-time.After(2 * time.Second):
			t.Fatal("server handler did not exit after Pull2 stop()")
		}
	})

	t.Run("S45_StreamS36_CancelDuringBackoff", func(t *testing.T) {
		mode.Store(1)
		defer mode.Store(0)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream, err := op().Open(ctx, c, struct{}{}, sse.WithRetry(defgo.RetryOptions{
			MaxRetries: 2, BaseDelay: time.Hour, MaxDelay: time.Hour, Jitter: -1,
		}))
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(15 * time.Millisecond)
			cancel()
		}()
		var gotErr error
		for _, err := range stream.Events() {
			gotErr = err
		}
		if !errors.Is(gotErr, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", gotErr)
		}
	})
}

// TestS46_StreamS37_ReconnectAuthRefreshAndCallInfo covers S46 (stream S37).
// References:
//   - https://github.com/r3labs/sse/issues/174 (expired Bearer token on SSE reconnect)
//   - https://github.com/openai/openai-go/issues/1258 (middleware/context interaction across retries)
func TestS46_StreamS37_ReconnectAuthRefreshAndCallInfo(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	var handlers sync.WaitGroup
	t.Cleanup(handlers.Wait)

	var token atomic.Value
	token.Store("tok-1")
	var tok1Expired atomic.Bool
	var refreshes atomic.Int32

	type attemptSnap struct {
		info        defgo.CallInfo
		ok          bool
		lastEventID string
		auth        string
	}
	var mu sync.Mutex
	var snaps []attemptSnap

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		auth := r.Header.Get("Authorization")
		if !tok1Expired.Load() {
			if auth != "Bearer tok-1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			hijackWriteSSE(t, w,
				"HTTP/1.1 200 OK\r\n",
				"Content-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n",
				func(conn net.Conn) {
					frame := "id: 1\ndata: a\n\n"
					_, _ = fmt.Fprintf(conn, "%x\r\n%s\r\n", len(frame), frame)
					tok1Expired.Store(true)
				},
			)
			return
		}
		if auth != "Bearer tok-2" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"message":"expired"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "id: 2\ndata: b\n\n")
	}))
	t.Cleanup(srv.Close)

	authMW := middleware.RefreshingBearer(
		middleware.WithTokenReader(func() string { return token.Load().(string) }),
		middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
			refreshes.Add(1)
			token.Store("tok-2")
			return "tok-2", nil
		}),
	)
	attemptMW := func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			info, ok := defgo.CallInfoFromContext(r.Context())
			mu.Lock()
			snaps = append(snaps, attemptSnap{
				info:        info,
				ok:          ok,
				lastEventID: r.Header.Get("Last-Event-ID"),
				auth:        r.Header.Get("Authorization"),
			})
			mu.Unlock()
			return next.RoundTrip(r)
		})
	}

	c := defgo.NewClient(
		defgo.WithEndpoints(srv.URL),
		defgo.WithTransport(http1Transport(t)),
		defgo.WithMiddleware(authMW),
		defgo.WithAttemptMiddleware(attemptMW),
	)
	streamOp := sse.GET[struct{}, string]("/events", sse.WithMeta(map[string]any{"name": "events", "tier": "prod"}), sse.WithEvents(mux()))
	stream, err := streamOp.Open(t.Context(), c, struct{}{}, sse.WithRetry(defgo.RetryOptions{
		MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	if got := collect(t, stream); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("got=%v", got)
	}
	if refreshes.Load() != 1 {
		t.Fatalf("refreshes=%d", refreshes.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(snaps) != 3 {
		t.Fatalf("expected 3 attempts (initial tok-1, expired reconnect tok-1, refreshed tok-2), got %+v", snaps)
	}
	corr := snaps[0].info.CorrelationID
	for i, s := range snaps {
		if !s.ok || s.info.Kind != "sse" || s.info.Method != "GET" || s.info.Path != "/events" || s.info.CorrelationID != corr || s.info.Meta["tier"] != "prod" {
			t.Fatalf("attempt %d lost CallInfo: %+v", i, s)
		}
	}
	if snaps[1].lastEventID != "1" || snaps[2].lastEventID != "1" || snaps[2].auth != "Bearer tok-2" {
		t.Fatalf("reconnect snaps=%+v", snaps)
	}
}
