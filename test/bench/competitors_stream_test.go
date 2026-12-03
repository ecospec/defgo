package bench

import (
	"bufio"
	"bytes"
	jsonv2 "encoding/json/v2"
	"io"
	"iter"
	"net/http"
	"strings"
	"testing"

	coderws "github.com/coder/websocket"
	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/sse"
	"github.com/ecospec/defgo/ws"
	gorillaws "github.com/gorilla/websocket"
	gosse "github.com/tmaxmax/go-sse"
)

func newSSEResponseRT(payload string) http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(payload)),
			Request:    req,
		}, nil
	})
}

func consumeScannerSSE(body io.Reader) (int, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var dataBuf []byte
	hasData := false
	count := 0
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			if hasData {
				var o order
				if err := jsonv2.Unmarshal(dataBuf, &o); err != nil {
					return count, err
				}
				if o.ID != "" {
					count++
				}
				dataBuf = dataBuf[:0]
				hasData = false
			}
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, val, _ := bytes.Cut(line, []byte{':'})
		if len(val) > 0 && val[0] == ' ' {
			val = val[1:]
		}
		if bytes.Equal(field, []byte("data")) {
			if hasData {
				dataBuf = append(dataBuf, '\n')
			}
			dataBuf = append(dataBuf, val...)
			hasData = true
		}
	}
	return count, scanner.Err()
}

func BenchmarkCompetitorsSSE1000Events(b *testing.B) {
	const eventCount = 1000
	streamPayload := buildSSEStreamPayload(eventCount)
	rt := newSSEResponseRT(streamPayload)

	b.Run("defgo", func(b *testing.B) {
		mux := sse.NewEventMux[sseOrderEvent]().OnJSON("order", func(o order) sseOrderEvent {
			return sseOrderEvent{ID: o.ID, Total: o.TotalCents}
		})
		op := sse.GET[struct{}, sseOrderEvent]("/events", sse.WithEvents(mux))
		client := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(rt))
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(streamPayload)))
		for b.Loop() {
			stream, err := op.Open(ctx, client, struct{}{})
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for ev, err := range stream.Events() {
				if err != nil {
					_ = stream.Close()
					b.Fatal(err)
				}
				if ev.ID == "" {
					_ = stream.Close()
					b.Fatal("empty event")
				}
				count++
			}
			if err := stream.Close(); err != nil {
				b.Fatal(err)
			}
			if count != eventCount {
				b.Fatalf("count=%d, want %d", count, eventCount)
			}
		}
	})

	b.Run("tmaxmax_go_sse", func(b *testing.B) {
		hc := &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(streamPayload)))
		for b.Loop() {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.example.com/events", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := hc.Do(req)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for ev, err := range gosse.Read(resp.Body, nil) {
				if err != nil {
					_ = resp.Body.Close()
					b.Fatal(err)
				}
				var o order
				if err := jsonv2.Unmarshal([]byte(ev.Data), &o); err != nil {
					_ = resp.Body.Close()
					b.Fatal(err)
				}
				if o.ID == "" {
					_ = resp.Body.Close()
					b.Fatal("empty order ID")
				}
				count++
			}
			if err := resp.Body.Close(); err != nil {
				b.Fatal(err)
			}
			if count != eventCount {
				b.Fatalf("count=%d, want %d", count, eventCount)
			}
		}
	})

	b.Run("bufio_Scanner", func(b *testing.B) {
		hc := &http.Client{Transport: rt}
		ctx := b.Context()
		b.ReportAllocs()
		b.SetBytes(int64(len(streamPayload)))
		for b.Loop() {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.example.com/events", nil)
			if err != nil {
				b.Fatal(err)
			}
			resp, err := hc.Do(req)
			if err != nil {
				b.Fatal(err)
			}
			count, scanErr := consumeScannerSSE(resp.Body)
			closeErr := resp.Body.Close()
			if scanErr != nil || closeErr != nil || count != eventCount {
				b.Fatalf("count=%d scanErr=%v closeErr=%v", count, scanErr, closeErr)
			}
		}
	})
}

func BenchmarkCompetitorsWSEcho(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "64B", size: 64},
		{name: "16KB", size: 16 * 1024},
	} {
		payload := bytes.Repeat([]byte("a"), tc.size)

		b.Run(tc.name+"/defgo", func(b *testing.B) {
			srv, cleanup := startRFC6455EchoServer()
			defer cleanup()

			op := ws.Define[struct{}, []byte, []byte]("/echo")
			client := defgo.NewClient(defgo.WithEndpoints(srv.URL))
			ctx := b.Context()
			session, err := op.Connect(ctx, client, struct{}{})
			if err != nil {
				b.Fatal(err)
			}
			defer session.Close()

			next, stop := iter.Pull2(session.Messages())
			defer stop()

			if err := session.Send(ctx, payload); err != nil {
				b.Fatal(err)
			}
			got, err, ok := next()
			if !ok || err != nil || len(got) != tc.size {
				b.Fatalf("warmup: ok=%v err=%v len=%d", ok, err, len(got))
			}

			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			for b.Loop() {
				if err := session.Send(ctx, payload); err != nil {
					b.Fatal(err)
				}
				got, err, ok := next()
				if !ok || err != nil || len(got) != tc.size {
					b.Fatalf("echo: ok=%v err=%v len=%d", ok, err, len(got))
				}
			}
		})

		b.Run(tc.name+"/coder_websocket", func(b *testing.B) {
			srv, cleanup := startRFC6455EchoServer()
			defer cleanup()

			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/echo"
			ctx := b.Context()
			conn, _, err := coderws.Dial(ctx, wsURL, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close(coderws.StatusNormalClosure, "")

			if err := conn.Write(ctx, coderws.MessageBinary, payload); err != nil {
				b.Fatal(err)
			}
			typ, got, err := conn.Read(ctx)
			if err != nil || typ != coderws.MessageBinary || len(got) != tc.size {
				b.Fatalf("warmup: typ=%v err=%v len=%d", typ, err, len(got))
			}

			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			for b.Loop() {
				if err := conn.Write(ctx, coderws.MessageBinary, payload); err != nil {
					b.Fatal(err)
				}
				typ, got, err := conn.Read(ctx)
				if err != nil || typ != coderws.MessageBinary || len(got) != tc.size {
					b.Fatalf("echo: typ=%v err=%v len=%d", typ, err, len(got))
				}
			}
		})

		b.Run(tc.name+"/gorilla_websocket", func(b *testing.B) {
			srv, cleanup := startRFC6455EchoServer()
			defer cleanup()

			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/echo"
			ctx := b.Context()
			dialer := gorillaws.Dialer{}
			conn, _, err := dialer.DialContext(ctx, wsURL, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()

			if err := conn.WriteMessage(gorillaws.BinaryMessage, payload); err != nil {
				b.Fatal(err)
			}
			mt, got, err := conn.ReadMessage()
			if err != nil || mt != gorillaws.BinaryMessage || len(got) != tc.size {
				b.Fatalf("warmup: mt=%v err=%v len=%d", mt, err, len(got))
			}

			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			for b.Loop() {
				if err := conn.WriteMessage(gorillaws.BinaryMessage, payload); err != nil {
					b.Fatal(err)
				}
				mt, got, err := conn.ReadMessage()
				if err != nil || mt != gorillaws.BinaryMessage || len(got) != tc.size {
					b.Fatalf("echo: mt=%v err=%v len=%d", mt, err, len(got))
				}
			}
		})
	}
}

func TestCompetitorsStreamSanity(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	ctx := t.Context()

	t.Run("sse_10_events", func(t *testing.T) {
		const wantN = 10
		payload := buildSSEStreamPayload(wantN)
		rt := newSSEResponseRT(payload)

		mux := sse.NewEventMux[sseOrderEvent]().OnJSON("order", func(o order) sseOrderEvent {
			return sseOrderEvent{ID: o.ID, Total: o.TotalCents}
		})
		stream, err := sse.GET[struct{}, sseOrderEvent]("/events", sse.WithEvents(mux)).
			Open(ctx, defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(rt)), struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for ev, err := range stream.Events() {
			if err != nil || ev.ID == "" {
				_ = stream.Close()
				t.Fatalf("defgo sse: ev=%+v err=%v", ev, err)
			}
			n++
		}
		if err := stream.Close(); err != nil || n != wantN {
			t.Fatalf("defgo sse: n=%d close=%v", n, err)
		}

		hc := &http.Client{Transport: rt}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.example.com/events", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		n = 0
		for ev, err := range gosse.Read(resp.Body, nil) {
			if err != nil {
				_ = resp.Body.Close()
				t.Fatal(err)
			}
			var o order
			if err := jsonv2.Unmarshal([]byte(ev.Data), &o); err != nil || o.ID == "" {
				_ = resp.Body.Close()
				t.Fatalf("go-sse: o=%+v err=%v", o, err)
			}
			n++
		}
		if err := resp.Body.Close(); err != nil || n != wantN {
			t.Fatalf("go-sse: n=%d close=%v", n, err)
		}

		req2, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.example.com/events", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp2, err := hc.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		n, err = consumeScannerSSE(resp2.Body)
		if closeErr := resp2.Body.Close(); err != nil || closeErr != nil || n != wantN {
			t.Fatalf("scanner sse: n=%d err=%v close=%v", n, err, closeErr)
		}
	})

	t.Run("ws_echo", func(t *testing.T) {
		for _, size := range []int{64, 16 * 1024} {
			payload := bytes.Repeat([]byte("w"), size)
			srv, cleanup := startRFC6455EchoServer()
			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/echo"

			session, err := ws.Define[struct{}, []byte, []byte]("/echo").Connect(ctx, defgo.NewClient(defgo.WithEndpoints(srv.URL)), struct{}{})
			if err != nil {
				cleanup()
				t.Fatal(err)
			}
			next, stop := iter.Pull2(session.Messages())
			if err := session.Send(ctx, payload); err != nil {
				stop()
				_ = session.Close()
				cleanup()
				t.Fatal(err)
			}
			got, err, ok := next()
			stop()
			_ = session.Close()
			if !ok || err != nil || !bytes.Equal(got, payload) {
				cleanup()
				t.Fatalf("defgo ws: size=%d ok=%v err=%v len=%d", size, ok, err, len(got))
			}

			cc, _, err := coderws.Dial(ctx, wsURL, nil)
			if err != nil {
				cleanup()
				t.Fatal(err)
			}
			if err := cc.Write(ctx, coderws.MessageBinary, payload); err != nil {
				_ = cc.CloseNow()
				cleanup()
				t.Fatal(err)
			}
			ctyp, cgot, err := cc.Read(ctx)
			_ = cc.Close(coderws.StatusNormalClosure, "")
			if err != nil || ctyp != coderws.MessageBinary || !bytes.Equal(cgot, payload) {
				cleanup()
				t.Fatalf("coder ws: size=%d typ=%v err=%v len=%d", size, ctyp, err, len(cgot))
			}

			gdialer := gorillaws.Dialer{}
			gc, _, err := gdialer.DialContext(ctx, wsURL, nil)
			if err != nil {
				cleanup()
				t.Fatal(err)
			}
			if err := gc.WriteMessage(gorillaws.BinaryMessage, payload); err != nil {
				_ = gc.Close()
				cleanup()
				t.Fatal(err)
			}
			gt, ggot, err := gc.ReadMessage()
			_ = gc.Close()
			if err != nil || gt != gorillaws.BinaryMessage || !bytes.Equal(ggot, payload) {
				cleanup()
				t.Fatalf("gorilla ws: size=%d mt=%v err=%v len=%d", size, gt, err, len(ggot))
			}
			cleanup()
		}
	})
}
