package bench

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
	"github.com/ecospec/defgo/sse"
	"github.com/ecospec/defgo/ws"
)

type boundPostPayload struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
	Note     string `json:"note"`
}

type boundPostIn struct {
	ID     string           `path:"id"`
	DryRun bool             `query:"dry_run"`
	Tenant string           `header:"X-Tenant"`
	Body   boundPostPayload `body:"json"`
}

type resolveURLIn struct {
	Tenant  string `path:"tenant"`
	OrderID string `path:"orderID"`
	ItemID  string `path:"itemID"`
	Expand  string `query:"expand"`
	Page    int    `query:"page"`
}

type sseOrderEvent struct {
	ID    string
	Total int
}

func newEmptyMockRT() http.RoundTripper {
	return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})
}

func buildSSEStreamPayload(n int) string {
	var sb strings.Builder
	sb.Grow(n * 84)
	for i := range n {
		fmt.Fprintf(&sb, "id: %d\nevent: order\ndata: {\"id\":\"ord-%d\",\"status\":\"paid\",\"total_cents\":%d}\n\n", i+1, i+1, 4200+i)
	}
	return sb.String()
}

func makeBalancerMembers(n int, weighted bool) []balancer.EndpointMember {
	members := make([]balancer.EndpointMember, n)
	for i := range n {
		w := 1
		if weighted {
			w = (i % 4) + 1
			if w == 1 && i == 0 {
				w = 5
			}
		}
		members[i] = balancer.EndpointMember{
			URL:    fmt.Sprintf("https://node-%d.example.com", i+1),
			Weight: w,
		}
	}
	return members
}

func startRFC6455EchoServer() (*httptest.Server, func()) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := make(map[net.Conn]struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Sec-WebSocket-Key")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hijacker.Hijack()
		if err != nil {
			return
		}
		mu.Lock()
		conns[conn] = struct{}{}
		mu.Unlock()

		wg.Go(func() {
			defer func() {
				mu.Lock()
				delete(conns, conn)
				mu.Unlock()
				_ = conn.Close()
			}()

			digest := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
			accept := base64.StdEncoding.EncodeToString(digest[:])
			if _, err := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept); err != nil {
				return
			}
			if err := rw.Flush(); err != nil {
				return
			}

			serveRFC6455EchoConn(conn, rw.Reader)
		})
	}))

	cleanup := func() {
		mu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		server.Close()
		wg.Wait()
	}
	return server, cleanup
}

func serveRFC6455EchoConn(conn net.Conn, reader *bufio.Reader) {
	var writeBuf []byte
	var readBuf []byte
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(reader, hdr[:]); err != nil {
			return
		}
		fin := hdr[0]&0x80 != 0
		opcode := hdr[0] & 0x0f
		masked := hdr[1]&0x80 != 0
		if !masked {
			return
		}
		n := uint64(hdr[1] & 0x7f)
		switch n {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(reader, ext[:]); err != nil {
				return
			}
			n = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(reader, ext[:]); err != nil {
				return
			}
			n = binary.BigEndian.Uint64(ext[:])
		}
		var mask [4]byte
		if _, err := io.ReadFull(reader, mask[:]); err != nil {
			return
		}
		if cap(readBuf) < int(n) {
			readBuf = make([]byte, int(n))
		}
		payload := readBuf[:int(n)]
		if _, err := io.ReadFull(reader, payload); err != nil {
			return
		}
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
		switch opcode {
		case 8:
			_ = writeRFC6455ServerFrame(conn, &writeBuf, true, 8, nil)
			return
		case 9:
			if err := writeRFC6455ServerFrame(conn, &writeBuf, true, 10, payload); err != nil {
				return
			}
		case 10:
		default:
			if err := writeRFC6455ServerFrame(conn, &writeBuf, fin, opcode, payload); err != nil {
				return
			}
		}
	}
}

func writeRFC6455ServerFrame(w io.Writer, buf *[]byte, fin bool, opcode byte, payload []byte) error {
	hdrLen := 2
	switch {
	case len(payload) > 65535:
		hdrLen += 8
	case len(payload) > 125:
		hdrLen += 2
	}
	total := hdrLen + len(payload)
	if cap(*buf) < total {
		*buf = make([]byte, total)
	}
	frame := (*buf)[:total]
	frame[0] = opcode
	if fin {
		frame[0] |= 0x80
	}
	switch hdrLen {
	case 2:
		frame[1] = byte(len(payload))
	case 4:
		frame[1] = 126
		binary.BigEndian.PutUint16(frame[2:4], uint16(len(payload)))
	case 10:
		frame[1] = 127
		binary.BigEndian.PutUint64(frame[2:10], uint64(len(payload)))
	}
	copy(frame[hdrLen:], payload)
	for len(frame) > 0 {
		n, err := w.Write(frame)
		if err != nil {
			return err
		}
		frame = frame[n:]
	}
	return nil
}

func BenchmarkHTTPDispatchEmpty(b *testing.B) {
	op := defgo.GET[struct{}, struct{}]("/ping")
	client := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(newEmptyMockRT()),
	)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := op.Do(ctx, client, struct{}{}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHTTPBoundPostJSON(b *testing.B) {
	want := order{ID: "ord-1", Status: "paid", TotalCents: 4200}
	op := defgo.POST[boundPostIn, order]("/orders/{id}")
	var gotTenant, gotDryRun, gotPath string
	rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		gotPath = req.URL.Path
		gotDryRun = req.URL.RawQuery
		gotTenant = req.Header.Get("X-Tenant")
		if req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
			_ = req.Body.Close()
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": {"application/json"}},
			Body:          io.NopCloser(strings.NewReader(orderJSON)),
			ContentLength: int64(len(orderJSON)),
			Request:       req,
		}, nil
	})
	client := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com"),
		defgo.WithTransport(rt),
	)
	in := boundPostIn{
		ID:     "ord-1",
		DryRun: true,
		Tenant: "acme",
		Body:   boundPostPayload{SKU: "sku-9", Quantity: 2, Note: "rush"},
	}
	ctx := b.Context()
	b.ReportAllocs()
	b.SetBytes(int64(len(orderJSON)))
	for b.Loop() {
		got, err := op.Do(ctx, client, in)
		if err != nil || got != want {
			b.Fatalf("got=%+v err=%v", got, err)
		}
	}
	if gotPath != "/orders/ord-1" || gotDryRun != "dry_run=true" || gotTenant != "acme" {
		b.Fatalf("unexpected wire request path=%q query=%q tenant=%q", gotPath, gotDryRun, gotTenant)
	}
}

func BenchmarkWireResolveURL(b *testing.B) {
	op := defgo.GET[resolveURLIn, struct{}]("/v2/tenants/{tenant}/orders/{orderID}/items/{itemID}")
	var lastPath, lastQuery string
	rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		lastPath = req.URL.Path
		lastQuery = req.URL.RawQuery
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})
	client := defgo.NewClient(
		defgo.WithEndpoints("https://api.example.com/base/"),
		defgo.WithTransport(rt),
	)
	in := resolveURLIn{
		Tenant:  "acme",
		OrderID: "ord-1",
		ItemID:  "item-42",
		Expand:  "lines",
		Page:    2,
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := op.Do(ctx, client, in); err != nil {
			b.Fatal(err)
		}
	}
	if lastPath != "/base/v2/tenants/acme/orders/ord-1/items/item-42" || lastQuery != "expand=lines&page=2" {
		b.Fatalf("unexpected resolved URL path=%q query=%q", lastPath, lastQuery)
	}
}

func BenchmarkBalancerPickFirst(b *testing.B) {
	members := makeBalancerMembers(5, false)
	bal := balancer.NewPickFirst(nil)
	info := balancer.PickInfo{Members: members, Method: http.MethodGet, Path: "/orders", Attempt: 1}
	done := balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: http.StatusOK}
	b.ReportAllocs()
	for b.Loop() {
		res, err := bal.Pick(info)
		if err != nil || res.Endpoint == "" {
			b.Fatalf("pick=%+v err=%v", res, err)
		}
		if res.Start != nil {
			res.Start()
		}
		if res.End != nil {
			res.End(done)
		}
		if res.Done != nil {
			res.Done(done)
		}
	}
}

func BenchmarkBalancerRoundRobinWeighted(b *testing.B) {
	members := makeBalancerMembers(5, true)
	bal := balancer.NewRoundRobin()
	info := balancer.PickInfo{Members: members, Method: http.MethodGet, Path: "/orders", Attempt: 1}
	b.ReportAllocs()
	for b.Loop() {
		res, err := bal.Pick(info)
		if err != nil || res.Endpoint == "" {
			b.Fatalf("pick=%+v err=%v", res, err)
		}
	}
}

func BenchmarkBalancerP2C(b *testing.B) {
	members := makeBalancerMembers(5, false)
	bal := balancer.NewP2C(nil)
	info := balancer.PickInfo{Members: members, Method: http.MethodGet, Path: "/orders", Attempt: 1}
	done := balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: http.StatusOK, Duration: 250 * time.Microsecond}
	b.ReportAllocs()
	for b.Loop() {
		res, err := bal.Pick(info)
		if err != nil || res.Endpoint == "" {
			b.Fatalf("pick=%+v err=%v", res, err)
		}
		if res.Start != nil {
			res.Start()
		}
		if res.End != nil {
			res.End(done)
		}
		if res.Done != nil {
			res.Done(done)
		}
	}
}

func BenchmarkBalancerOutlier(b *testing.B) {
	members := makeBalancerMembers(5, false)
	bal := balancer.OutlierDetection(balancer.NewRoundRobin(), balancer.OutlierOptions{
		ConsecutiveFailures: 5,
		BaseEjectionTime:    time.Second,
		MaxPenalty:          10 * time.Second,
		HalfOpen:            true,
	})
	info := balancer.PickInfo{Members: members, Method: http.MethodGet, Path: "/orders", Attempt: 1}
	done := balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: http.StatusOK}
	b.ReportAllocs()
	for b.Loop() {
		res, err := bal.Pick(info)
		if err != nil || res.Endpoint == "" {
			b.Fatalf("pick=%+v err=%v", res, err)
		}
		if res.Start != nil {
			res.Start()
		}
		if res.End != nil {
			res.End(done)
		}
		if res.Done != nil {
			res.Done(done)
		}
	}
}

func BenchmarkSSEStreamParse(b *testing.B) {
	const eventCount = 1000
	streamPayload := buildSSEStreamPayload(eventCount)
	mux := sse.NewEventMux[sseOrderEvent]().OnJSON("order", func(o order) sseOrderEvent {
		return sseOrderEvent{ID: o.ID, Total: o.TotalCents}
	})
	op := sse.GET[struct{}, sseOrderEvent]("/events", sse.WithEvents(mux))
	rt := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(streamPayload)),
			Request:    req,
		}, nil
	})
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
				b.Fatal("empty event ID")
			}
			count++
		}
		if err := stream.Close(); err != nil {
			b.Fatal(err)
		}
		if count != eventCount {
			b.Fatalf("events=%d, want %d", count, eventCount)
		}
	}
}

func BenchmarkWSFrameThroughput(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "64B", size: 64},
		{name: "16KB", size: 16 * 1024},
	} {
		b.Run(tc.name, func(b *testing.B) {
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

			payload := bytes.Repeat([]byte("a"), tc.size)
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
	}
}

func newMiddlewareBenchReq(method, rawURL string) *http.Request {
	req, err := http.NewRequest(method, rawURL, nil)
	if err != nil {
		panic(err)
	}
	ctx := defgo.WithCallInfo(context.Background(), defgo.CallInfo{
		Kind:          "http",
		Method:        method,
		Path:          req.URL.RequestURI(),
		Endpoint:      "https://user:pass@api.example.com",
		Attempt:       1,
		CorrelationID: "123e4567-e89b-42d3-a456-426614174000",
		Meta: map[string]any{
			"name":    "createOrder",
			"api_key": "secret-meta-key",
			"nested": map[string]any{
				"callback": "https://svc:secret@cb.example.com/hook?token=abc&ok=1",
			},
		},
	})
	return req.WithContext(ctx)
}

func BenchmarkMiddlewareSlogDisabled(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError + 4}))
	rt := middleware.Slog(logger)(newEmptyMockRT())
	req := newMiddlewareBenchReq(http.MethodGet, "https://api.example.com/orders?token=secret&page=1")
	b.ReportAllocs()
	for b.Loop() {
		resp, err := rt.RoundTrip(req)
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
	}
}

func BenchmarkMiddlewareSlogRedaction(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
	rt := middleware.Slog(logger)(newEmptyMockRT())
	req := newMiddlewareBenchReq(http.MethodGet, "https://user:pass@api.example.com/orders?token=secret&page=1&secret_key=xyz")
	b.ReportAllocs()
	for b.Loop() {
		resp, err := rt.RoundTrip(req)
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
	}
}

func BenchmarkMiddlewareBulkhead(b *testing.B) {
	rt := middleware.ConcurrencyLimit(64, 64)(newEmptyMockRT())
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/orders", nil)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		resp, err := rt.RoundTrip(req)
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
	}
}

func BenchmarkMiddlewareIdempotency(b *testing.B) {
	var seenKey string
	base := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		seenKey = req.Header.Get("Idempotency-Key")
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})
	rt := middleware.IdempotencyKey("")(base)
	req, err := http.NewRequest(http.MethodPost, "https://api.example.com/orders", nil)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		resp, err := rt.RoundTrip(req)
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	if seenKey == "" {
		b.Fatal("expected generated Idempotency-Key")
	}
}

func TestSubsystemsSanity(t *testing.T) {
	defer defgotest.AssertNoGoroutineLeaks(t)
	ctx := t.Context()

	t.Run("http_dispatch_and_resolve", func(t *testing.T) {
		emptyOp := defgo.GET[struct{}, struct{}]("/ping")
		emptyClient := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(newEmptyMockRT()))
		if _, err := emptyOp.Do(ctx, emptyClient, struct{}{}); err != nil {
			t.Fatal(err)
		}

		var gotPath, gotQuery, gotTenant string
		postOp := defgo.POST[boundPostIn, order]("/orders/{id}")
		postClient := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			gotPath, gotQuery, gotTenant = req.URL.Path, req.URL.RawQuery, req.Header.Get("X-Tenant")
			return &http.Response{
				StatusCode:    http.StatusOK,
				Header:        http.Header{"Content-Type": {"application/json"}},
				Body:          io.NopCloser(strings.NewReader(orderJSON)),
				ContentLength: int64(len(orderJSON)),
				Request:       req,
			}, nil
		})))
		got, err := postOp.Do(ctx, postClient, boundPostIn{
			ID:     "ord-1",
			DryRun: true,
			Tenant: "acme",
			Body:   boundPostPayload{SKU: "sku-9", Quantity: 2, Note: "rush"},
		})
		if err != nil || got.ID != "ord-1" || gotPath != "/orders/ord-1" || gotQuery != "dry_run=true" || gotTenant != "acme" {
			t.Fatalf("post mismatch: got=%+v err=%v path=%q query=%q tenant=%q", got, err, gotPath, gotQuery, gotTenant)
		}

		resOp := defgo.GET[resolveURLIn, struct{}]("/v2/tenants/{tenant}/orders/{orderID}/items/{itemID}")
		resClient := defgo.NewClient(defgo.WithEndpoints("https://api.example.com/base/"), defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			gotPath, gotQuery = req.URL.Path, req.URL.RawQuery
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
		})))
		if _, err := resOp.Do(ctx, resClient, resolveURLIn{Tenant: "acme", OrderID: "ord-1", ItemID: "item-42", Expand: "lines", Page: 2}); err != nil {
			t.Fatal(err)
		}
		if gotPath != "/base/v2/tenants/acme/orders/ord-1/items/item-42" || gotQuery != "expand=lines&page=2" {
			t.Fatalf("resolve mismatch: path=%q query=%q", gotPath, gotQuery)
		}
	})

	t.Run("balancers", func(t *testing.T) {
		members := makeBalancerMembers(4, true)
		info := balancer.PickInfo{Members: members, Method: http.MethodGet, Path: "/orders", Attempt: 1}
		done := balancer.DoneInfo{Attempted: true, Code: balancer.PickFaultOK, Status: http.StatusOK, Duration: time.Millisecond}
		for _, bal := range []balancer.Balancer{
			balancer.NewPickFirst(nil),
			balancer.NewRoundRobin(),
			balancer.NewP2C(nil),
			balancer.OutlierDetection(balancer.NewRoundRobin(), balancer.OutlierOptions{HalfOpen: true}),
		} {
			res, err := bal.Pick(info)
			if err != nil || res.Endpoint == "" {
				t.Fatalf("pick failed: %+v %v", res, err)
			}
			if res.Start != nil {
				res.Start()
			}
			if res.End != nil {
				res.End(done)
			}
			if res.Done != nil {
				res.Done(done)
			}
		}
	})

	t.Run("sse", func(t *testing.T) {
		payload := buildSSEStreamPayload(10)
		mux := sse.NewEventMux[sseOrderEvent]().OnJSON("order", func(o order) sseOrderEvent {
			return sseOrderEvent{ID: o.ID, Total: o.TotalCents}
		})
		op := sse.GET[struct{}, sseOrderEvent]("/events", sse.WithEvents(mux))
		client := defgo.NewClient(defgo.WithEndpoints("https://api.example.com"), defgo.WithTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(payload)),
				Request:    req,
			}, nil
		})))
		stream, err := op.Open(ctx, client, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		n := 0
		for ev, err := range stream.Events() {
			if err != nil {
				t.Fatal(err)
			}
			if ev.ID == "" {
				t.Fatal("empty event")
			}
			n++
		}
		if n != 10 {
			t.Fatalf("count=%d, want 10", n)
		}
	})

	t.Run("ws_echo", func(t *testing.T) {
		srv, cleanup := startRFC6455EchoServer()
		defer cleanup()
		op := ws.Define[struct{}, []byte, []byte]("/echo")
		client := defgo.NewClient(defgo.WithEndpoints(srv.URL))
		session, err := op.Connect(ctx, client, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		next, stop := iter.Pull2(session.Messages())
		defer stop()

		for _, size := range []int{64, 16 * 1024} {
			msg := bytes.Repeat([]byte("z"), size)
			if err := session.Send(ctx, msg); err != nil {
				t.Fatal(err)
			}
			got, err, ok := next()
			if !ok || err != nil || !bytes.Equal(got, msg) {
				t.Fatalf("size=%d ok=%v err=%v len=%d", size, ok, err, len(got))
			}
		}
	})

	t.Run("middleware", func(t *testing.T) {
		var slogOut bytes.Buffer
		redactingLogger := slog.New(slog.NewTextHandler(&slogOut, &slog.HandlerOptions{Level: slog.LevelInfo}))
		disabledLogger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError + 4}))
		var seenID string
		base := defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			seenID = req.Header.Get("Idempotency-Key")
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
		})
		for _, mw := range []defgo.Middleware{
			middleware.Slog(disabledLogger),
			middleware.Slog(redactingLogger),
			middleware.ConcurrencyLimit(8, 8),
			middleware.IdempotencyKey(""),
		} {
			req := newMiddlewareBenchReq(http.MethodPost, "https://user:pass@api.example.com/orders?token=secret&page=1")
			resp, err := mw(base).RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
		}
		logged := slogOut.String()
		if strings.Contains(logged, "secret") || strings.Contains(logged, "user:pass") {
			t.Fatalf("sensitive info leaked in log: %s", logged)
		}
		if seenID == "" {
			t.Fatal("missing idempotency key")
		}
	})
}
