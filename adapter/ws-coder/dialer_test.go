package wscoder_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/defjs/defgo"
	wscoder "github.com/defjs/defgo/adapter/ws-coder"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/internal/testutil"
	"github.com/defjs/defgo/ws"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	t.Cleanup(func() { testutil.AssertNoGoroutineLeaks(t) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// Wait for hijacked handlers too: httptest.Server.Close does not own their sockets.
func serve(t *testing.T, tls bool, handler func(context.Context, http.ResponseWriter, *http.Request)) *httptest.Server {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var handlers sync.WaitGroup
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		handler(ctx, w, r)
	})
	var server *httptest.Server
	if tls {
		server = httptest.NewTLSServer(h)
	} else {
		server = httptest.NewServer(h)
	}
	t.Cleanup(func() {
		cancel()
		server.Close()
		handlers.Wait()
		server.Client().CloseIdleConnections()
	})
	return server
}

func accept(t *testing.T, w http.ResponseWriter, r *http.Request, opts *websocket.AcceptOptions) *websocket.Conn {
	t.Helper()
	c, err := websocket.Accept(w, r, opts)
	if err != nil {
		t.Error(err)
	}
	return c
}

func dial(t *testing.T, ctx context.Context, d ws.WSDialer, u string, opts ws.DialOptions) ws.DialResponse {
	t.Helper()
	resp, err := d.Dial(ctx, u, opts)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Conn == nil || resp.Status != http.StatusSwitchingProtocols {
		t.Fatalf("invalid upgrade: %+v", resp)
	}
	t.Cleanup(func() { _ = resp.Conn.CloseNow() })
	return resp
}

type message struct {
	Text string `json:"text"`
}

func TestTypedContracts(t *testing.T) {
	op := ws.DefineWebSocket[string, message, message]("room", ws.Spec[string, message, message]{
		Path: "/rooms/:room", Subprotocols: []string{"chat"},
		Builder: func(room string) (defgo.WSPlacement, error) {
			return defgo.WSPlacement{Path: map[string]string{"room": room}}, nil
		},
	})
	op0 := ws.DefineWebSocket0[message, message]("zero", ws.Spec0[message, message]{Path: "/zero", Subprotocols: []string{"chat"}})
	for _, tls := range []bool{false, true} {
		for _, mode := range []string{"stdlib", "client", "call", "call-overrides-client", "compression"} {
			t.Run(fmt.Sprintf("tls=%t/%s", tls, mode), func(t *testing.T) {
				ctx := testContext(t)
				requests := make(chan string, 2)
				server := serve(t, tls, func(ctx context.Context, w http.ResponseWriter, r *http.Request) {
					requests <- r.URL.Path
					w.Header().Set("X-Upgrade", "accepted")
					c := accept(t, w, r, &websocket.AcceptOptions{
						Subprotocols: []string{"chat"}, CompressionMode: websocket.CompressionContextTakeover, CompressionThreshold: 1,
					})
					if c == nil {
						return
					}
					defer c.CloseNow()
					for range 2 {
						typ, data, err := c.Read(ctx)
						if err != nil {
							t.Error(err)
							return
						}
						var msg message
						if err := json.Unmarshal(data, &msg); err != nil || typ != websocket.MessageText {
							t.Errorf("typed JSON: type=%v err=%v", typ, err)
							return
						}
						msg.Text += "!"
						data, err = json.Marshal(msg)
						if err != nil {
							t.Error(err)
							return
						}
						if err := c.Write(ctx, typ, data); err != nil {
							t.Error(err)
							return
						}
					}
					if err := c.Close(websocket.StatusNormalClosure, "done"); err != nil {
						t.Error(err)
					}
				})
				clientOpts := []defgo.ClientOption{defgo.WithEndpoint(server.URL), defgo.WithTransport(server.Client().Transport)}
				var callOpts []ws.ConnectOption
				switch mode {
				case "client":
					clientOpts = append(clientOpts, ws.WithClientDialer(wscoder.NewDialer()))
				case "call", "call-overrides-client":
					if mode == "call-overrides-client" {
						clientOpts = append(clientOpts, ws.WithClientDialer(ws.WSDialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
							return ws.DialResponse{}, errors.New("client dialer must be overridden")
						})))
					}
					callOpts = append(callOpts, ws.WithDialer(wscoder.NewDialer()))
				case "compression":
					clientOpts = append(clientOpts, ws.WithClientDialer(wscoder.NewDialer(
						wscoder.WithCompressionMode(websocket.CompressionContextTakeover), wscoder.WithCompressionThreshold(1),
					)))
				}
				client := defgo.NewClient(clientOpts...)
				for _, zero := range []bool{false, true} {
					var session *ws.Session[message, message]
					var err error
					path := "/rooms/main"
					if zero {
						path = "/zero"
						session, err = op0.Connect(ctx, client, callOpts...)
					} else {
						session, err = op.Connect(ctx, client, "main", callOpts...)
					}
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = session.Close() })
					if got := <-requests; got != path {
						t.Fatalf("path=%q want %q", got, path)
					}
					info := session.Info()
					if info.Subprotocol != "chat" || info.Headers.Get("X-Upgrade") != "accepted" {
						t.Fatalf("upgrade info=%+v", info)
					}
					ext := info.Headers.Get("Sec-WebSocket-Extensions")
					if mode == "compression" && (ext != "permessage-deflate") || mode != "compression" && ext != "" {
						t.Fatalf("unexpected compression negotiation %q", ext)
					}
					payload := strings.Repeat("typed JSON ", 100)
					for range 2 {
						if err := session.Send(ctx, message{Text: payload}); err != nil {
							t.Fatal(err)
						}
					}
					count := 0
					for msg, err := range session.Messages() {
						if err != nil || msg.Text != payload+"!" {
							t.Fatalf("message=%+v err=%v", msg, err)
						}
						count++
					}
					if count != 2 {
						t.Fatalf("received %d messages; want 2 and a clean close", count)
					}
				}
			})
		}
	}
}

func TestTextBinaryAndCloseMapping(t *testing.T) {
	for _, code := range []websocket.StatusCode{websocket.StatusNormalClosure, websocket.StatusServiceRestart, websocket.StatusTryAgainLater} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx := testContext(t)
			server := serve(t, false, func(ctx context.Context, w http.ResponseWriter, r *http.Request) {
				c := accept(t, w, r, nil)
				if c == nil {
					return
				}
				defer c.CloseNow()
				for range 2 {
					typ, data, err := c.Read(ctx)
					if err != nil {
						t.Error(err)
						return
					}
					if err := c.Write(ctx, typ, data); err != nil {
						t.Error(err)
						return
					}
				}
				if err := c.Close(code, "peer reason"); err != nil {
					t.Error(err)
				}
			})
			c := dial(t, ctx, wscoder.NewDialer(nil), server.URL, ws.DialOptions{}).Conn
			for _, invalid := range []ws.MessageType{0, -1, 3, 9} {
				if err := c.Write(ctx, invalid, nil); err == nil || !strings.Contains(err.Error(), "invalid websocket message type") {
					t.Fatalf("invalid type %v: %v", invalid, err)
				}
			}
			for _, typ := range []ws.MessageType{ws.MessageText, ws.MessageBinary} {
				data := []byte("text")
				if typ == ws.MessageBinary {
					data = []byte{0, 0xff, 0x80, 1}
				}
				if err := c.Write(ctx, typ, data); err != nil {
					t.Fatal(err)
				}
				gotType, got, err := c.Read(ctx)
				if err != nil || gotType != typ || !bytes.Equal(got, data) {
					t.Fatalf("type=%v data=%x err=%v", gotType, got, err)
				}
			}
			typ, data, err := c.Read(ctx)
			ce, ok := errors.AsType[ws.CloseError](err)
			if typ != 0 || data != nil || !ok || ce.Reason != "peer reason" || ws.CloseStatus(err) != ws.StatusCode(code) || websocket.CloseStatus(err) != code {
				t.Fatalf("close mapping: type=%v data=%x err=%v", typ, data, err)
			}
		})
	}
}

func TestReadLimit(t *testing.T) {
	for _, limit := range []int64{0, -1, 8, 64} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			ctx := testContext(t)
			server := serve(t, false, func(ctx context.Context, w http.ResponseWriter, r *http.Request) {
				c := accept(t, w, r, nil)
				if c == nil {
					return
				}
				defer c.CloseNow()
				if err := c.Write(ctx, websocket.MessageText, bytes.Repeat([]byte("x"), 64)); err != nil {
					t.Error(err)
					return
				}
				_, _, _ = c.Read(ctx)
			})
			c := dial(t, ctx, wscoder.NewDialer(wscoder.WithReadLimit(limit)), server.URL, ws.DialOptions{}).Conn
			_, data, err := c.Read(ctx)
			if limit == 8 {
				if err == nil || !strings.Contains(err.Error(), "read limited") {
					t.Fatalf("expected read limit error, got %v", err)
				}
			} else if err != nil || len(data) != 64 {
				t.Fatalf("read %d bytes: %v", len(data), err)
			}
		})
	}
}

func TestCloseAndTransportErrors(t *testing.T) {
	ctx := testContext(t)
	closed := make(chan error, 1)
	server := serve(t, false, func(ctx context.Context, w http.ResponseWriter, r *http.Request) {
		c := accept(t, w, r, nil)
		if c == nil {
			return
		}
		defer c.CloseNow()
		_, _, err := c.Read(ctx)
		closed <- err
	})
	c := dial(t, ctx, wscoder.NewDialer(), server.URL, ws.DialOptions{}).Conn
	if err := c.Close(1000, "client done"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		ce, ok := errors.AsType[websocket.CloseError](err)
		if !ok || ce.Code != websocket.StatusNormalClosure || ce.Reason != "client done" {
			t.Fatalf("server close=%v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, u := range []string{"://bad", "ftp://example.test"} {
		resp, err := wscoder.NewDialer().Dial(ctx, u, ws.DialOptions{})
		if err == nil || defgo.CodeOf(err) != "" || resp.Conn != nil || resp.Status != 0 || resp.Headers != nil {
			t.Fatalf("dial %q: %+v %v", u, resp, err)
		}
	}
	c = dial(t, ctx, wscoder.NewDialer(), server.URL, ws.DialOptions{}).Conn
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err := c.Read(cancelled)
	if !errors.Is(err, context.Canceled) || ws.CloseStatus(err) != -1 {
		t.Fatalf("read cancellation=%v", err)
	}
	_ = c.CloseNow()
	if err := c.Write(ctx, ws.MessageText, []byte("closed")); err == nil {
		t.Fatal("write to closed connection succeeded")
	}
}

func TestCloseFailover(t *testing.T) {
	for _, code := range []websocket.StatusCode{websocket.StatusServiceRestart, websocket.StatusTryAgainLater} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx := testContext(t)
			primary := serve(t, false, func(_ context.Context, w http.ResponseWriter, r *http.Request) {
				c := accept(t, w, r, nil)
				if c != nil {
					defer c.CloseNow()
					if err := c.Close(code, "retry backup"); err != nil {
						t.Error(err)
					}
				}
			})
			backup := serve(t, false, func(ctx context.Context, w http.ResponseWriter, r *http.Request) {
				c := accept(t, w, r, nil)
				if c != nil {
					defer c.CloseNow()
					if err := c.Write(ctx, websocket.MessageText, []byte(`{"text":"backup"}`)); err != nil {
						t.Error(err)
						return
					}
					_ = c.Close(websocket.StatusNormalClosure, "done")
				}
			})
			picker := balancer.NewPickFirst(nil)
			reports := make(chan balancer.DoneInfo, 4)
			tracked := balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
				pick, err := picker.Pick(info)
				if err == nil {
					done := pick.Done
					pick.Done = func(info balancer.DoneInfo) { reports <- info; done(info) }
				}
				return pick, err
			})
			client := defgo.NewClient(defgo.WithEndpoints(primary.URL, backup.URL), defgo.WithBalancer(tracked),
				defgo.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}),
				ws.WithClientDialer(wscoder.NewDialer()))
			events := make(chan ws.ReconnectInfo, 1)
			op := ws.DefineWebSocket0[message, message]("failover", ws.Spec0[message, message]{})
			session, err := op.Connect(ctx, client, ws.WithOnReconnect(func(info ws.ReconnectInfo) { events <- info }))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = session.Close() })
			count := 0
			for msg, err := range session.Messages() {
				if err != nil || msg.Text != "backup" {
					t.Fatalf("message=%+v err=%v", msg, err)
				}
				count++
			}
			if count != 1 || session.Info().Endpoint != backup.URL {
				t.Fatalf("count=%d info=%+v", count, session.Info())
			}
			select {
			case event := <-events:
				if event.Attempt != 2 || event.Endpoint != backup.URL || ws.CloseStatus(event.Err) != ws.StatusCode(code) || websocket.CloseStatus(event.Err) != code {
					t.Fatalf("reconnect=%+v", event)
				}
			default:
				t.Fatal("missing reconnect event")
			}
			select {
			case report := <-reports:
				if report.Code != balancer.PickFaultUnavailable || !report.Attempted {
					t.Fatalf("primary report=%+v", report)
				}
			default:
				t.Fatal("missing balancer report")
			}
		})
	}
}

type countedBody struct {
	io.ReadCloser
	read   atomic.Int64
	closed atomic.Bool
}

func (b *countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	return n, err
}

func (b *countedBody) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

func TestUpgradeRejectionAndMaxDrainBytes(t *testing.T) {
	for _, status := range []int{429, 503} {
		for _, limit := range []int64{4096, 17, 0, -1} {
			t.Run(fmt.Sprintf("%d/drain=%d", status, limit), func(t *testing.T) {
				ctx := testContext(t)
				server := serve(t, false, func(_ context.Context, w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Retry-After", "2")
					w.WriteHeader(status)
					_, _ = io.WriteString(w, strings.Repeat("x", 8192))
				})
				transport := http.DefaultTransport.(*http.Transport).Clone()
				t.Cleanup(transport.CloseIdleConnections)
				var response *http.Response
				var body *countedBody
				client := &http.Client{Transport: defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					resp, err := transport.RoundTrip(r)
					if err == nil {
						body = &countedBody{ReadCloser: resp.Body}
						resp.Body = body
						response = resp
					}
					return resp, err
				})}
				opts := []wscoder.Option{wscoder.WithHTTPClient(client)}
				if limit != 4096 {
					opts = append(opts, wscoder.WithMaxDrainBytes(limit))
				}
				resp, err := wscoder.NewDialer(opts...).Dial(ctx, server.URL, ws.DialOptions{})
				fault, ok := defgo.AsFault(err)
				if !ok || fault.Code != defgo.FaultHTTPStatus || fault.Status != status || fault.Headers.Get("Retry-After") != "2" || errors.Unwrap(fault) == nil || !strings.Contains(err.Error(), "websocket upgrade rejected") {
					t.Fatalf("rejection fault=%+v", err)
				}
				if resp.Conn != nil || resp.Status != status || resp.Headers.Get("Retry-After") != "2" {
					t.Fatalf("rejection response=%+v", resp)
				}
				if body == nil || !body.closed.Load() || body.read.Load() != 1024 {
					t.Fatalf("original body=%+v", body)
				}
				// coder returns a 1024-byte cache after closing the original body.
				remaining, err := io.Copy(io.Discard, io.LimitReader(response.Body, 1025))
				if err != nil || remaining != 1024-min(max(limit, 0), 1024) {
					t.Fatalf("remaining=%d limit=%d err=%v", remaining, limit, err)
				}
				response.Header.Set("Retry-After", "mutated")
				if resp.Headers.Get("Retry-After") != "2" || fault.Headers.Get("Retry-After") != "2" {
					t.Fatal("response headers alias transport headers")
				}
			})
		}
	}
}

func TestOptionsImmutabilityAndPrecedence(t *testing.T) {
	ctx := testContext(t)
	requests := make(chan *http.Request, 9)
	server := serve(t, true, func(ctx context.Context, w http.ResponseWriter, r *http.Request) {
		requests <- r.Clone(ctx)
		w.Header().Set("X-Upgrade", "accepted")
		c := accept(t, w, r, &websocket.AcceptOptions{Subprotocols: []string{"base", "call"}, CompressionMode: websocket.CompressionContextTakeover})
		if c != nil {
			defer c.CloseNow()
			_, _, _ = c.Read(ctx)
		}
	})
	base := websocket.DialOptions{
		HTTPHeader: http.Header{"X-Base": {"base"}, "X-Override": {"base"}}, Subprotocols: []string{"base"},
		HTTPClient: server.Client(), Host: "virtual.example", CompressionMode: websocket.CompressionContextTakeover, CompressionThreshold: 1,
	}
	snapshot := wscoder.WithDialOptions(base)
	base.HTTPHeader["X-Base"][0] = "mutated"
	base.Subprotocols[0] = "mutated"
	d := wscoder.NewDialer(snapshot)
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			perCall := ws.DialOptions{Headers: http.Header{"x-override": {"call", "second"}}, Subprotocols: []string{"call"}, HTTPClient: server.Client()}
			before := perCall.Headers.Clone()
			resp, err := d.Dial(ctx, server.URL, perCall)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Conn.CloseNow()
			if resp.Subprotocol != "call" || resp.Headers.Get("Sec-WebSocket-Extensions") != "permessage-deflate" || !reflect.DeepEqual(perCall.Headers, before) || perCall.Subprotocols[0] != "call" {
				t.Errorf("per-call options mutated or not applied: %+v %+v", perCall, resp)
			}
		})
	}
	workers.Wait()
	for range 8 {
		select {
		case req := <-requests:
			if req.Host != "virtual.example" || req.Header.Get("X-Base") != "base" || !reflect.DeepEqual(req.Header.Values("X-Override"), []string{"call", "second"}) {
				t.Fatalf("request host=%q headers=%v", req.Host, req.Header)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	resp := dial(t, ctx, d, server.URL, ws.DialOptions{Subprotocols: []string{}})
	if resp.Subprotocol != "base" || base.HTTPHeader.Get("X-Base") != "mutated" || base.Subprotocols[0] != "mutated" {
		t.Fatal("base options changed or per-call options persisted")
	}
	if req := <-requests; req.Header.Get("X-Override") != "base" {
		t.Fatalf("per-call headers leaked into base: %v", req.Header)
	}
	// An option can be reused without a later option mutating its snapshot.
	badClient := &http.Client{Transport: defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("base client must be overridden")
	})}
	d = wscoder.NewDialer(snapshot, wscoder.WithHTTPClient(badClient), wscoder.WithCompressionMode(websocket.CompressionDisabled))
	resp = dial(t, ctx, d, server.URL, ws.DialOptions{HTTPClient: server.Client()})
	if resp.Headers.Get("Sec-WebSocket-Extensions") != "" {
		t.Fatal("later compression option did not override base")
	}
	<-requests
	if server.Client().CheckRedirect != nil || server.Client().Timeout != 0 {
		t.Fatal("HTTP client was mutated")
	}
}

// The raw peer deliberately implements only final frames of at most 125 bytes.
func readClientFrame(r io.Reader) (byte, []byte, error) {
	var header [2]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	if header[0]&0xf0 != 0x80 || header[1]&0x80 == 0 || header[1]&0x7f > 125 {
		return 0, nil, fmt.Errorf("invalid or unsupported client frame: %x", header)
	}
	var mask [4]byte
	if _, err := io.ReadFull(r, mask[:]); err != nil {
		return 0, nil, err
	}
	data := make([]byte, int(header[1]&0x7f))
	if _, err := io.ReadFull(r, data); err != nil {
		return 0, nil, err
	}
	for i := range data {
		data[i] ^= mask[i%4]
	}
	return header[0] & 0xf, data, nil
}

func TestRawRFC6455AndPingPong(t *testing.T) {
	ctx := testContext(t)
	ping, pong := make(chan string, 1), make(chan string, 1)
	serverDone := make(chan struct{})
	server := serve(t, false, func(handlerCtx context.Context, w http.ResponseWriter, r *http.Request) {
		defer close(serverDone)
		key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
		if err != nil || len(key) != 16 || r.Header.Get("Sec-WebSocket-Version") != "13" || !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			t.Error("invalid handshake request")
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(handlerCtx, func() { _ = conn.Close() })
		defer stop()
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Error(err)
			return
		}
		digest := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		if _, err := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(digest[:])); err != nil {
			t.Error(err)
			return
		}
		if err := rw.Flush(); err != nil {
			t.Error(err)
			return
		}
		writeFrame := func(opcode byte, data []byte) error {
			if _, err := rw.Write(append([]byte{0x80 | opcode, byte(len(data))}, data...)); err != nil {
				return err
			}
			return rw.Flush()
		}
		for _, opcode := range []byte{1, 2} {
			got, data, err := readClientFrame(rw)
			if err != nil || got != opcode || !bytes.Equal(data, []byte("hello")) {
				t.Errorf("raw frame opcode=%d data=%x err=%v", got, data, err)
				return
			}
			if err := writeFrame(opcode, data); err != nil {
				t.Error(err)
				return
			}
		}
		if err := writeFrame(9, []byte("ping")); err != nil {
			t.Error(err)
			return
		}
		opcode, data, err := readClientFrame(rw)
		if err != nil || opcode != 10 || string(data) != "ping" {
			t.Errorf("automatic pong opcode=%d data=%q err=%v", opcode, data, err)
			return
		}
		if err := writeFrame(10, []byte("unsolicited")); err != nil {
			t.Error(err)
			return
		}
		closeData := binary.BigEndian.AppendUint16(nil, 1000)
		closeData = append(closeData, "raw done"...)
		if err := writeFrame(8, closeData); err != nil {
			t.Error(err)
			return
		}
		opcode, data, err = readClientFrame(rw)
		if err != nil || opcode != 8 || !bytes.Equal(data, closeData) {
			t.Errorf("close reply opcode=%d data=%x err=%v", opcode, data, err)
		}
	})
	d := wscoder.NewDialer(wscoder.WithDialOptions(websocket.DialOptions{
		OnPingReceived: func(_ context.Context, payload []byte) bool { ping <- string(payload); return true },
		OnPongReceived: func(_ context.Context, payload []byte) { pong <- string(payload) },
	}))
	c := dial(t, ctx, d, server.URL, ws.DialOptions{}).Conn
	for _, typ := range []ws.MessageType{ws.MessageText, ws.MessageBinary} {
		if err := c.Write(ctx, typ, []byte("hello")); err != nil {
			t.Fatal(err)
		}
		got, data, err := c.Read(ctx)
		if err != nil || got != typ || string(data) != "hello" {
			t.Fatalf("raw echo type=%d data=%q err=%v", got, data, err)
		}
	}
	_, _, err := c.Read(ctx)
	if ws.CloseStatus(err) != ws.StatusNormalClosure || websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatalf("raw close: %v", err)
	}
	select {
	case got := <-ping:
		if got != "ping" {
			t.Fatal(got)
		}
	default:
		t.Fatal("missing ping callback")
	}
	select {
	case got := <-pong:
		if got != "unsolicited" {
			t.Fatal(got)
		}
	default:
		t.Fatal("missing pong callback")
	}
	// Finish reading the close reply before returning cancels t.Context().
	select {
	case <-serverDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
