package bind

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/balancer"
	"github.com/defjs/defgo/ws"
)

func checkBadWS[In any](t *testing.T, path, want string, opts ...Option) {
	t.Helper()
	op, err := TryWS[In, string, string]("bad", path, opts...)
	requireError(t, err, want)
	if op != nil {
		t.Fatal("invalid contract returned an operation")
	}
	checkPanic(t, func() { MustWS[In, string, string]("bad", path, opts...) })
	checkPanic(t, func() { WS[In, string, string]("bad", path, opts...) })
}

func TestWSConstructors(t *testing.T) {
	meta := map[string]any{"role": "reader"}
	opt := WithMeta(meta)
	meta["role"] = "changed"
	op, err := TryWS[no, string, string]("events", "/events", nil, opt)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []*ws.WebSocketOp[no, string, string]{
		op, MustWS[no, string, string]("events", "/events", opt), WS[no, string, string]("events", "/events", opt),
	} {
		requireEqual(t, op.Name(), "events")
		requireEqual(t, op.Path(), "/events")
		op.Meta()["role"] = "changed again"
		requireEqual(t, op.Meta(), map[string]any{"role": "reader"})
	}
	checkBadWS[no](t, "/{", "path")
	checkBadWS[no](t, "/{id}", "missing path binding")
	checkBadWS[PathFields](t, "/", "orphan path binding")
	checkBadWS[struct {
		ID    string `path:"id"`
		Other string `path:"id"`
	}](t, "/{id}", "duplicate path binding")
	checkBadWS[struct {
		id string `path:"id"`
	}](t, "/{id}", "unexported bound field")
	checkBadWS[struct{ ID string }](t, "/", "unbound exported field")
	checkBadWS[int](t, "/", "input must be a struct")
	type body struct {
		Body string `body:"json"`
	}
	type projected struct {
		Body string `json:"body"`
	}
	checkBadWS[body](t, "/", "WS cannot have a body")
	checkBadWS[projected](t, "/", "WS cannot have a body")
	for _, describe := range []func(string) (EndpointMeta, error){Describe[body], Describe[projected]} {
		m, err := describe("/")
		if err != nil {
			t.Fatal(err)
		}
		requireEqual(t, m.Body.Kind, BodyJSON)
	}
	for _, opt := range []Option{
		WithWSHeartbeat(ws.HeartbeatConfig[int, string]{}),
		WithWSHeartbeat(ws.HeartbeatConfig[string, int]{}),
	} {
		checkBadWS[no](t, "/", "heartbeat type mismatch", opt)
	}
}

func TestWSOptionSnapshots(t *testing.T) {
	protocols := []string{"chat", "json"}
	protocolOpt := WithWSSubprotocols(protocols...)
	protocols[0] = "mutated"
	policy := defgo.RetryOptions{
		MaxRetries: 2, Methods: []string{"GET"}, StatusCodes: []int{503},
		Budget: &balancer.RetryBudgetConfig{PercentCanRetry: .5, MinRetriesPerSecond: 4, TTL: time.Second},
	}
	retryOpt := WithWSReconnect(policy)
	policy.Methods[0], policy.StatusCodes[0], policy.Budget.TTL = "POST", 400, time.Hour
	for range 2 {
		o := getOptions([]Option{protocolOpt, retryOpt, WithWSMaxIncomingQueueSize(3), WithWSMaxOutgoingQueueSize(4)})
		requireEqual(t, o.wsSubprotocols, []string{"chat", "json"})
		requireEqual(t, o.wsMaxIncomingQueueSize, 3)
		requireEqual(t, o.wsMaxOutgoingQueueSize, 4)
		requireEqual(t, o.wsReconnect.MaxRetries, 2)
		requireEqual(t, o.wsReconnect.Methods, []string{"GET"})
		requireEqual(t, o.wsReconnect.StatusCodes, []int{503})
		requireEqual(t, *o.wsReconnect.Budget, balancer.RetryBudgetConfig{PercentCanRetry: .5, MinRetriesPerSecond: 4, TTL: time.Second})
		o.wsSubprotocols[0] = "changed"
		o.wsReconnect.Methods[0] = "DELETE"
		o.wsReconnect.StatusCodes[0] = 500
		o.wsReconnect.Budget.TTL = time.Minute
		o.wsReconnect.MaxRetries = 99
	}
	o := getOptions([]Option{WithWSSubprotocols(), WithWSReconnect(defgo.RetryOptions{})})
	if o.wsSubprotocols != nil || o.wsReconnect.Methods != nil || o.wsReconnect.StatusCodes != nil || o.wsReconnect.Budget != nil {
		t.Fatalf("zero-value option changed: %+v", o)
	}
}

func TestWSRuntimeBuildErrors(t *testing.T) {
	client := defgo.NewClient(defgo.WithEndpoint("http://example.test"))
	dialer := ws.WithDialer(ws.WSDialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
		t.Error("invalid input reached the dialer")
		return ws.DialResponse{}, fmt.Errorf("unexpected dial")
	}))
	op := WS[*PathFields, string, string]("nil", "/{id}")
	session, err := op.Connect(t.Context(), client, nil, dialer)
	requireError(t, err, "nil input with non-optional fields")
	requireEqual(t, defgo.CodeOf(err), defgo.FaultReqBuildFailed)
	if session != nil {
		t.Fatal("invalid input returned a session")
	}
	for _, tc := range []struct {
		name, want string
		opt        Option
	}{
		{"incoming", "negative websocket queue size", WithWSMaxIncomingQueueSize(-1)},
		{"outgoing", "negative websocket queue size", WithWSMaxOutgoingQueueSize(-1)},
		{"heartbeat", "invalid websocket heartbeat", WithWSHeartbeat(ws.HeartbeatConfig[string, string]{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := WS[no, string, string](tc.name, "/", tc.opt)
			_, err := op.Connect(t.Context(), client, no{}, dialer)
			requireError(t, err, tc.want)
			requireEqual(t, defgo.CodeOf(err), defgo.FaultReqBuildFailed)
		})
	}
}

type wsOutgoing struct {
	Text string `json:"text"`
}
type wsIncoming struct {
	Reply string `json:"reply"`
}

// shortcut: only short text frames are supported; extend when fixtures exceed 125 bytes.
func serveWSExchange(w http.ResponseWriter, r *http.Request, drop bool) error {
	key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	if err != nil || len(key) != 16 || r.Header.Get("Sec-WebSocket-Version") != "13" {
		return fmt.Errorf("invalid websocket handshake")
	}
	conn, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	accept := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	if _, err := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: chat\r\n\r\n", base64.StdEncoding.EncodeToString(accept[:])); err != nil {
		return err
	}
	if err := rw.Flush(); err != nil {
		return err
	}
	if drop {
		return nil
	}
	for {
		var header [2]byte
		if _, err := io.ReadFull(rw, header[:]); err != nil {
			return err
		}
		if header[0] == 0x88 {
			return nil
		}
		if header[0] != 0x81 || header[1]&0x80 == 0 || header[1]&0x7f > 125 {
			return fmt.Errorf("expected a short masked text frame: %x", header)
		}
		var mask [4]byte
		if _, err := io.ReadFull(rw, mask[:]); err != nil {
			return err
		}
		data := make([]byte, int(header[1]&0x7f))
		if _, err := io.ReadFull(rw, data); err != nil {
			return err
		}
		for i := range data {
			data[i] ^= mask[i%4]
		}
		var message wsOutgoing
		if err := jsonv2.Unmarshal(data, &message); err != nil {
			return err
		}
		reply := wsIncoming{Reply: message.Text}
		if message.Text == "ping" {
			reply.Reply = "pong"
		} else if message.Text != "hello" {
			return fmt.Errorf("unexpected message: %+v", message)
		}
		payload, err := jsonv2.Marshal(reply)
		if err != nil {
			return err
		}
		if _, err := rw.Write(append([]byte{0x81, byte(len(payload))}, payload...)); err != nil {
			return err
		}
		if err := rw.Flush(); err != nil {
			return err
		}
		if message.Text == "hello" {
			// Session.Close may cancel the socket before its close frame is sent.
			_, err := io.Copy(io.Discard, rw)
			return err
		}
	}
}

func TestWSExchange(t *testing.T) {
	type input struct {
		ID      string   `path:"id"`
		Query   []string `query:"q"`
		Token   string   `header:"x-token"`
		Session string   `cookie:"session"`
	}
	for _, path := range []string{"/rooms/{id}", "/rooms/:id"} {
		t.Run(path, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var attempts atomic.Int32
			served := make(chan error, 3)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := attempts.Add(1)
				cookie, err := r.Cookie("session")
				if r.Method != "GET" || r.URL.EscapedPath() != "/rooms/a%2Fb%20c" || r.URL.Query().Encode() != (url.Values{"q": {"one", "two words"}}).Encode() || r.Header.Get("X-Token") != "token" || err != nil || cookie.Value != "cookie-value" || r.Header.Get("Sec-WebSocket-Protocol") != "chat, json" {
					http.Error(w, "bad placement", http.StatusBadRequest)
					served <- fmt.Errorf("bad placement: %s %s %v", r.Method, r.URL, r.Header)
					return
				}
				if attempt == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					served <- nil
					return
				}
				served <- serveWSExchange(w, r, attempt == 2)
			}))
			defer server.Close()
			protocols := []string{"chat", "json"}
			protocolOpt := WithWSSubprotocols(protocols...)
			protocols[0] = "mutated"
			policy := defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Nanosecond, Jitter: -1, StatusCodes: []int{503}}
			retryOpt := WithWSReconnect(policy)
			policy.StatusCodes[0] = 400
			reconnected := make(chan ws.ReconnectInfo, 1)
			acked := make(chan struct{}, 1)
			heartbeat := ws.HeartbeatConfig[wsIncoming, wsOutgoing]{
				Interval: time.Millisecond, Timeout: time.Second,
				Message: func() wsOutgoing { return wsOutgoing{Text: "ping"} },
				IsAck: func(msg wsIncoming) bool {
					if msg.Reply != "pong" {
						return false
					}
					select {
					case acked <- struct{}{}:
					default:
					}
					return true
				},
			}
			heartbeatOpt := WithWSHeartbeat(heartbeat)
			heartbeat.Message = nil
			op := WS[input, wsIncoming, wsOutgoing]("chat", path,
				WithMeta(map[string]any{"role": "reader"}), protocolOpt, retryOpt,
				WithWSMaxIncomingQueueSize(2), WithWSMaxOutgoingQueueSize(2), heartbeatOpt,
				WithWSOnReconnect(func(info ws.ReconnectInfo) { reconnected <- info }),
			)
			client := defgo.NewClient(defgo.WithEndpoint(server.URL))
			session, err := op.Connect(ctx, client, input{ID: "a/b c", Query: []string{"one", "two words"}, Token: "token", Session: "cookie-value"})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			select {
			case info := <-reconnected:
				requireEqual(t, info.Attempt, 3)
				if info.Err == nil || info.CorrelationID == "" {
					t.Fatalf("missing reconnect context: %+v", info)
				}
			case <-ctx.Done():
				t.Fatal("reconnect callback:", ctx.Err())
			}
			requireEqual(t, session.Info().Subprotocol, "chat")
			select {
			case <-acked:
			case <-ctx.Done():
				t.Fatal("heartbeat acknowledgement:", ctx.Err())
			}
			if err := session.Send(ctx, wsOutgoing{Text: "hello"}); err != nil {
				t.Fatal(err)
			}
			received := false
			for msg, err := range session.Messages() {
				if err != nil {
					t.Fatal(err)
				}
				requireEqual(t, msg, wsIncoming{Reply: "hello"})
				received = true
				break
			}
			if !received {
				t.Fatal("no typed message received")
			}
			for range 3 {
				select {
				case err := <-served:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("server completion:", ctx.Err())
				}
			}
			requireEqual(t, attempts.Load(), int32(3))
		})
	}
}
