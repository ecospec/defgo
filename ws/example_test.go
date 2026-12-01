package ws_test

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/internal/testutil"
	"github.com/defjs/defgo/ws"
)

func ExampleDefineWebSocket0() {
	server, cleanup := greetingServer()
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	greetings := ws.DefineWebSocket0[string, string]("greetings", ws.Spec0[string, string]{Path: "/greetings"})
	client := defgo.NewClient(defgo.WithEndpoint(server.URL))
	session, err := greetings.Connect(ctx, client)
	if err != nil {
		panic(err)
	}
	defer session.Close()
	for message, err := range session.Messages() {
		if err != nil {
			panic(err)
		}
		fmt.Println(message)
		break // Ending iteration closes the session.
	}
	// Output: hello /greetings
}

func ExampleWithClientDialer() {
	// This contract is identical for the default transport and a custom dialer.
	echo := ws.DefineWebSocket0[string, string]("echo", ws.Spec0[string, string]{Path: "/echo"})
	client := defgo.NewClient(defgo.WithEndpoint("http://example.test"))
	dialer := ws.WSDialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
		return ws.DialResponse{Conn: &exampleEchoConn{messages: make(chan []byte, 1), done: make(chan struct{})}, Status: http.StatusSwitchingProtocols}, nil
	})
	client = client.With(ws.WithClientDialer(dialer))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, err := echo.Connect(ctx, client)
	if err != nil {
		panic(err)
	}
	defer session.Close()
	if err := session.Send(ctx, "hello"); err != nil {
		panic(err)
	}
	for message, err := range session.Messages() {
		if err != nil {
			panic(err)
		}
		fmt.Println(message)
		break
	}
	// Output: hello
}

func ExampleBind() {
	server, cleanup := greetingServer()
	defer cleanup()
	client := defgo.NewClient(defgo.WithEndpoint(server.URL))
	rooms := ws.DefineWebSocket[int, string, string]("room", ws.Spec[int, string, string]{
		Path: "/rooms/:id",
		Builder: func(id int) (defgo.WSPlacement, error) {
			return defgo.WSPlacement{Path: map[string]string{"id": fmt.Sprint(id)}}, nil
		},
	})
	connectRoom := ws.Bind(client, rooms, ws.WithHeaders(http.Header{"X-Greeting": {"welcome"}}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, err := connectRoom(ctx, 42)
	if err != nil {
		panic(err)
	}
	defer session.Close()
	for message, err := range session.Messages() {
		if err != nil {
			panic(err)
		}
		fmt.Println(message)
		break
	}
	// Output: welcome /rooms/42
}

// greetingServer sends one short RFC 6455 text frame, then waits for disconnect.
func greetingServer() (*httptest.Server, func()) {
	var handlers sync.WaitGroup
	failures := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		serve := func() error {
			conn, rw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return err
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				return err
			}
			digest := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
			accept := base64.StdEncoding.EncodeToString(digest[:])
			if _, err := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept); err != nil {
				return err
			}
			greeting := r.Header.Get("X-Greeting")
			if greeting == "" {
				greeting = "hello"
			}
			message := greeting + " " + r.URL.Path
			if len(message) > 125 {
				return fmt.Errorf("example greeting exceeds short frame limit")
			}
			if _, err := rw.Write(append([]byte{0x81, byte(len(message))}, message...)); err != nil {
				return err
			}
			if err := rw.Flush(); err != nil {
				return err
			}
			_, err = io.Copy(io.Discard, rw)
			return err
		}
		failures <- serve()
	}))
	return server, func() {
		server.Close()
		handlers.Wait() // Server.Close does not wait for hijacked connections.
		close(failures)
		for err := range failures {
			if err != nil {
				panic(err)
			}
		}
	}
}

// exampleEchoConn is an offline, text-only transport for the custom dialer example.
type exampleEchoConn struct {
	messages chan []byte
	done     chan struct{}
	once     sync.Once
}

func (c *exampleEchoConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	select {
	case data := <-c.messages:
		return ws.MessageText, data, nil
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-c.done:
		return 0, nil, ws.CloseError{Code: ws.StatusNormalClosure}
	}
}
func (c *exampleEchoConn) Write(ctx context.Context, typ ws.MessageType, data []byte) error {
	if typ != ws.MessageText {
		return fmt.Errorf("example transport accepts text only")
	}
	select {
	case c.messages <- slices.Clone(data):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return io.ErrClosedPipe
	}
}
func (c *exampleEchoConn) Close(int, string) error { return c.CloseNow() }
func (c *exampleEchoConn) CloseNow() error {
	c.once.Do(func() { close(c.done) })
	return nil
}

func TestExamplesReleaseGoroutines(t *testing.T) {
	t.Cleanup(func() { testutil.AssertNoGoroutineLeaks(t) })
	ExampleDefineWebSocket0()
	ExampleWithClientDialer()
	ExampleBind()
}
