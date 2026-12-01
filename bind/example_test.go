package bind_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/bind"
	"github.com/defjs/defgo/defgotest"
	"github.com/defjs/defgo/ws"
)

func ExampleGET() {
	type input struct {
		ID    string `path:"id"`
		Limit int    `query:"limit,omitzero"`
	}
	type order struct {
		ID string `json:"id"`
	}
	op := bind.GET[input, order, defgo.NoBody]("getOrder", "/orders/{id}")
	transport := defgotest.NewMockTransport(defgotest.JSONResponse(http.StatusOK, order{ID: "42"}))
	client := defgotest.NewClient(transport)
	for _, limit := range []int{0, 5} {
		out, err := op.Do(context.Background(), client, input{ID: "42", Limit: limit})
		if err != nil {
			panic(err)
		}
		req, ok := transport.Last()
		if !ok {
			panic("request was not recorded")
		}
		fmt.Printf("%s %s query=%q id=%s\n", req.Method, req.Path, req.RawQuery, out.ID)
	}
	// Output:
	// GET /orders/42 query="" id=42
	// GET /orders/42 query="limit=5" id=42
}

// echoConn implements the standard WSConn contract without network access.
// The example uses text frames and closes both reader and writer on shutdown.
type echoConn struct {
	messages chan []byte
	done     chan struct{}
	once     sync.Once
}

func (c *echoConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	select {
	case data := <-c.messages:
		return ws.MessageText, data, nil
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-c.done:
		return 0, nil, net.ErrClosed
	}
}
func (c *echoConn) Write(ctx context.Context, typ ws.MessageType, data []byte) error {
	if typ != ws.MessageText {
		return fmt.Errorf("expected text frame")
	}
	select {
	case c.messages <- bytes.Clone(data):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return net.ErrClosed
	}
}
func (c *echoConn) Close(int, string) error { return c.CloseNow() }
func (c *echoConn) CloseNow() error         { c.once.Do(func() { close(c.done) }); return nil }

func ExampleWS() {
	type input struct {
		Room  string `path:"room"`
		Token string `header:"X-Token"`
	}
	op := bind.WS[input, string, string]("chat", "/rooms/{room}", bind.WithWSSubprotocols("chat"))
	client := defgo.NewClient(defgo.WithEndpoint("https://chat.example/api"))
	dialer := ws.WSDialerFunc(func(_ context.Context, endpoint string, opts ws.DialOptions) (ws.DialResponse, error) {
		fmt.Println(endpoint, opts.Headers.Get("X-Token"), opts.Subprotocols[0])
		return ws.DialResponse{
			Conn:   &echoConn{messages: make(chan []byte, 1), done: make(chan struct{})},
			Status: http.StatusSwitchingProtocols, Subprotocol: "chat",
		}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, err := op.Connect(ctx, client, input{Room: "support", Token: "demo"}, ws.WithDialer(dialer))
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
	// Output:
	// wss://chat.example/api/rooms/support demo chat
	// hello
}
