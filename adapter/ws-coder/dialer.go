// Package wscoder adapts github.com/coder/websocket to defgo WebSocket sessions.
package wscoder

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/coder/websocket"
	"github.com/defjs/defgo"
	"github.com/defjs/defgo/ws"
)

type options struct {
	dial          websocket.DialOptions
	readLimit     int64
	maxDrainBytes int64
}

// Option configures a coder WebSocket dialer.
type Option func(*options)

// WithDialOptions snapshots the headers and subprotocols in opts.
// The HTTP client and callbacks are shared with the caller.
func WithDialOptions(opts websocket.DialOptions) Option {
	opts.HTTPHeader = opts.HTTPHeader.Clone()
	opts.Subprotocols = slices.Clone(opts.Subprotocols)
	return func(o *options) { o.dial = opts }
}

func WithCompressionMode(mode websocket.CompressionMode) Option {
	return func(o *options) { o.dial.CompressionMode = mode }
}

func WithCompressionThreshold(n int) Option {
	return func(o *options) { o.dial.CompressionThreshold = n }
}

func WithHTTPClient(client *http.Client) Option {
	return func(o *options) { o.dial.HTTPClient = client }
}

// WithReadLimit sets a positive message limit; otherwise coder's default applies.
func WithReadLimit(limit int64) Option {
	return func(o *options) { o.readLimit = limit }
}

// WithMaxDrainBytes bounds draining the returned rejection body (default 4096).
// coder itself reads up to 1024 bytes and closes the original HTTP body first.
// A non-positive limit closes the returned body without draining it.
func WithMaxDrainBytes(limit int64) Option {
	return func(o *options) { o.maxDrainBytes = limit }
}

// NewDialer returns a reusable dialer. Options are applied in order.
func NewDialer(opts ...Option) ws.WSDialer {
	d := &dialer{maxDrainBytes: 4096}
	for _, opt := range opts {
		if opt != nil {
			opt(&d.options)
		}
	}
	return d
}

type dialer struct{ options }

func (d *dialer) Dial(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
	dialOpts := d.dial
	dialOpts.HTTPHeader = d.dial.HTTPHeader.Clone()
	if dialOpts.HTTPHeader == nil {
		dialOpts.HTTPHeader = make(http.Header)
	}
	for key, values := range o.Headers {
		dialOpts.HTTPHeader[http.CanonicalHeaderKey(key)] = slices.Clone(values)
	}
	dialOpts.Subprotocols = slices.Clone(d.dial.Subprotocols)
	if len(o.Subprotocols) > 0 {
		dialOpts.Subprotocols = slices.Clone(o.Subprotocols)
	}
	if o.HTTPClient != nil {
		dialOpts.HTTPClient = o.HTTPClient
	}
	conn, resp, err := websocket.Dial(ctx, u, &dialOpts)
	result := ws.DialResponse{}
	if err != nil {
		if resp != nil {
			_ = defgo.DrainAndClose(resp.Body, d.maxDrainBytes)
			result.Status, result.Headers = resp.StatusCode, resp.Header.Clone()
			return result, defgo.NewFault(defgo.FaultHTTPStatus, "websocket upgrade rejected", err).
				WithMeta(defgo.ResponseMeta{Status: result.Status, Headers: result.Headers})
		}
		return result, err
	}
	if d.readLimit > 0 {
		conn.SetReadLimit(d.readLimit)
	}
	return ws.DialResponse{
		Conn: &coderConn{conn: conn}, Headers: resp.Header.Clone(),
		Subprotocol: conn.Subprotocol(), Status: resp.StatusCode,
	}, nil
}

type coderConn struct{ conn *websocket.Conn }

func (c *coderConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	typ, data, err := c.conn.Read(ctx)
	if err != nil {
		if ce, ok := errors.AsType[websocket.CloseError](err); ok {
			return 0, nil, errors.Join(ws.CloseError{Code: ws.StatusCode(ce.Code), Reason: ce.Reason}, err)
		}
		return 0, nil, err
	}
	return ws.MessageType(typ), data, nil
}

func (c *coderConn) Write(ctx context.Context, typ ws.MessageType, data []byte) error {
	if typ != ws.MessageText && typ != ws.MessageBinary {
		return fmt.Errorf("invalid websocket message type: %d", typ)
	}
	return c.conn.Write(ctx, websocket.MessageType(typ), data)
}

func (c *coderConn) Close(code int, reason string) error {
	return c.conn.Close(websocket.StatusCode(code), reason)
}

func (c *coderConn) CloseNow() error { return c.conn.CloseNow() }

var _ ws.WSDialer = (*dialer)(nil)
var _ ws.WSConn = (*coderConn)(nil)
