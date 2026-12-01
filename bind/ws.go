package bind

import (
	"fmt"
	"slices"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/ws"
)

// WithWSSubprotocols snapshots the offered WebSocket subprotocols.
func WithWSSubprotocols(protocols ...string) Option {
	protocols = slices.Clone(protocols)
	return func(o *options) { o.wsSubprotocols = slices.Clone(protocols) }
}
func WithWSMaxIncomingQueueSize(size int) Option {
	return func(o *options) { o.wsMaxIncomingQueueSize = size }
}
func WithWSMaxOutgoingQueueSize(size int) Option {
	return func(o *options) { o.wsMaxOutgoingQueueSize = size }
}

// WithWSReconnect snapshots the policy, including its slices and budget configuration.
func WithWSReconnect(policy defgo.RetryOptions) Option {
	clone := func(p defgo.RetryOptions) *defgo.RetryOptions {
		p.Methods = slices.Clone(p.Methods)
		p.StatusCodes = slices.Clone(p.StatusCodes)
		if p.Budget != nil {
			p.Budget = new(*p.Budget)
		}
		return &p
	}
	policy = *clone(policy)
	return func(o *options) { o.wsReconnect = clone(policy) }
}
func WithWSOnReconnect(fn func(ws.ReconnectInfo)) Option {
	return func(o *options) { o.wsOnReconnect = fn }
}

// WithWSHeartbeat must use the same message types as the WebSocket constructor.
func WithWSHeartbeat[InMsg, OutMsg any](cfg ws.HeartbeatConfig[InMsg, OutMsg]) Option {
	return func(o *options) { o.wsHeartbeat = cfg }
}

func TryWS[In, InMsg, OutMsg any](name, path string, opts ...Option) (*ws.WebSocketOp[In, InMsg, OutMsg], error) {
	c, err := compileContract[In](path, "WS")
	if err != nil {
		return nil, err
	}
	o := getOptions(opts)
	var heartbeat *ws.HeartbeatConfig[InMsg, OutMsg]
	if o.wsHeartbeat != nil {
		h, ok := o.wsHeartbeat.(ws.HeartbeatConfig[InMsg, OutMsg])
		if !ok {
			return nil, fmt.Errorf("bind: websocket heartbeat type mismatch")
		}
		heartbeat = &h
	}
	return ws.DefineWebSocket(name, ws.Spec[In, InMsg, OutMsg]{
		Path: path, Meta: o.meta, Subprotocols: o.wsSubprotocols,
		MaxIncomingQueueSize: o.wsMaxIncomingQueueSize, MaxOutgoingQueueSize: o.wsMaxOutgoingQueueSize,
		Reconnect: o.wsReconnect, OnReconnect: o.wsOnReconnect, Heartbeat: heartbeat,
		Builder: func(in In) (defgo.WSPlacement, error) {
			p, err := c.build(in)
			return defgo.WSPlacement{Path: p.Path, Query: p.Query, Headers: p.Headers}, err
		},
	}), nil
}
func MustWS[In, InMsg, OutMsg any](name, path string, opts ...Option) *ws.WebSocketOp[In, InMsg, OutMsg] {
	return must(TryWS[In, InMsg, OutMsg](name, path, opts...))
}
func WS[In, InMsg, OutMsg any](name, path string, opts ...Option) *ws.WebSocketOp[In, InMsg, OutMsg] {
	return MustWS[In, InMsg, OutMsg](name, path, opts...)
}
