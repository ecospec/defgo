package bind

import (
	"fmt"

	"github.com/defjs/defgo/sse"
)

func trySSE[In, Event, Err any](name, method, path string, events *sse.EventMux[Event], opts ...Option) (*sse.EventStreamOp[In, Event, Err], error) {
	if events == nil {
		return nil, fmt.Errorf("bind: nil EventMux")
	}
	c, err := compileContract[In](path, method)
	if err != nil {
		return nil, err
	}
	o := getOptions(opts)
	return sse.DefineEventStream(name, sse.Spec[In, Event, Err]{Method: method, Path: path, Meta: o.meta, MaxBufferSize: o.sseMaxBufferSize, Builder: c.build, Events: events}), nil
}

func TrySSEGet[In, Event, Err any](name, path string, events *sse.EventMux[Event], opts ...Option) (*sse.EventStreamOp[In, Event, Err], error) {
	return trySSE[In, Event, Err](name, "GET", path, events, opts...)
}
func MustSSEGet[In, Event, Err any](name, path string, events *sse.EventMux[Event], opts ...Option) *sse.EventStreamOp[In, Event, Err] {
	return must(TrySSEGet[In, Event, Err](name, path, events, opts...))
}
func SSEGet[In, Event, Err any](name, path string, events *sse.EventMux[Event], opts ...Option) *sse.EventStreamOp[In, Event, Err] {
	return MustSSEGet[In, Event, Err](name, path, events, opts...)
}

func TrySSEPost[In, Event, Err any](name, path string, events *sse.EventMux[Event], opts ...Option) (*sse.EventStreamOp[In, Event, Err], error) {
	return trySSE[In, Event, Err](name, "POST", path, events, opts...)
}
func MustSSEPost[In, Event, Err any](name, path string, events *sse.EventMux[Event], opts ...Option) *sse.EventStreamOp[In, Event, Err] {
	return must(TrySSEPost[In, Event, Err](name, path, events, opts...))
}
func SSEPost[In, Event, Err any](name, path string, events *sse.EventMux[Event], opts ...Option) *sse.EventStreamOp[In, Event, Err] {
	return MustSSEPost[In, Event, Err](name, path, events, opts...)
}
