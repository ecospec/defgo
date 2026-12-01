package bind

import (
	"fmt"
	"maps"
	"strings"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/ws"
)

type options struct {
	meta                   map[string]any
	sseMaxBufferSize       int
	wsSubprotocols         []string
	wsMaxIncomingQueueSize int
	wsMaxOutgoingQueueSize int
	wsReconnect            *defgo.RetryOptions
	wsOnReconnect          func(ws.ReconnectInfo)
	wsHeartbeat            any
}
type Option func(*options)

// WithMeta snapshots the metadata map; values retain their original ownership.
func WithMeta(meta map[string]any) Option {
	meta = maps.Clone(meta)
	return func(o *options) { o.meta = maps.Clone(meta) }
}
func WithSSEMaxBufferSize(size int) Option {
	return func(o *options) { o.sseMaxBufferSize = size }
}
func getOptions(opts []Option) options {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
func tryHTTP[In, Out, Err any](name, method, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	if !validToken(method) {
		return nil, fmt.Errorf("bind: invalid HTTP method %q", method)
	}
	method = strings.ToUpper(method)
	c, err := compileContract[In](path, method)
	if err != nil {
		return nil, err
	}
	o := getOptions(opts)
	return defgo.DefineRequest[In, Out, Err](name, method, path, c.build, defgo.WithRequestMeta(o.meta)), nil
}
func TryDefine[In, Out, Err any](name, method, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, method, path, opts...)
}
func MustDefine[In, Out, Err any](name, method, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryDefine[In, Out, Err](name, method, path, opts...))
}
func Define[In, Out, Err any](name, method, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustDefine[In, Out, Err](name, method, path, opts...)
}

func TryGET[In, Out, Err any](name, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, "GET", path, opts...)
}
func MustGET[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryGET[In, Out, Err](name, path, opts...))
}
func GET[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustGET[In, Out, Err](name, path, opts...)
}

func TryHEAD[In, Out, Err any](name, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, "HEAD", path, opts...)
}
func MustHEAD[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryHEAD[In, Out, Err](name, path, opts...))
}
func HEAD[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustHEAD[In, Out, Err](name, path, opts...)
}

func TryPOST[In, Out, Err any](name, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, "POST", path, opts...)
}
func MustPOST[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryPOST[In, Out, Err](name, path, opts...))
}
func POST[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustPOST[In, Out, Err](name, path, opts...)
}

func TryPUT[In, Out, Err any](name, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, "PUT", path, opts...)
}
func MustPUT[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryPUT[In, Out, Err](name, path, opts...))
}
func PUT[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustPUT[In, Out, Err](name, path, opts...)
}

func TryPATCH[In, Out, Err any](name, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, "PATCH", path, opts...)
}
func MustPATCH[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryPATCH[In, Out, Err](name, path, opts...))
}
func PATCH[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustPATCH[In, Out, Err](name, path, opts...)
}

func TryDELETE[In, Out, Err any](name, path string, opts ...Option) (*defgo.Request[In, Out, Err], error) {
	return tryHTTP[In, Out, Err](name, "DELETE", path, opts...)
}
func MustDELETE[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return must(TryDELETE[In, Out, Err](name, path, opts...))
}
func DELETE[In, Out, Err any](name, path string, opts ...Option) *defgo.Request[In, Out, Err] {
	return MustDELETE[In, Out, Err](name, path, opts...)
}
