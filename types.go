package defgo

import (
	"context"
	"maps"
	"net/http"
	"sync/atomic"

	"github.com/ecospec/defgo/internal/wire"
)

type (
	Middleware       func(http.RoundTripper) http.RoundTripper
	RoundTripperFunc func(*http.Request) (*http.Response, error)
	StreamBody       = wire.StreamBody
	MultipartBody    = wire.MultipartBody
	Validator        interface{ Validate() error }
)

func (f RoundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type ResponseMeta struct {
	Status, Attempt              int
	Headers                      http.Header
	URL, Endpoint, CorrelationID string
}

type CallInfo struct {
	Kind, Method, Path, Endpoint, CorrelationID string
	Attempt                                     int
	Meta                                        map[string]any
}

type callInfoKey struct{}

type lazyID struct{ p atomic.Pointer[string] }

func (l *lazyID) get() string {
	if s := l.p.Load(); s != nil {
		return *s
	}
	v := wire.NewCorrelationID()
	l.p.CompareAndSwap(nil, &v)
	return *l.p.Load()
}

type callStatic struct {
	kind, method, path string
	meta               map[string]any
}

type lazyCallInfo struct {
	own      lazyID
	shared   *lazyID
	static   *callStatic
	endpoint string
	attempt  int
}

func (l *lazyCallInfo) correlationID() string {
	if l.shared != nil {
		return l.shared.get()
	}
	return l.own.get()
}

type callCtx struct {
	context.Context
	lci lazyCallInfo
}

func (c *callCtx) Value(key any) any {
	if key == (callInfoKey{}) {
		return &c.lci
	}
	return c.Context.Value(key)
}

func WithCallInfo(ctx context.Context, info CallInfo) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	info.Meta = maps.Clone(info.Meta)
	return context.WithValue(ctx, callInfoKey{}, info)
}

func init() {
	wire.PeekCallInfo = peekCallInfo
}

// peekCallInfo returns a read-only call info view without cloning Meta.
func peekCallInfo(ctx context.Context) (wire.CallInfoView, bool) {
	if ctx == nil {
		return wire.CallInfoView{}, false
	}
	switch v := ctx.Value(callInfoKey{}).(type) {
	case *lazyCallInfo:
		return wire.CallInfoView{
			Kind: v.static.kind, Method: v.static.method, Path: v.static.path,
			Endpoint: v.endpoint, Attempt: v.attempt, CorrelationID: v.correlationID(), Meta: v.static.meta,
		}, true
	case CallInfo:
		return wire.CallInfoView{
			Kind: v.Kind, Method: v.Method, Path: v.Path,
			Endpoint: v.Endpoint, Attempt: v.Attempt, CorrelationID: v.CorrelationID, Meta: v.Meta,
		}, true
	default:
		return wire.CallInfoView{}, false
	}
}

func CallInfoFromContext(ctx context.Context) (CallInfo, bool) {
	v, ok := peekCallInfo(ctx)
	if !ok {
		return CallInfo{}, false
	}
	return CallInfo{
		Kind: v.Kind, Method: v.Method, Path: v.Path,
		Endpoint: v.Endpoint, Attempt: v.Attempt, CorrelationID: v.CorrelationID, Meta: maps.Clone(v.Meta),
	}, true
}
