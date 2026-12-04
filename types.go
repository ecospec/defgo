package defgo

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sync/atomic"

	"github.com/ecospec/defgo/internal/wire"
)

var (
	ErrBodyTooLarge      = errors.New("defgo: body limit exceeded")
	ErrStreamNotSeekable = errors.New("defgo: stream body is not seekable")
	ErrInvalidMediaType  = errors.New("defgo: unexpected media type")
)

// HTTPError represents a completed HTTP response with a non-2xx status code.
// Use errors.AsType[*defgo.HTTPError](err) to inspect status codes, headers,
// raw body bytes, or decode structured error payloads via DecodeJSON.
type HTTPError struct {
	StatusCode                           int
	Header                               http.Header
	Body                                 []byte
	Method, URL, Endpoint, CorrelationID string
	Attempt                              int
}

func (e *HTTPError) Error() string {
	if e == nil {
		return "defgo: <nil HTTPError>"
	}
	if e.Method != "" && e.URL != "" {
		return fmt.Sprintf("defgo: %s %s: HTTP %d", e.Method, e.URL, e.StatusCode)
	}
	return fmt.Sprintf("defgo: HTTP %d", e.StatusCode)
}
func (e *HTTPError) DecodeJSON(dst any, opts ...jsonv2.Options) error {
	if e == nil {
		return errors.New("defgo: nil HTTPError")
	}
	return jsonv2.Unmarshal(e.Body, dst, opts...)
}

type (
	Middleware       func(http.RoundTripper) http.RoundTripper
	RoundTripperFunc func(*http.Request) (*http.Response, error)
	StreamBody       = wire.StreamBody
	MultipartBody    = wire.MultipartBody
	Validator        interface{ Validate() error }
	ResponseMeta     struct {
		Status, Attempt              int
		Headers                      http.Header
		URL, Endpoint, CorrelationID string
	}
	CallInfo struct {
		Kind, Method, Path, Endpoint, CorrelationID string
		Attempt                                     int
		Meta                                        map[string]any
	}
	callInfoKey struct{}
	lazyID      struct{ p atomic.Pointer[string] }
	callStatic  struct {
		kind, method, path string
		meta               map[string]any
	}
	lazyCallInfo struct {
		own      lazyID
		shared   *lazyID
		static   *callStatic
		endpoint string
		attempt  int
	}
	callCtx struct {
		context.Context
		lci lazyCallInfo
	}
	fastCallCtx struct {
		context.Context
		static   *callStatic
		endpoint string
		own      lazyID
	}
)

func (f RoundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (l *lazyID) get() string {
	if s := l.p.Load(); s != nil {
		return *s
	}
	v := wire.NewCorrelationID()
	l.p.CompareAndSwap(nil, &v)
	return *l.p.Load()
}
func (l *lazyCallInfo) correlationID() string {
	if l.shared != nil {
		return l.shared.get()
	}
	return l.own.get()
}
func (c *callCtx) Value(key any) any {
	if key == (callInfoKey{}) {
		return &c.lci
	}
	return c.Context.Value(key)
}
func (c *fastCallCtx) Value(key any) any {
	if key == (callInfoKey{}) {
		return c
	}
	return c.Context.Value(key)
}
func init() { wire.PeekCallInfo = peekCallInfo }

func WithCallInfo(ctx context.Context, info CallInfo) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	info.Meta = maps.Clone(info.Meta)
	return context.WithValue(ctx, callInfoKey{}, info)
}
func peekCallInfo(ctx context.Context) (wire.CallInfoView, bool) {
	if ctx == nil {
		return wire.CallInfoView{}, false
	}
	switch v := ctx.Value(callInfoKey{}).(type) {
	case *fastCallCtx:
		return wire.CallInfoView{
			Kind: v.static.kind, Method: v.static.method, Path: v.static.path,
			Endpoint: v.endpoint, Attempt: 1, CorrelationID: v.own.get(), Meta: v.static.meta,
		}, true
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
