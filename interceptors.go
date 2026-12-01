package defgo

import (
	"bytes"
	"context"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
)

type Interceptor interface{ isDefgoInterceptor() }
type OperationKind string

const (
	OperationHTTP OperationKind = "http"
	OperationSSE  OperationKind = "sse"
	OperationWS   OperationKind = "ws"
)

type OperationInfo struct {
	Kind               OperationKind
	Name, Method, Path string
	Meta               map[string]any
	CorrelationID      string
	Attempt            int
	Endpoint           string
}
type OperationInterceptor func(context.Context, OperationInfo, func(context.Context) error) error
type HTTPNext func(context.Context, *HTTPRequest) (*HTTPResponse, error)
type HTTPInterceptor func(context.Context, *HTTPRequest, HTTPNext) (*HTTPResponse, error)
type SSENext func(context.Context, *SSERequest) (*SSEOpenInfo, error)
type SSEInterceptor func(context.Context, *SSERequest, SSENext) (*SSEOpenInfo, error)
type WSNext func(context.Context, *WSRequest) (*WSConnectionInfo, error)
type WSInterceptor func(context.Context, *WSRequest, WSNext) (*WSConnectionInfo, error)

func (OperationInterceptor) isDefgoInterceptor() {}
func (HTTPInterceptor) isDefgoInterceptor()      {}
func (SSEInterceptor) isDefgoInterceptor()       {}
func (WSInterceptor) isDefgoInterceptor()        {}

type HTTPRequest struct {
	Method, BaseEndpoint, Path string
	Query                      url.Values
	Headers                    http.Header
	Body                       any
	RawBody                    []byte
	ContentType, CorrelationID string
	Attempt                    int
	Meta                       map[string]any
	Replayable                 bool
}

func (r *HTTPRequest) Clone() *HTTPRequest {
	if r == nil {
		return nil
	}
	c := *r
	c.Headers, c.Query, c.RawBody, c.Meta = r.Headers.Clone(), r.Query.Clone(), bytes.Clone(r.RawBody), maps.Clone(r.Meta)
	return &c
}

type HTTPResponse struct {
	Status        int
	Headers       http.Header
	Body          []byte
	Raw           *http.Response
	URL, Endpoint string
	Attempt       int
	CorrelationID string
}

func MakeResponse(status int, headers http.Header, body []byte) *HTTPResponse {
	h := headers.Clone()
	if h == nil {
		h = make(http.Header)
	}
	return &HTTPResponse{Status: status, Headers: h, Body: bytes.Clone(body)}
}

type SSERequest struct {
	Method, BaseEndpoint, Path string
	Query                      url.Values
	Headers                    http.Header
	Body                       any
	LastEventID, CorrelationID string
	Attempt                    int
	Meta                       map[string]any
}

func (r *SSERequest) Clone() *SSERequest {
	if r == nil {
		return nil
	}
	c := *r
	c.Headers, c.Query, c.Meta = r.Headers.Clone(), r.Query.Clone(), maps.Clone(r.Meta)
	return &c
}

type SSEOpenInfo struct {
	Status        int
	Headers       http.Header
	URL, Endpoint string
	Attempt       int
	CorrelationID string
	Body          io.ReadCloser
	Raw           *http.Response
}
type WSRequest struct {
	BaseEndpoint, Path string
	Query              url.Values
	Headers            http.Header
	Subprotocols       []string
	CorrelationID      string
	Attempt            int
	Meta               map[string]any
}

func (r *WSRequest) Clone() *WSRequest {
	if r == nil {
		return nil
	}
	c := *r
	c.Headers, c.Query, c.Meta, c.Subprotocols = r.Headers.Clone(), r.Query.Clone(), maps.Clone(r.Meta), slices.Clone(r.Subprotocols)
	return &c
}

type WSConnectionInfo struct {
	URL, Endpoint string
	Headers       http.Header
	Subprotocol   string
	Attempt       int
	CorrelationID string
	Conn          any
}
