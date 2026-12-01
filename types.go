package defgo

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
)

type NoBody struct{}
type Text string
type Bytes []byte

var ErrStreamNotSeekable = errors.New("defgo: stream body is not seekable")

type StreamBody struct {
	GetBody       func() (io.ReadCloser, error)
	Reader        io.ReadCloser
	ContentType   string
	ContentLength int64
}
type MultipartBody struct {
	Build func(w *multipart.Writer) error
}

// Patch represents an omitted field, an explicit null, or a merge-patch value.
type Patch[T any] struct {
	set  bool
	null bool
	val  T
}

func PatchOmit[T any]() Patch[T]     { return Patch[T]{} }
func PatchNull[T any]() Patch[T]     { return Patch[T]{set: true, null: true} }
func PatchValue[T any](v T) Patch[T] { return Patch[T]{set: true, val: v} }
func (p Patch[T]) IsSet() bool       { return p.set }
func (p Patch[T]) IsNull() bool      { return p.set && p.null }
func (p Patch[T]) IsZero() bool      { return !p.set }
func (p Patch[T]) Value() (T, bool)  { return p.val, p.set && !p.null }

func (p Patch[T]) MarshalJSONTo(enc *jsontext.Encoder) error {
	if !p.set || p.null {
		return enc.WriteToken(jsontext.Null)
	}
	return jsonv2.MarshalEncode(enc, p.val)
}

func (p *Patch[T]) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	switch dec.PeekKind() {
	case jsontext.KindInvalid:
		_, err := dec.ReadToken()
		return err
	case jsontext.KindNull:
		_, err := dec.ReadToken()
		if err == nil {
			*p = PatchNull[T]()
		}
		return err
	default:
		var val T
		if err := jsonv2.UnmarshalDecode(dec, &val); err != nil {
			return err
		}
		*p = PatchValue(val)
		return nil
	}
}

var _ jsonv2.MarshalerTo = Patch[int]{}
var _ jsonv2.UnmarshalerFrom = (*Patch[int])(nil)

type Validator interface{ Validate() error }

type QueryPlacement struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
}
type BodyPlacement struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
	Body    any
}
type WSPlacement struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
}

type RoundTripperFunc func(*http.Request) (*http.Response, error)

func (f RoundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

var _ http.RoundTripper = RoundTripperFunc(nil)
