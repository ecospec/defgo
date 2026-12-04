package wire

import (
	"context"
	"encoding"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"time"
)

type wireAdvR2NilPtrText struct {
	V string
}

func (p *wireAdvR2NilPtrText) MarshalText() ([]byte, error) {
	return []byte(p.V), nil
}

func TestAdversarialRT01PathParamDoubleEncoding(t *testing.T) {
	base, err := ParseBaseEndpoint("https://api.example.com/v1")
	if err != nil {
		t.Fatal(err)
	}
	uFast := ResolveFast(base, "/users/hello%20world", "q=1")
	if got := uFast.String(); got != "https://api.example.com/v1/users/hello%20world?q=1" {
		t.Fatalf("ResolveFast double-encoded path: %q", got)
	}
	uSlash := ResolveFast(base, "/items/a%2Fb", "")
	if got := uSlash.String(); got != "https://api.example.com/v1/items/a%2Fb" {
		t.Fatalf("ResolveFast lost %%2F: %q", got)
	}
	uSlow, err := ResolveRequestURL(base, "/items/a%20b%2Fc", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := uSlow.String(); got != "https://api.example.com/v1/items/a%20b%2Fc" {
		t.Fatalf("ResolveRequestURL double-encoded path: %q", got)
	}
	basePct, err := ParseBaseEndpoint("https://api.example.com/tenants/a%2Fb/v1")
	if err != nil {
		t.Fatal(err)
	}
	if got := ResolveFast(basePct, "/items", "").String(); got != "https://api.example.com/tenants/a%2Fb/v1/items" {
		t.Fatalf("ParseBaseEndpoint %%2F lost: %q", got)
	}
	if uSlowPct, err := ResolveRequestURL(basePct, "/items/1", nil); err != nil || uSlowPct.String() != "https://api.example.com/tenants/a%2Fb/v1/items/1" {
		t.Fatalf("ResolveRequestURL %%2F base failed: %v err=%v", uSlowPct, err)
	}
	if badEsc := ResolveFast(base, "/bad%zz", ""); !strings.Contains(badEsc.Path, "%zz") {
		t.Fatalf("expected raw fallback on invalid percent escape: %+v", badEsc)
	}
}

func TestAdversarialRT02NilStructStaticPath(t *testing.T) {
	type optIn struct {
		Filter string `query:"filter,omitzero"`
	}
	evalFn, _, err := CompileDirect[*optIn]("/v1/orders", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	var in *optIn
	dp, err := evalFn(in)
	if err != nil {
		t.Fatalf("eval(nil *optIn): %v", err)
	}
	if dp.Path != "/v1/orders" || !dp.RawPath {
		t.Fatalf("nil optional input dropped static path: %+v", dp)
	}
}

func TestAdversarialRT03HeaderControlChars(t *testing.T) {
	type hdrIn struct {
		Val string `header:"X-Custom"`
	}
	evalFn, _, err := CompileDirect[hdrIn]("/ping", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"ok\r\nEvil: 1", "ok\nline", "ok\rline", "ok\x00nul", "ok\x7fdel", "ok\x0bvt"} {
		if _, err := evalFn(hdrIn{Val: bad}); err == nil {
			t.Fatalf("expected error for control char payload %q", bad)
		}
	}
	if dp, err := evalFn(hdrIn{Val: "a\tb café"}); err != nil || dp.Headers.Get("X-Custom") != "a\tb café" {
		t.Fatalf("valid tab/utf8 header rejected: %+v err=%v", dp, err)
	}
}

type textInterfaceHolder struct {
	ID encodingTextMarshalerAlias `query:"id"`
}

type encodingTextMarshalerAlias interface {
	MarshalText() ([]byte, error)
}

func TestAdversarialRT15NilTextMarshalerPanic(t *testing.T) {
	type ptrHolder struct {
		When *time.Time `query:"when"`
	}
	pEval, _, err := CompileDirect[ptrHolder]("/t", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if dp, err := pEval(ptrHolder{}); err != nil || dp.Query != "" {
		t.Fatalf("expected optional nil *time.Time omitted without panic, got %+v err=%v", dp, err)
	}

	iEval, _, err := CompileDirect[textInterfaceHolder]("/t", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := iEval(textInterfaceHolder{}); err == nil {
		t.Fatal("expected error for nil TextMarshaler interface without panic")
	}

	type optIfaceHolder struct {
		ID encodingTextMarshalerAlias `query:"id,omitzero"`
	}
	oEval, _, err := CompileDirect[optIfaceHolder]("/t", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if dp, err := oEval(optIfaceHolder{}); err != nil || dp.Query != "" {
		t.Fatalf("unexpected omitzero nil TextMarshaler result: %+v err=%v", dp, err)
	}
}

func TestAdversarialRT16MultipartBoundaryConsistency(t *testing.T) {
	pb, err := PrepareBody(MultipartBody{Build: func(w *multipart.Writer) error {
		return w.WriteField("k", "v")
	}}, nil, nil, errors.New("not seekable"))
	if err != nil {
		t.Fatal(err)
	}
	_, params, err := mime.ParseMediaType(pb.ContentType)
	if err != nil {
		t.Fatal(err)
	}
	boundary := params["boundary"]
	if boundary == "" {
		t.Fatalf("missing boundary in %q", pb.ContentType)
	}
	firstBytes, err := io.ReadAll(pb.First)
	if err != nil {
		t.Fatal(err)
	}
	_ = pb.First.Close()
	if !strings.Contains(string(firstBytes), boundary) {
		t.Fatalf("first body missing boundary %q", boundary)
	}
	secondRC, err := pb.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	defer secondRC.Close()
	mr := multipart.NewReader(secondRC, boundary)
	part, err := mr.NextPart()
	if err != nil {
		t.Fatalf("multipart retry boundary mismatch: %v", err)
	}
	val, _ := io.ReadAll(part)
	if part.FormName() != "k" || string(val) != "v" {
		t.Fatalf("unexpected part %q=%q", part.FormName(), val)
	}

	var buildCalls int
	pbErr, err := PrepareBody(MultipartBody{Build: func(w *multipart.Writer) error {
		buildCalls++
		if buildCalls == 2 {
			return errors.New("rebuild failed")
		}
		return w.WriteField("k", "v")
	}}, nil, nil, errors.New("not seekable"))
	if err != nil {
		t.Fatal(err)
	}
	_ = pbErr.First.Close()
	if _, err := pbErr.GetBody(); err == nil {
		t.Fatal("expected GetBody multipart rebuild error")
	}

	if IsRedirectHop(context.Background()) || !IsRedirectHop(WithRedirectHop(context.Background())) {
		t.Fatal("redirect hop context marker mismatch")
	}
	d, ra, hasRA, _ := EvalRetryDelay(&RetryPolicy{StatusCodes: []int{500}, MaxRetryAfter: 5 * time.Second}, 0, 500, http.Header{"Retry-After": {"1"}})
	if !hasRA || ra != time.Second || d < time.Second {
		t.Fatalf("EvalRetryDelay custom status failed: d=%v ra=%v hasRA=%v", d, ra, hasRA)
	}
	_, _, hasRA418, _ := EvalRetryDelay(&RetryPolicy{StatusCodes: []int{500}, MaxRetryAfter: 5 * time.Second}, 0, 418, http.Header{"Retry-After": {"1"}})
	if hasRA418 {
		t.Fatal("unexpected Retry-After match for non-retryable 418")
	}
	if IsCrossOriginRedirect(context.Background()) || !IsCrossOriginRedirect(WithCrossOriginRedirect(context.Background())) {
		t.Fatal("cross-origin redirect context marker mismatch")
	}
}

func TestAdversarialR2_WIRE04TypedNilTextMarshalerInsideInterface(t *testing.T) {
	type tmIn struct {
		T encoding.TextMarshaler `query:"t"`
	}
	bindFn, err := Compile[tmIn]("/tm", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	var typedNil *wireAdvR2NilPtrText
	if _, err := bindFn(tmIn{T: typedNil}); err == nil || !strings.Contains(err.Error(), "nil TextMarshaler") {
		t.Fatalf("expected nil TextMarshaler error for typed nil pointer inside interface, got %v", err)
	}
	type tmOmitIn struct {
		T encoding.TextMarshaler `query:"t,omitzero"`
	}
	omitFn, err := Compile[tmOmitIn]("/tm", http.MethodGet, BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := omitFn(tmOmitIn{T: typedNil}); err == nil || !strings.Contains(err.Error(), "nil TextMarshaler") {
		t.Fatalf("expected nil TextMarshaler error for typed nil pointer under omitzero, got %v", err)
	}
	bound, err := bindFn(tmIn{T: &wireAdvR2NilPtrText{V: "ok"}})
	if err != nil || bound.Query.Get("t") != "ok" {
		t.Fatalf("expected valid pointer TextMarshaler to bind t=ok, got %+v err=%v", bound, err)
	}
}
