package bind

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"mime"
	"mime/multipart"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
	"uuid"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/defgotest"
	"github.com/defjs/defgo/sse"
)

type no = defgo.NoBody
type PathFields struct {
	ID string `path:"id"`
}
type QueryFields struct {
	Query string `query:"q,omitzero"`
}
type JSONFields struct {
	Title string `json:"title,omitzero"`
}
type hiddenBound struct {
	ID string `path:"id"`
}
type hiddenNested struct{ hiddenBound }
type hiddenPlain struct {
	*hiddenPlain
	unused  int
	Ignored string `defgo:"-"`
}
type Recursive struct{ *Recursive }
type RecursivePointer *RecursivePointer
type WrappedID string
type pointerText int

func (p *pointerText) MarshalText() ([]byte, error) { return []byte(fmt.Sprintf("p%d", *p)), nil }

type brokenText struct{}

func (brokenText) MarshalText() ([]byte, error) { return nil, errors.New("text failed") }

func requireError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want %q", err, want)
	}
}
func requireEqual[T any](t *testing.T, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}
func checkBad[In any](t *testing.T, path, method, want string) {
	t.Helper()
	_, err := TryDefine[In, no, no]("bad", method, path)
	requireError(t, err, want)
}
func checkPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("expected panic")
		}
	}()
	fn()
}
func build[In any](t *testing.T, path, method string, in In) defgo.BodyPlacement {
	t.Helper()
	c, err := compileContract[In](path, method)
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.build(in)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func record[In any](t *testing.T, path string, in In, opts ...defgo.ClientOption) defgotest.RecordedRequest {
	t.Helper()
	rt := defgotest.NewMockTransport(defgotest.TextResponse(204, ""))
	op := POST[In, no, no]("record", path)
	if _, err := op.Do(t.Context(), rt.NewClient(opts...), in); err != nil {
		t.Fatal(err)
	}
	req, ok := rt.Last()
	if !ok {
		t.Fatal("no request")
	}
	return req
}

func TestHTTPConstructors(t *testing.T) {
	type request = defgo.Request[no, no, no]
	tests := []struct {
		method      string
		try         func(string, string, ...Option) (*request, error)
		must, short func(string, string, ...Option) *request
	}{
		{"GET", TryGET[no, no, no], MustGET[no, no, no], GET[no, no, no]},
		{"HEAD", TryHEAD[no, no, no], MustHEAD[no, no, no], HEAD[no, no, no]},
		{"POST", TryPOST[no, no, no], MustPOST[no, no, no], POST[no, no, no]},
		{"PUT", TryPUT[no, no, no], MustPUT[no, no, no], PUT[no, no, no]},
		{"PATCH", TryPATCH[no, no, no], MustPATCH[no, no, no], PATCH[no, no, no]},
		{"DELETE", TryDELETE[no, no, no], MustDELETE[no, no, no], DELETE[no, no, no]},
	}
	meta := map[string]any{"role": "reader"}
	opt := WithMeta(meta)
	meta["role"] = "mutated"
	for _, tc := range tests {
		t.Run(tc.method, func(t *testing.T) {
			op, err := tc.try("test", "/", nil, opt)
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range []*request{op, tc.must("test", "/", opt), tc.short("test", "/", opt)} {
				requireEqual(t, op.Method(), tc.method)
				requireEqual(t, op.Name(), "test")
				requireEqual(t, op.Path(), "/")
				m := op.Meta()
				m["role"] = "changed"
				requireEqual(t, op.Meta()["role"], any("reader"))
				rt := defgotest.NewMockTransport(defgotest.TextResponse(204, ""))
				if _, err := op.Do(t.Context(), rt.NewClient(), no{}); err != nil {
					t.Fatal(err)
				}
				req, _ := rt.Last()
				requireEqual(t, req.Method, tc.method)
			}
			_, err = tc.try("bad", "/{id}")
			requireError(t, err, "missing path")
			checkPanic(t, func() { tc.must("bad", "/{id}") })
			checkPanic(t, func() { tc.short("bad", "/{id}") })
		})
	}
	op, err := TryDefine[no, no, no]("custom", "options", "/")
	if err != nil {
		t.Fatal(err)
	}
	requireEqual(t, op.Method(), "OPTIONS")
	requireEqual(t, MustDefine[no, no, no]("custom", "put", "/").Method(), "PUT")
	requireEqual(t, Define[no, no, no]("custom", "patch", "/").Method(), "PATCH")
	for _, method := range []string{"", " ", " GET", "GET ", "G\nET", "G:ET"} {
		checkBad[no](t, "/", method, "invalid HTTP method")
	}
	checkPanic(t, func() { MustDefine[no, no, no]("bad", "", "/") })
	checkPanic(t, func() { Define[no, no, no]("bad", "GET", "/{id}") })
}

func TestDescribe(t *testing.T) {
	type input struct {
		PathFields
		*QueryFields
		Token   string  `header:"x-token,omitzero"`
		Session *string `cookie:"session,omitzero"`
		JSONFields
		Hidden string `defgo:"-"`
		Ignore string `json:"-"`
		_      [0]func()
		mu     sync.Mutex
	}
	for _, path := range []string{"/{id}", "/:id", "/{id}/:id/{id}"} {
		m, err := Describe[*input](path)
		if err != nil {
			t.Fatal(err)
		}
		requireEqual(t, m.Path, path)
		requireEqual(t, m.InputType, reflect.TypeFor[*input]())
		want := []ParamMeta{
			{Location: ParamPath, Name: "id", FieldName: "ID", FieldPath: []int{0, 0}, Type: reflect.TypeFor[string](), Required: true},
			{Location: ParamQuery, Name: "q", FieldName: "Query", FieldPath: []int{1, 0}, Type: reflect.TypeFor[string](), OmitZero: true},
			{Location: ParamHeader, Name: "X-Token", FieldName: "Token", FieldPath: []int{2}, Type: reflect.TypeFor[string](), OmitZero: true},
			{Location: ParamCookie, Name: "session", FieldName: "Session", FieldPath: []int{3}, Type: reflect.TypeFor[*string](), OmitZero: true},
		}
		requireEqual(t, m.Params, want)
		if m.Body.Kind != BodyJSON || !m.Body.Projected || m.Body.Type.Field(0).Name != "Title" {
			t.Fatalf("body = %+v", m.Body)
		}
		m.Params[0].FieldPath[0] = 99
		m.Params[0].Name = "changed"
		again, err := Describe[*input](path)
		if err != nil {
			t.Fatal(err)
		}
		requireEqual(t, again.Params, want)
	}
	type body struct {
		B *string `body:"json,omitzero"`
	}
	m, err := Describe[body]("/")
	if err != nil {
		t.Fatal(err)
	}
	requireEqual(t, m.Body, BodyMeta{Kind: BodyJSON, Type: reflect.TypeFor[*string](), FieldName: "B", OmitZero: true})
	m, err = Describe[no]("/")
	if err != nil {
		t.Fatal(err)
	}
	requireEqual(t, m.Body.Kind, BodyNone)
	_, err = Describe[int]("/")
	requireError(t, err, "input must")
}

func TestCompileFailures(t *testing.T) {
	checkBad[int](t, "/", "GET", "input must")
	checkBad[*int](t, "/", "GET", "input must")
	checkBad[**no](t, "/", "GET", "input must")
	checkBad[any](t, "/", "GET", "input must")
	checkBad[no](t, "/{", "GET", "invalid path")
	checkBad[no](t, "/{id}", "GET", "missing path")
	checkBad[PathFields](t, "/", "GET", "orphan path")
	checkBad[struct {
		A string `path:"id"`
		B string `path:"id"`
	}](t, "/{id}", "GET", "duplicate path")
	checkBad[struct {
		A string `query:"q"`
		B string `query:"q"`
	}](t, "/", "GET", "duplicate query")
	checkBad[struct {
		A string `header:"x-h"`
		B string `header:"X-H"`
	}](t, "/", "GET", "duplicate header")
	checkBad[struct {
		A string `cookie:"c"`
		B string `cookie:"c"`
	}](t, "/", "GET", "duplicate cookie")
	checkBad[struct {
		A string `body:"raw"`
		B string `body:"raw"`
	}](t, "/", "POST", "duplicate body")
	checkBad[struct {
		A string `body:"raw"`
		B string `body:"json"`
	}](t, "/", "POST", "at most one body")
	// Build deliberately invalid JSON tags dynamically so go vet can still check this test file.
	duplicateJSON := reflect.StructOf([]reflect.StructField{
		{Name: "A", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(`json:"a"`)},
		{Name: "B", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(`json:"a"`)},
	})
	_, err := compileType(duplicateJSON, "/", "POST")
	requireError(t, err, "duplicate json")
	checkBad[struct {
		a string `query:"a"`
	}](t, "/", "GET", "unexported bound")
	checkBad[struct{ hiddenBound }](t, "/{id}", "GET", "unexported bound")
	checkBad[struct{ *hiddenNested }](t, "/{id}", "GET", "unexported bound")
	checkBad[struct{ A int }](t, "/", "GET", "unbound exported")
	checkBad[struct {
		A int `path:"id" query:"q"`
	}](t, "/{id}", "GET", "conflicting")
	checkBad[struct {
		A int `query:"a" json:"a"`
	}](t, "/", "POST", "conflicting")
	checkBad[struct {
		A int `body:"json" header:"A"`
	}](t, "/", "POST", "conflicting")
	checkBad[struct {
		A string `body:"json"`
		B string `json:"b"`
	}](t, "/", "POST", "cannot coexist")
	checkBad[struct {
		A string `json:"a"`
		B string `body:"raw"`
	}](t, "/", "POST", "at most one body")
	checkBad[struct {
		A string `body:"json"`
	}](t, "/", "GET", "cannot have a body")
	checkBad[struct {
		A string `body:"raw"`
	}](t, "/", "HEAD", "cannot have a body")
	checkBad[JSONFields](t, "/", "GET", "cannot have a body")
	checkBad[JSONFields](t, "/", "HEAD", "cannot have a body")
	checkBad[struct {
		A string `path:""`
	}](t, "/", "GET", "empty path")
	checkBad[struct {
		A string `path:"id,omitzero"`
	}](t, "/{id}", "GET", "invalid path tag options")
	checkBad[struct {
		A string `query:""`
	}](t, "/", "GET", "empty query")
	checkBad[struct {
		A string `header:""`
	}](t, "/", "GET", "empty header")
	checkBad[struct {
		A string `cookie:""`
	}](t, "/", "GET", "empty cookie")
	checkBad[struct {
		A string `body:""`
	}](t, "/", "POST", "empty body")
	checkBad[struct {
		A string `query:"a,nope"`
	}](t, "/", "GET", "invalid query tag options")
	checkBad[struct {
		A string `header:"A,omitzero,omitzero"`
	}](t, "/", "GET", "invalid header tag options")
	checkBad[struct {
		A string `cookie:"a,"`
	}](t, "/", "GET", "invalid cookie tag options")
	checkBad[struct {
		A string `body:"json,other"`
	}](t, "/", "POST", "invalid body tag options")
	for _, tc := range []struct{ prefix, kind string }{
		{"", "date"},
		{"x", "date"},
		{"x,string", "iso"},
		{"", "x"},
	} {
		typ := reflect.StructOf([]reflect.StructField{
			{Name: "A", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(fmt.Sprintf("json:%q", tc.prefix+","+"format:"+tc.kind))},
		})
		_, err := compileType(typ, "/", "POST")
		requireError(t, err, "invalid json tag options")
		outerTyp := reflect.StructOf([]reflect.StructField{
			{Name: "Body", Type: typ, Tag: reflect.StructTag(`body:"json"`)},
		})
		_, err = compileType(outerTyp, "/", "POST")
		requireError(t, err, "forbidden JSON format")
	}
	checkBad[struct {
		A string `header:"Bad Name"`
	}](t, "/", "GET", "invalid header name")
	checkBad[struct {
		A string `cookie:"bad=value"`
	}](t, "/", "GET", "invalid cookie name")
	checkBad[struct {
		A []string `path:"id"`
	}](t, "/{id}", "GET", "unsupported parameter")
	checkBad[struct {
		A map[string]int `query:"a"`
	}](t, "/", "GET", "unsupported parameter")
	checkBad[struct {
		A func() `header:"A"`
	}](t, "/", "GET", "unsupported parameter")
	checkBad[struct {
		A []int `cookie:"a"`
	}](t, "/", "GET", "unsupported parameter")
	checkBad[struct {
		A *chan int `query:"a"`
	}](t, "/", "GET", "unsupported parameter")
	checkBad[struct {
		A defgo.Patch[chan int] `query:"a"`
	}](t, "/", "GET", "unsupported parameter")
	checkBad[struct {
		A []map[string]int `query:"a"`
	}](t, "/", "GET", "unsupported parameter")
	checkBad[struct {
		A string `body:"other"`
	}](t, "/", "POST", "invalid body mode")
	checkBad[struct {
		A int `body:"raw"`
	}](t, "/", "POST", "unsupported raw body")
	checkBad[struct {
		A *int `body:"raw"`
	}](t, "/", "POST", "unsupported raw body")
	checkBad[struct {
		A string `body:"stream"`
	}](t, "/", "POST", "invalid stream body")
	checkBad[struct {
		A string `body:"multipart"`
	}](t, "/", "POST", "invalid multipart body")
	checkBad[struct {
		A defgo.StreamBody `body:"json"`
	}](t, "/", "POST", "invalid JSON body")
	checkBad[struct {
		A defgo.MultipartBody `json:"a"`
	}](t, "/", "POST", "invalid JSON body")
	checkBad[struct {
		A chan int `body:"json"`
	}](t, "/", "POST", "unsupported JSON type")
	checkBad[struct {
		A func() `json:"a"`
	}](t, "/", "POST", "unsupported JSON type")
	checkBad[struct {
		A unsafe.Pointer `json:"a"`
	}](t, "/", "POST", "unsupported JSON type")
	checkBad[struct {
		A complex128 `body:"json"`
	}](t, "/", "POST", "unsupported JSON type")
	checkBad[struct {
		A struct{ Bad chan int } `body:"json"`
	}](t, "/", "POST", "unsupported JSON type")
	checkBad[Recursive](t, "/", "GET", "recursive embedded")
	checkBad[struct {
		P RecursivePointer `query:"p"`
	}](t, "/", "GET", "unsupported recursive parameter")
	checkBad[struct {
		P RecursivePointer `body:"raw"`
	}](t, "/", "POST", "unsupported recursive body pointer")
	type One struct {
		Same int `json:"one"`
	}
	type Two struct {
		Same int `json:"two"`
	}
	checkBad[struct {
		One
		Two
	}](t, "/", "POST", "duplicate projected field")
	for _, s := range []string{"", "a:b", "a b", "a\x00b", "a\x7fb", "a=b", "a;b", "a,b", "é"} {
		if validToken(s) {
			t.Errorf("validToken(%q) = true", s)
		}
	}
}

func TestParameters(t *testing.T) {
	type input struct {
		PathFields
		*QueryFields
		Alias   WrappedID           `query:"alias" json:"-"`
		Bool    bool                `query:"bool"`
		Int     int64               `query:"int"`
		Uint    uint64              `query:"uint"`
		Float32 float32             `query:"f32"`
		Float64 float64             `query:"f64"`
		Omit    int                 `query:"omit,omitzero"`
		Empty   []int               `query:"empty,omitzero"`
		List    []int               `query:"list"`
		Ptr     *string             `query:"ptr,omitzero"`
		Nil     *int                `query:"nil"`
		Patch   defgo.Patch[int]    `query:"patch,omitzero"`
		Unset   defgo.Patch[string] `query:"unset"`
		Time    time.Time           `query:"time"`
		Addr    netip.Addr          `query:"addr"`
		UUID    uuid.UUID           `query:"uuid"`
		Text    pointerText         `query:"text"`
		Header  []string            `header:"x-values"`
		Cookie  string              `cookie:"first"`
		Other   string              `cookie:"second"`
	}
	now := time.Date(2026, 12, 2, 3, 4, 5, 0, time.UTC)
	id := uuid.New()
	in := input{PathFields: PathFields{ID: "a/b"}, QueryFields: &QueryFields{Query: "search"}, Alias: "alias", Bool: true, Int: -12, Uint: 42, Float32: 1.25, Float64: 1.23456789, Empty: []int{}, List: []int{1, 2}, Ptr: new(""), Patch: defgo.PatchValue(0), Time: now, Addr: netip.MustParseAddr("192.0.2.1"), UUID: id, Text: 7, Header: []string{"one", "two"}, Cookie: "one", Other: "two"}
	rt := defgotest.NewMockTransport(defgotest.TextResponse(204, ""))
	for _, path := range []string{"/{id}", "/:id", "/{id}/:id"} {
		op := GET[*input, no, no]("params", path)
		if _, err := op.Do(t.Context(), rt.NewClient(), &in); err != nil {
			t.Fatal(err)
		}
		req, _ := rt.Last()
		wantPath := "/a%2Fb"
		if strings.Count(path, "id") == 2 {
			wantPath += "/a%2Fb"
		}
		requireEqual(t, req.URL.EscapedPath(), wantPath)
		requireEqual(t, req.Query, url.Values{"q": {"search"}, "alias": {"alias"}, "bool": {"true"}, "int": {"-12"}, "uint": {"42"}, "f32": {"1.25"}, "f64": {"1.23456789"}, "list": {"1", "2"}, "ptr": {""}, "patch": {"0"}, "time": {now.Format(time.RFC3339)}, "addr": {"192.0.2.1"}, "uuid": {id.String()}, "text": {"p7"}})
		requireEqual(t, req.Headers.Values("X-Values"), []string{"one", "two"})
		cookies := (&http.Request{Header: req.Headers}).Cookies()
		if len(cookies) != 2 || cookies[0].Name != "first" || cookies[0].Value != "one" || cookies[1].Name != "second" || cookies[1].Value != "two" {
			t.Fatalf("cookies = %#v", cookies)
		}
	}
	type ignored struct {
		hiddenPlain
		QueryFields
		Ignore PathFields `json:"-"`
		Skip   PathFields `defgo:"-"`
	}
	p := build(t, "/", "GET", ignored{})
	requireEqual(t, len(p.Query), 0)
}

func runtimeError[In any](t *testing.T, path string, in In, want string) {
	t.Helper()
	op := POST[In, no, no]("bad", path)
	rt := defgotest.NewMockTransport(defgotest.TextResponse(204, ""))
	_, err := op.Do(t.Context(), rt.NewClient(), in)
	requireError(t, err, want)
	requireEqual(t, rt.Count(), 0)
}

func TestRuntimeFailuresAndOmission(t *testing.T) {
	runtimeError(t, "/{id}", (*PathFields)(nil), "nil input")
	runtimeError(t, "/{id}", struct{ *PathFields }{}, "missing required path")
	runtimeError(t, "/{id}", struct {
		ID *string `path:"id"`
	}{}, "missing required path")
	runtimeError(t, "/{id}", struct {
		ID defgo.Patch[string] `path:"id"`
	}{}, "missing required path")
	runtimeError(t, "/", struct {
		Q defgo.Patch[int] `query:"q"`
	}{defgo.PatchNull[int]()}, "null Patch")
	runtimeError(t, "/", struct {
		Q []defgo.Patch[int] `query:"q"`
	}{[]defgo.Patch[int]{defgo.PatchNull[int]()}}, "null Patch")
	runtimeError(t, "/", struct {
		Q brokenText `query:"q"`
	}{}, "text failed")
	for _, v := range []string{"a\r", "\n", "\x00", "\x1f", "\x7f", "\u0085"} {
		runtimeError(t, "/", struct {
			Cookie string `cookie:"c"`
		}{v}, "control character")
	}
	runtimeError(t, "/", struct {
		B string `body:"json"`
	}{string([]byte{255})}, "UTF-8")
	runtimeError(t, "/", (*struct {
		Q string `query:"q"`
	})(nil), "nil input")
	runtimeError(t, "/", (*struct {
		B string `body:"raw"`
	})(nil), "nil input")
	runtimeError(t, "/", (*struct {
		Title string `json:"title"`
	})(nil), "nil input")
}

func TestNilOptionalInputs(t *testing.T) {
	p := build(t, "/", "POST", (*JSONFields)(nil))
	if p.Body != nil {
		t.Fatal("nil input should omit projection")
	}
	p = build(t, "/", "GET", (*QueryFields)(nil))
	requireEqual(t, len(p.Query), 0)
	p = build(t, "/", "GET", (*no)(nil))
	requireEqual(t, len(p.Path), 0)
	p = build(t, "/", "GET", struct{ *QueryFields }{})
	requireEqual(t, len(p.Query), 0)
	type BodyFields struct {
		B string `body:"json"`
	}
	p = build(t, "/", "POST", struct{ *BodyFields }{})
	if p.Body != nil {
		t.Fatal("nil embedded body should be omitted")
	}
	p = build(t, "/", "POST", struct {
		B string `body:"json,omitzero"`
	}{})
	if p.Body != nil {
		t.Fatal("zero body should be omitted")
	}
	p = build(t, "/", "POST", struct {
		B *string `body:"json"`
	}{})
	if p.Body != nil {
		t.Fatal("nil body pointer should be omitted")
	}
	p = build(t, "/", "GET", struct {
		Q []*int            `query:"q"`
		P *defgo.Patch[int] `query:"p"`
	}{Q: []*int{nil, new(3)}, P: new(defgo.PatchValue(4))})
	requireEqual(t, p.Query, url.Values{"q": {"3"}, "p": {"4"}})
	p = build(t, "/", "GET", struct {
		P defgo.Patch[pointerText] `query:"p"`
	}{defgo.PatchValue(pointerText(2))})
	requireEqual(t, p.Query.Get("p"), "p2")
}

func checkJSONBody[T any](t *testing.T, value T, want string) {
	t.Helper()
	type input struct {
		Body T `body:"json"`
	}
	req := record(t, "/", input{value})
	requireEqual(t, string(req.Body), want)
	requireEqual(t, req.Headers.Get("Content-Type"), "application/json")
}
func checkRawBody[T any](t *testing.T, value T, want, contentType string) {
	t.Helper()
	type input struct {
		Body T `body:"raw"`
	}
	req := record(t, "/", input{value})
	requireEqual(t, string(req.Body), want)
	requireEqual(t, req.Headers.Get("Content-Type"), contentType)
}
func TestBodies(t *testing.T) {
	checkJSONBody(t, "hello", `"hello"`)
	checkJSONBody(t, new("hello"), `"hello"`)
	checkJSONBody(t, defgo.Text("text"), `"text"`)
	checkJSONBody(t, []byte("bytes"), `"Ynl0ZXM="`)
	checkJSONBody(t, defgo.Bytes("bytes"), `"Ynl0ZXM="`)
	checkJSONBody(t, url.Values{"k": {"v"}}, `{"k":["v"]}`)
	type body struct {
		Name     string `json:"name"`
		Omit     func() `json:"-"`
		internal int
	}
	checkJSONBody(t, body{Name: "Ada"}, `{"name":"Ada"}`)
	checkJSONBody(t, new(body{Name: "Ada"}), `{"name":"Ada"}`)
	checkJSONBody(t, map[string][]int{"k": {1, 2}}, `{"k":[1,2]}`)
	checkJSONBody(t, [2]int{1, 2}, `[1,2]`)
	checkJSONBody(t, struct{ A, B int }{1, 2}, `{"A":1,"B":2}`)
	type recursiveJSON struct {
		Next *recursiveJSON `json:"next,omitzero"`
	}
	checkJSONBody(t, recursiveJSON{}, `{}`)
	checkJSONBody(t, defgo.PatchValue(1), `1`)
	textCT, bytesCT, formCT := "text/plain; charset=utf-8", "application/octet-stream", "application/x-www-form-urlencoded"
	checkRawBody(t, "text", "text", textCT)
	checkRawBody(t, new("text"), "text", textCT)
	checkRawBody(t, defgo.Text("text"), "text", textCT)
	checkRawBody(t, new(defgo.Text("text")), "text", textCT)
	checkRawBody(t, []byte("bytes"), "bytes", bytesCT)
	checkRawBody(t, new([]byte("bytes")), "bytes", bytesCT)
	checkRawBody(t, defgo.Bytes("bytes"), "bytes", bytesCT)
	checkRawBody(t, new(defgo.Bytes("bytes")), "bytes", bytesCT)
	checkRawBody(t, url.Values{"k": {"v"}}, "k=v", formCT)
	checkRawBody(t, new(url.Values{"k": {"v"}}), "k=v", formCT)
	for _, ptr := range []bool{false, true} {
		stream := defgo.StreamBody{Reader: io.NopCloser(strings.NewReader("stream")), ContentType: "text/custom", ContentLength: 6}
		var req defgotest.RecordedRequest
		if ptr {
			req = record(t, "/", struct {
				B *defgo.StreamBody `body:"stream"`
			}{&stream})
		} else {
			req = record(t, "/", struct {
				B defgo.StreamBody `body:"stream"`
			}{stream})
		}
		requireEqual(t, string(req.Body), "stream")
		requireEqual(t, req.Headers.Get("Content-Type"), "text/custom")
		part := defgo.MultipartBody{Build: func(w *multipart.Writer) error { return w.WriteField("field", "value") }}
		if ptr {
			req = record(t, "/", struct {
				B *defgo.MultipartBody `body:"multipart"`
			}{&part})
		} else {
			req = record(t, "/", struct {
				B defgo.MultipartBody `body:"multipart"`
			}{part})
		}
		media, params, err := mime.ParseMediaType(req.Headers.Get("Content-Type"))
		if err != nil {
			t.Fatal(err)
		}
		requireEqual(t, media, "multipart/form-data")
		reader := multipart.NewReader(bytes.NewReader(req.Body), params["boundary"])
		partReader, err := reader.NextPart()
		if err != nil {
			t.Fatal(err)
		}
		requireEqual(t, partReader.FormName(), "field")
		var buf bytes.Buffer
		if _, err := io.Copy(&buf, io.LimitReader(partReader, 1024)); err != nil {
			t.Fatal(err)
		}
		requireEqual(t, buf.String(), "value")
		if _, err := reader.NextPart(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected multipart EOF, got %v", err)
		}
	}
}

func TestProjection(t *testing.T) {
	type input struct {
		PathFields
		*JSONFields
		Count   defgo.Patch[int] `json:"count,omitzero"`
		Name    *string          `json:"name,omitzero"`
		Default string           `json:",omitzero"`
		Secret  string           `query:"secret" json:"-"`
	}
	in := input{PathFields: PathFields{ID: "1"}, JSONFields: &JSONFields{Title: "title"}, Count: defgo.PatchNull[int](), Name: new(""), Default: "value", Secret: "query-only"}
	req := record(t, "/{id}", in)
	requireEqual(t, string(req.Body), `{"title":"title","count":null,"name":"","Default":"value"}`)
	requireEqual(t, req.Query.Get("secret"), "query-only")
	req = record(t, "/{id}", input{PathFields: PathFields{ID: "1"}})
	requireEqual(t, string(req.Body), `{}`)
	in.Count = defgo.PatchValue(5)
	req = record(t, "/{id}", &in, defgo.WithJSONOptions(jsonv2.StringifyNumbers(true)))
	requireEqual(t, string(req.Body), `{"title":"title","count":"5","name":"","Default":"value"}`)
	type Nested struct {
		Field string `json:"field"`
	}
	req = record(t, "/", struct {
		Nested `json:"nested"`
	}{Nested{Field: "x"}})
	requireEqual(t, string(req.Body), `{"nested":{"field":"x"}}`)
	p := build(t, "/", "POST", struct {
		Nested `body:"json"`
	}{Nested{Field: "x"}})
	requireEqual(t, p.Body, any(Nested{Field: "x"}))
	// The projected type, not raw bytes, reaches the client's JSON encoder.
	p = build(t, "/", "POST", JSONFields{})
	if _, ok := p.Body.(jsontext.Value); ok {
		t.Fatal("projection must retain its struct type")
	}
}

func TestProjectionJSONOptions(t *testing.T) {
	type input struct {
		ID      int64    `json:"id,string"`
		Amount  int64    `json:"amount,omitzero,string"`
		Default uint64   `json:",string"`
		Tags    []string `json:"tags,omitempty"`
	}
	in := input{ID: 9007199254740993, Amount: 9007199254740993, Default: 18446744073709551615, Tags: []string{"one"}}
	req := record(t, "/", in)
	requireEqual(t, string(req.Body), `{"id":"9007199254740993","amount":"9007199254740993","Default":"18446744073709551615","tags":["one"]}`)
	var decoded input
	if err := jsonv2.Unmarshal(req.Body, &decoded); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, decoded, in)
	req = record(t, "/", input{Tags: []string{}})
	requireEqual(t, string(req.Body), `{"id":"0","Default":"0"}`)
	runtimeError(t, "/", (*struct {
		ID int64 `json:"id,string"`
	})(nil), "nil input with non-optional fields")
	p := build(t, "/", "POST", (*struct {
		Amount int64    `json:"amount,omitzero,string"`
		Tags   []string `json:"tags,omitempty"`
	})(nil))
	requireEqual(t, p.Body, any(nil))

	for _, tag := range []string{"x,string", "x,nocase", ",inline", ",unknown", "-,", "x,", "x,,string"} {
		t.Run(tag, func(t *testing.T) {
			typ := reflect.StructOf([]reflect.StructField{{Name: "X", Type: reflect.TypeFor[map[string]int](), Tag: reflect.StructTag(fmt.Sprintf("json:%q", tag))}})
			c, err := compileType(typ, "/", "POST")
			if err != nil {
				t.Fatal(err)
			}
			requireEqual(t, c.meta.Body.Type.Field(0).Tag.Get("json"), tag)
			_, err = c.build(reflect.Zero(reflect.PointerTo(typ)))
			requireError(t, err, "nil input with non-optional fields")
		})
	}
}

func TestSSEConstructors(t *testing.T) {
	mux := sse.NewEventMux[string]().OnText("", func(s string) string { return s })
	type op = sse.EventStreamOp[no, string, no]
	tests := []struct {
		method      string
		try         func(string, string, *sse.EventMux[string], ...Option) (*op, error)
		must, short func(string, string, *sse.EventMux[string], ...Option) *op
	}{
		{"GET", TrySSEGet[no, string, no], MustSSEGet[no, string, no], SSEGet[no, string, no]},
		{"POST", TrySSEPost[no, string, no], MustSSEPost[no, string, no], SSEPost[no, string, no]},
	}
	for _, tc := range tests {
		t.Run(tc.method, func(t *testing.T) {
			first, err := tc.try("events", "/", mux, WithMeta(map[string]any{"a": 1}), WithSSEMaxBufferSize(1024))
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range []*op{first, tc.must("events", "/", mux), tc.short("events", "/", mux)} {
				requireEqual(t, op.Method(), tc.method)
				requireEqual(t, op.Name(), "events")
				requireEqual(t, op.Path(), "/")
				stream, err := op.Open(t.Context(), defgotest.NewClient(defgotest.SSEResponse(defgotest.SSEFrame{Data: "hello"})), no{})
				if err != nil {
					t.Fatal(err)
				}
				var seq iter.Seq2[string, error] = stream.Events()
				var got []string
				for value, err := range seq {
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, value)
				}
				requireEqual(t, got, []string{"hello"})
			}
			requireEqual(t, first.Meta()["a"], any(1))
			_, err = tc.try("bad", "/", nil)
			requireError(t, err, "nil EventMux")
			_, err = tc.try("bad", "/{id}", mux)
			requireError(t, err, "missing path")
			checkPanic(t, func() { tc.must("bad", "/", nil) })
			checkPanic(t, func() { tc.short("bad", "/{id}", mux) })
		})
	}
}

func TestSSEEndToEnd(t *testing.T) {
	mux := sse.NewEventMux[int]().OnJSON[int]("", func(n int) int { return n })
	rt := defgotest.NewMockTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			defer r.Body.Close()
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: 1\n\ndata: 2\n\n"))}, nil
	}))
	get := SSEGet[struct {
		PathFields
		QueryFields
	}, int, no]("get", "/{id}", mux)
	post := SSEPost[struct {
		PathFields
		JSONFields
	}, int, no]("post", "/:id", mux)
	a, err := get.Open(t.Context(), rt.NewClient(), struct {
		PathFields
		QueryFields
	}{PathFields: PathFields{ID: "a"}, QueryFields: QueryFields{Query: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := post.Open(t.Context(), rt.NewClient(), struct {
		PathFields
		JSONFields
	}{PathFields: PathFields{ID: "a"}, JSONFields: JSONFields{Title: "title"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, stream := range []*sse.Stream[int]{a, b} {
		var values []int
		for v, err := range stream.Events() {
			if err != nil {
				t.Fatal(err)
			}
			values = append(values, v)
		}
		requireEqual(t, values, []int{1, 2})
	}
	requests := rt.Requests()
	requireEqual(t, requests[0].Method, "GET")
	requireEqual(t, requests[0].Query.Get("q"), "b")
	requireEqual(t, requests[1].Method, "POST")
	requireEqual(t, string(requests[1].Body), `{"title":"title"}`)
	small := SSEGet[no, int, no]("small", "/", mux, WithSSEMaxBufferSize(4))
	stream, err := small.Open(t.Context(), rt.NewClient(), no{})
	if err != nil {
		t.Fatal(err)
	}
	var failure error
	for _, err := range stream.Events() {
		failure = err
	}
	if defgo.CodeOf(failure) != defgo.FaultCapBufferExceeded {
		t.Fatalf("buffer limit not applied: %v", failure)
	}
}

func TestConcurrentBuilders(t *testing.T) {
	type input struct {
		PathFields
		JSONFields
		N int `query:"n"`
	}
	op := POST[input, no, no]("concurrent", "/{id}")
	rt := defgotest.NewMockTransport(defgotest.TextResponse(204, ""))
	client := rt.NewClient()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			_, err := op.Do(t.Context(), client, input{PathFields: PathFields{ID: fmt.Sprint(i)}, JSONFields: JSONFields{Title: "title"}, N: i})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	requireEqual(t, rt.Count(), 16)
	var ids []string
	for _, r := range rt.Requests() {
		ids = append(ids, r.Path)
	}
	slices.Sort(ids)
	requireEqual(t, len(slices.Compact(ids)), 16)
}

func BenchmarkBindGET(b *testing.B) {
	type input struct {
		ID    string   `path:"id"`
		Limit int      `query:"limit,omitzero"`
		Tags  []string `query:"tag"`
	}
	in := input{ID: "42", Limit: 20, Tags: []string{"one", "two"}}
	b.Run("builder", func(b *testing.B) {
		c, err := compileContract[input]("/{id}", "GET")
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			p, err := c.build(in)
			if err != nil || p.Path["id"] != "42" {
				b.Fatalf("build: %v", err)
			}
		}
	})
	b.Run("request", func(b *testing.B) {
		op := GET[input, no, no]("benchmark", "/{id}")
		client := defgotest.NewClient(defgotest.TextResponse(204, ""))
		ctx := context.Background()
		b.ReportAllocs()
		for b.Loop() {
			if _, err := op.Do(ctx, client, in); err != nil {
				b.Fatal(err)
			}
		}
	})
}
