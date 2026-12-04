package wire

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

type testStream struct{ Name string }
type testMultipart struct{ Name string }
type testBuiltMultipart struct {
	Build func(*multipart.Writer) error
}

var testBodies = BodyTypes{
	Stream:    reflect.TypeFor[testStream](),
	Multipart: reflect.TypeFor[testMultipart](),
	MakeMultipart: func(build func(*multipart.Writer) error) any {
		return testBuiltMultipart{Build: build}
	},
}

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
type RecursiveParam *RecursiveParam
type WrappedID string
type pointerText int

func (p *pointerText) MarshalText() ([]byte, error) {
	return fmt.Appendf(nil, "p%d", *p), nil
}

type brokenText struct{}

func (brokenText) MarshalText() ([]byte, error) {
	return nil, errors.New("text failed")
}

func requireErr(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want %q", err, want)
	}
}

func requireEq[T any](t *testing.T, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func checkBad[In any](t *testing.T, path, method, want string) {
	t.Helper()
	_, _, err := Compile[In](path, method, testBodies)
	requireErr(t, err, want)
}

func compileAndBuild[In any](t *testing.T, path, method string, in In) Placement {
	t.Helper()
	build, _, err := Compile[In](path, method, testBodies)
	if err != nil {
		t.Fatal(err)
	}
	p, err := build(in)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func buildError[In any](t *testing.T, path, method string, in In, want string) {
	t.Helper()
	build, _, err := Compile[In](path, method, testBodies)
	if err != nil {
		t.Fatal(err)
	}
	_, err = build(in)
	requireErr(t, err, want)
}

func TestCompileFailures(t *testing.T) {
	checkBad[int](t, "/", "GET", "input must")
	checkBad[*int](t, "/", "GET", "input must")
	checkBad[**struct{}](t, "/", "GET", "input must")
	checkBad[any](t, "/", "GET", "input must")
	checkBad[struct{}](t, "/{", "GET", "invalid path")
	checkBad[struct{}](t, "/{id}", "GET", "missing path")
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

	duplicateJSON := reflect.StructOf([]reflect.StructField{
		{Name: "A", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(`json:"a"`)},
		{Name: "B", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(`json:"a"`)},
	})
	_, err := compileType(duplicateJSON, "/", "POST", testBodies)
	requireErr(t, err, "duplicate json")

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
	checkBad[struct {
		A string `body:"json"`
	}](t, "/", "WS", "cannot have a body")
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
		_, err := compileType(typ, "/", "POST", testBodies)
		requireErr(t, err, "invalid json tag options")
		outerTyp := reflect.StructOf([]reflect.StructField{
			{Name: "Body", Type: typ, Tag: reflect.StructTag(`body:"json"`)},
		})
		_, err = compileType(outerTyp, "/", "POST", testBodies)
		requireErr(t, err, "forbidden JSON format")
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
		A testStream `body:"json"`
	}](t, "/", "POST", "invalid JSON body")
	checkBad[struct {
		A testMultipart `json:"a"`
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
		P RecursiveParam `query:"p"`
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
		if ValidToken(s) {
			t.Errorf("ValidToken(%q) = true", s)
		}
	}
}

func TestParametersAndOmission(t *testing.T) {
	type input struct {
		PathFields
		*QueryFields
		Alias   WrappedID      `query:"alias" json:"-"`
		Bool    bool           `query:"bool"`
		Int     int64          `query:"int"`
		Uint    uint64         `query:"uint"`
		Float32 float32        `query:"f32"`
		Float64 float64        `query:"f64"`
		Omit    int            `query:"omit,omitzero"`
		Empty   []int          `query:"empty,omitzero"`
		List    []int          `query:"list"`
		Ptr     *string        `query:"ptr,omitzero"`
		Nil     *int           `query:"nil"`
		Addr    netip.Addr     `query:"addr"`
		Text    pointerText    `query:"text"`
		Header  []string       `header:"x-values"`
		Cookie  string         `cookie:"first"`
		Other   string         `cookie:"second"`
		Texts   []*pointerText `query:"texts"`
	}
	pt1, pt2 := pointerText(1), pointerText(2)
	in := input{
		PathFields:  PathFields{ID: "a/b"},
		QueryFields: &QueryFields{Query: "search"},
		Alias:       "alias",
		Bool:        true,
		Int:         -12,
		Uint:        42,
		Float32:     1.25,
		Float64:     1.23456789,
		Empty:       []int{},
		List:        []int{1, 2},
		Ptr:         new(""),
		Addr:        netip.MustParseAddr("192.0.2.1"),
		Text:        7,
		Header:      []string{"one", "two"},
		Cookie:      "one",
		Other:       "two",
		Texts:       []*pointerText{&pt1, nil, &pt2},
	}
	p := compileAndBuild(t, "/{id}", "GET", &in)
	requireEq(t, p.Path, "/a%2Fb")
	gotQ, qErr := url.ParseQuery(p.Query)
	if qErr != nil {
		t.Fatal(qErr)
	}
	requireEq(t, gotQ, url.Values{
		"q":     {"search"},
		"alias": {"alias"},
		"bool":  {"true"},
		"int":   {"-12"},
		"uint":  {"42"},
		"f32":   {"1.25"},
		"f64":   {"1.23456789"},
		"list":  {"1", "2"},
		"ptr":   {""},
		"addr":  {"192.0.2.1"},
		"text":  {"p7"},
		"texts": {"p1", "p2"},
	})
	requireEq(t, p.Headers.Values("X-Values"), []string{"one", "two"})
	cookies := (&http.Request{Header: p.Headers}).Cookies()
	if len(cookies) != 2 || cookies[0].Name != "first" || cookies[0].Value != "one" || cookies[1].Name != "second" || cookies[1].Value != "two" {
		t.Fatalf("cookies = %#v", cookies)
	}

	type ignored struct {
		hiddenPlain
		QueryFields
		Ignore PathFields `json:"-"`
		Skip   PathFields `defgo:"-"`
	}
	p = compileAndBuild(t, "/", "GET", ignored{})
	requireEq(t, len(p.Query), 0)
}

func TestRuntimeFailuresAndNilOptionalInputs(t *testing.T) {
	buildError(t, "/{id}", "POST", (*PathFields)(nil), "nil input")
	buildError(t, "/{id}", "POST", struct{ *PathFields }{}, "missing required path")
	buildError(t, "/{id}", "POST", struct {
		ID *string `path:"id"`
	}{}, "missing required path")
	buildError(t, "/", "POST", struct {
		Q brokenText `query:"q"`
	}{}, "text failed")
	buildError(t, "/", "POST", struct {
		Q []brokenText `query:"q"`
	}{[]brokenText{{}}}, "text failed")
	for _, v := range []string{"a\r", "\n", "\x00", "\x1f", "\x7f", "\u0085"} {
		buildError(t, "/", "POST", struct {
			Cookie string `cookie:"c"`
		}{v}, "control character")
	}
	buildError(t, "/", "POST", struct {
		B string `body:"json"`
	}{string([]byte{255})}, "UTF-8")
	buildError(t, "/", "POST", (*struct {
		Q string `query:"q"`
	})(nil), "nil input")
	buildError(t, "/", "POST", (*struct {
		B string `body:"raw"`
	})(nil), "nil input")
	buildError(t, "/", "POST", (*struct {
		Title string `json:"title"`
	})(nil), "nil input")

	p := compileAndBuild(t, "/", "POST", (*JSONFields)(nil))
	if p.Body != nil {
		t.Fatal("nil input should omit projection")
	}
	p = compileAndBuild(t, "/", "GET", (*QueryFields)(nil))
	requireEq(t, len(p.Query), 0)
	p = compileAndBuild(t, "/", "GET", (*struct{})(nil))
	requireEq(t, p.Path, "")
	p = compileAndBuild(t, "/", "GET", struct{ *QueryFields }{})
	requireEq(t, len(p.Query), 0)

	type BodyFields struct {
		B string `body:"json"`
	}
	p = compileAndBuild(t, "/", "POST", struct{ *BodyFields }{})
	if p.Body != nil {
		t.Fatal("nil embedded body should be omitted")
	}
	p = compileAndBuild(t, "/", "POST", struct {
		B string `body:"json,omitzero"`
	}{})
	if p.Body != nil {
		t.Fatal("zero body should be omitted")
	}
	p = compileAndBuild(t, "/", "POST", struct {
		B *string `body:"json"`
	}{})
	if p.Body != nil {
		t.Fatal("nil body pointer should be omitted")
	}
	p = compileAndBuild(t, "/", "GET", struct {
		Q []*int `query:"q"`
	}{[]*int{nil, new(3)}})
	requireEq(t, p.Query, "q=3")
	p = compileAndBuild(t, "/", "POST", struct {
		*JSONFields
	}{})
	b, err := jsonv2.Marshal(p.Body)
	if err != nil || string(b) != "{}" {
		t.Fatalf("body = %s, err = %v", b, err)
	}
}

func TestBodiesAndProjection(t *testing.T) {
	p := compileAndBuild(t, "/", "POST", struct {
		B string `body:"json"`
	}{"hello"})
	if v, ok := p.Body.(jsontext.Value); !ok || string(v) != `"hello"` {
		t.Fatalf("json string body = %#v", p.Body)
	}

	p = compileAndBuild(t, "/", "POST", struct {
		B *string `body:"raw"`
	}{new("raw")})
	requireEq(t, p.Body, any("raw"))

	p = compileAndBuild(t, "/", "POST", struct {
		B *testStream `body:"stream"`
	}{&testStream{Name: "s"}})
	requireEq(t, p.Body, any(testStream{Name: "s"}))

	p = compileAndBuild(t, "/", "POST", struct {
		B testMultipart `body:"multipart"`
	}{testMultipart{Name: "m"}})
	requireEq(t, p.Body, any(testMultipart{Name: "m"}))

	type jsonStruct struct {
		Name     string `json:"name"`
		Omit     func() `json:"-"`
		internal int
	}
	p = compileAndBuild(t, "/", "POST", struct {
		B *jsonStruct `body:"json"`
	}{&jsonStruct{Name: "Ada"}})
	if ptr, ok := p.Body.(*jsonStruct); !ok || ptr.Name != "Ada" {
		t.Fatalf("json struct ptr = %#v", p.Body)
	}

	type recursiveJSON struct {
		Next *recursiveJSON `json:"next,omitzero"`
	}
	p = compileAndBuild(t, "/", "POST", struct {
		B recursiveJSON `body:"json"`
	}{})
	requireEq(t, p.Body, any(&recursiveJSON{}))

	type projectedInput struct {
		PathFields
		*JSONFields
		Count   *int    `json:"count,omitzero"`
		Name    *string `json:"name,omitzero"`
		Default string  `json:",omitzero"`
		Secret  string  `query:"secret" json:"-"`
	}
	p = compileAndBuild(t, "/{id}", "POST", projectedInput{
		PathFields: PathFields{ID: "1"},
		JSONFields: &JSONFields{Title: "title"},
		Count:      new(0),
		Name:       new(""),
		Default:    "value",
		Secret:     "query-only",
	})
	encoded, err := jsonv2.Marshal(p.Body)
	if err != nil {
		t.Fatal(err)
	}
	requireEq(t, string(encoded), `{"title":"title","count":0,"name":"","Default":"value"}`)
	requireEq(t, p.Query, "secret=query-only")

	for _, tag := range []string{"x,string", "x,nocase", ",inline", ",unknown", "-,", "x,", "x,,string"} {
		t.Run(tag, func(t *testing.T) {
			typ := reflect.StructOf([]reflect.StructField{
				{Name: "X", Type: reflect.TypeFor[map[string]int](), Tag: reflect.StructTag(fmt.Sprintf("json:%q", tag))},
			})
			build, err := compileType(typ, "/", "POST", testBodies)
			if err != nil {
				t.Fatal(err)
			}
			p, err := build(reflect.Zero(typ))
			if err != nil {
				t.Fatal(err)
			}
			requireEq(t, reflect.TypeOf(p.Body).Field(0).Tag.Get("json"), tag)
		})
	}
}

type failingMultipartWriter struct {
	failAfter int
	writes    int
}

func (w *failingMultipartWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes > w.failAfter {
		return 0, errors.New("write boom")
	}
	return len(p), nil
}

func TestFormAndMultipartBodies(t *testing.T) {
	// Direct url.Values form body
	p := compileAndBuild(t, "/", "POST", struct {
		B url.Values `body:"form"`
	}{url.Values{"k": {"v"}}})
	requireEq(t, p.Body.(url.Values).Encode(), "k=v")

	// Struct form body with form/json tags, embedded structs, skip, omitzero, slice, inline AdditionalProperties
	type EmbeddedForm struct {
		ID int `form:"id"`
	}
	type RecursiveForm struct {
		*RecursiveForm
	}
	type InlineBad struct {
		X int `json:",embed"`
	}
	type formStruct struct {
		EmbeddedForm
		*QueryFields
		GrantType string            `form:"grant_type"`
		JSONNamed string            `json:"json_named,omitzero"`
		Default   string            `form:",omitzero"`
		Ignored   chan int          `form:"-"`
		DefgoSkip chan int          `defgo:"-"`
		private   chan int          //nolint:unused
		Tags      []string          `json:"tags,omitempty"`
		Extra     map[string]string `json:",embed"`
	}
	p = compileAndBuild(t, "/{id}", "POST", struct {
		ID string     `path:"id"`
		B  formStruct `body:"form"`
	}{
		ID: "7",
		B: formStruct{
			EmbeddedForm: EmbeddedForm{ID: 9},
			GrantType:    "client_credentials",
			Tags:         []string{"a", "b"},
			Extra:        map[string]string{"z": "last", "a": "first"},
		},
	})
	form := p.Body.(url.Values)
	requireEq(t, form.Encode(), "a=first&grant_type=client_credentials&id=9&tags=a&tags=b&z=last")

	// Empty inline map in form struct keeps non-omitzero scalars, skips omitzero
	p = compileAndBuild(t, "/", "POST", struct {
		B formStruct `body:"form"`
	}{})
	requireEq(t, p.Body.(url.Values).Encode(), "grant_type=&id=0")

	p = compileAndBuild(t, "/", "POST", struct {
		B struct {
			Optional string `form:"opt,omitzero"`
		} `body:"form"`
	}{})
	requireEq(t, len(p.Body.(url.Values)), 0)

	// Multipart via map[string]string and map[string][]byte
	p = compileAndBuild(t, "/", "POST", struct {
		B map[string]string `body:"multipart"`
	}{map[string]string{"b": "2", "a": "1"}})
	built := p.Body.(testBuiltMultipart)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := built.Build(mw); err != nil {
		t.Fatal(err)
	}
	_ = mw.Close()
	mr := multipart.NewReader(&buf, mw.Boundary())
	var gotNames []string
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(part)
		gotNames = append(gotNames, part.FormName()+"="+string(data))
	}
	requireEq(t, gotNames, []string{"a=1", "b=2"})

	// Multipart struct with []byte file, scalar, pointer, embedded nil struct, inline map
	type MultipartSub struct {
		Note *string `json:"note,omitzero"`
	}
	type MultipartPayload struct {
		MultipartSub
		Skipped struct {
			Val string `json:"skipped"`
		} `defgo:"-"`
		File  []byte            `json:"file"`
		Ptr   *[]byte           `json:"ptr,omitzero"`
		Count int               `json:"count"`
		Extra map[string]string `json:",embed"`
	}
	note := "hi"
	ptrBytes := []byte("p")
	p = compileAndBuild(t, "/", "POST", struct {
		B MultipartPayload `body:"multipart"`
	}{MultipartPayload{
		MultipartSub: MultipartSub{Note: &note},
		File:         []byte{0, 255},
		Ptr:          &ptrBytes,
		Count:        3,
		Extra:        map[string]string{"zeta": "z"},
	}})
	buf.Reset()
	mw = multipart.NewWriter(&buf)
	if err := p.Body.(testBuiltMultipart).Build(mw); err != nil {
		t.Fatal(err)
	}
	_ = mw.Close()
	if !strings.Contains(buf.String(), "zeta") || !strings.Contains(buf.String(), "filename=\"file\"") {
		t.Fatalf("unexpected multipart output:\n%s", buf.String())
	}

	// Nil pointer inside struct & empty *MultipartSub in anonymous embed
	type NilAnonWithMap struct {
		Extra map[string]string `json:",embed"`
	}
	type NilAnonOuter struct {
		*MultipartSub
		*NilAnonWithMap
		RawNilPtr *string `json:"raw_nil_ptr"`
		File      []byte  `json:"file,omitzero"`
	}
	p = compileAndBuild(t, "/", "POST", struct {
		B NilAnonOuter `body:"multipart"`
	}{})
	buf.Reset()
	mw = multipart.NewWriter(&buf)
	if err := p.Body.(testBuiltMultipart).Build(mw); err != nil {
		t.Fatal(err)
	}
	_ = mw.Close()

	// Compile errors for form and multipart
	checkBad[struct {
		B int `body:"form"`
	}](t, "/", "POST", "unsupported form body")
	checkBad[struct {
		B RecursiveForm `body:"form"`
	}](t, "/", "POST", "recursive embedded struct")
	checkBad[struct {
		B InlineBad `body:"form"`
	}](t, "/", "POST", "string-keyed map")
	checkBad[struct {
		B struct {
			A int `form:"same"`
			B int `form:"same"`
		} `body:"form"`
	}](t, "/", "POST", "duplicate form field")
	checkBad[struct {
		B struct {
			Bad chan int `form:"bad"`
		} `body:"form"`
	}](t, "/", "POST", "unsupported parameter type")
	checkBad[struct {
		B struct {
			Extra map[string]chan int `json:",embed"`
		} `body:"form"`
	}](t, "/", "POST", "unsupported parameter type")

	type RecMultipartPtr *RecMultipartPtr
	checkBad[struct {
		B struct {
			Bad RecMultipartPtr `json:"bad"`
		} `body:"multipart"`
	}](t, "/", "POST", "recursive multipart type")
	checkBad[struct {
		B struct {
			Bad *RecMultipartPtr `json:"bad"`
		} `body:"multipart"`
	}](t, "/", "POST", "recursive multipart type")
	checkBad[struct {
		B RecursiveForm `body:"multipart"`
	}](t, "/", "POST", "recursive embedded struct")
	checkBad[struct {
		B map[string]chan int `body:"multipart"`
	}](t, "/", "POST", "unsupported parameter type")
	type DupMultipartSub struct {
		A int `json:"same"`
	}
	type DupMultipartOuter struct {
		DupMultipartSub
		B int `json:"same"`
	}
	checkBad[struct {
		B DupMultipartOuter `body:"multipart"`
	}](t, "/", "POST", "duplicate multipart field")
	checkBad[struct {
		B struct {
			Bad chan int `json:"bad"`
		} `body:"multipart"`
	}](t, "/", "POST", "unsupported parameter type")
	checkBad[struct {
		B struct {
			Extra map[string]chan int `json:",embed"`
		} `body:"multipart"`
	}](t, "/", "POST", "unsupported parameter type")

	// MakeMultipart == nil rejected for map/struct
	if _, _, err := Compile[struct {
		B map[string]string `body:"multipart"`
	}]("/", "POST", BodyTypes{Multipart: reflect.TypeFor[testMultipart]()}); err == nil || !strings.Contains(err.Error(), "invalid multipart body") {
		t.Fatalf("expected invalid multipart error without MakeMultipart, got %v", err)
	}

	// Runtime errors for form and multipart
	buildError(t, "/", "POST", struct {
		B struct {
			A     string            `form:"a"`
			Extra map[string]string `json:",embed"`
		} `body:"form"`
	}{struct {
		A     string            `form:"a"`
		Extra map[string]string `json:",embed"`
	}{A: "1", Extra: map[string]string{"a": "conflict"}}}, "conflicting form field")
	buildError(t, "/", "POST", struct {
		B struct {
			Bad brokenText `form:"bad"`
		} `body:"form"`
	}{}, "text failed")
	buildError(t, "/", "POST", struct {
		B struct {
			Extra map[string]brokenText `json:",embed"`
		} `body:"form"`
	}{struct {
		Extra map[string]brokenText `json:",embed"`
	}{Extra: map[string]brokenText{"k": {}}}}, "text failed")
	buildError(t, "/", "POST", struct {
		B map[string]brokenText `body:"multipart"`
	}{map[string]brokenText{"k": {}}}, "text failed")
	buildError(t, "/", "POST", struct {
		B struct {
			A     string            `json:"a"`
			Extra map[string]string `json:",embed"`
		} `body:"multipart"`
	}{struct {
		A     string            `json:"a"`
		Extra map[string]string `json:",embed"`
	}{A: "1", Extra: map[string]string{"a": "conflict"}}}, "conflicting multipart field")
	buildError(t, "/", "POST", struct {
		B struct {
			Bad brokenText `json:"bad"`
		} `body:"multipart"`
	}{}, "text failed")

	// Multipart writer error paths inside Build callback
	p = compileAndBuild(t, "/", "POST", struct {
		B struct {
			File []byte `json:"file"`
		} `body:"multipart"`
	}{struct {
		File []byte `json:"file"`
	}{File: []byte("abc")}})
	failFirst := multipart.NewWriter(&failingMultipartWriter{failAfter: 0})
	if err := p.Body.(testBuiltMultipart).Build(failFirst); err == nil {
		t.Fatal("expected CreateFormFile error on failing writer")
	}
	failOnWrite := multipart.NewWriter(&failingMultipartWriter{failAfter: 1})
	if err := p.Body.(testBuiltMultipart).Build(failOnWrite); err == nil {
		t.Fatal("expected part Write error")
	}

	p = compileAndBuild(t, "/", "POST", struct {
		B map[string]string `body:"multipart"`
	}{map[string]string{"k": "v"}})
	failField := multipart.NewWriter(&failingMultipartWriter{failAfter: 0})
	if err := p.Body.(testBuiltMultipart).Build(failField); err == nil {
		t.Fatal("expected WriteField error on failing writer")
	}
}

type OptProjSub struct {
	Opt int `json:"opt,omitzero"`
}

func TestBindCoverageBranches(t *testing.T) {
	fnZero, noop, err := Compile[struct{}]("/", "GET", BodyTypes{})
	if err != nil || !noop {
		t.Fatalf("Compile noop = %v, %v", noop, err)
	}
	if _, err := fnZero(struct{}{}); err != nil {
		t.Fatal(err)
	}
	fnNoopType, err := compileType(reflect.TypeFor[struct{}](), "/", "GET", BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnNoopType(reflect.ValueOf(struct{}{})); err != nil {
		t.Fatal(err)
	}
	type nonAddrIn struct {
		ID string `path:"id"`
	}
	fnNonAddr, err := compileType(reflect.TypeFor[nonAddrIn](), "/{id}", "GET", BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if p, err := fnNonAddr(reflect.ValueOf(nonAddrIn{ID: "7"})); err != nil || p.Path != "/7" {
		t.Fatalf("compileType nonAddr = %+v, %v", p, err)
	}
	fnPtrType, err := compileType(reflect.TypeFor[*nonAddrIn](), "/{id}", "GET", BodyTypes{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnPtrType(reflect.ValueOf((*nonAddrIn)(nil))); err == nil {
		t.Fatal("expected nil ptr input error")
	}
	if p, err := fnPtrType(reflect.ValueOf(&nonAddrIn{ID: "8"})); err != nil || p.Path != "/8" {
		t.Fatalf("compileType ptr = %+v, %v", p, err)
	}

	type optProjIn struct {
		*OptProjSub
		Keep string `json:"keep"`
	}
	p := compileAndBuild(t, "/", "POST", optProjIn{Keep: "ok"})
	b, _ := jsonv2.Marshal(p.Body)
	if string(b) != `{"keep":"ok"}` {
		t.Fatalf("proj body = %s", b)
	}

	// Control character in scalar cookie directly hits applyPlacement error
	buildError(t, "/", "GET", struct {
		C string `cookie:"c"`
	}{"bad\x00"}, "control character")

	// Zero float32 / uint32 omitted scalar, int16 scalar, omitted zero TextMarshaler, nil JSON ptr body
	p = compileAndBuild(t, "/", "POST", struct {
		F float32          `query:"f,omitzero"`
		U uint32           `query:"u,omitzero"`
		S int16            `query:"s"`
		A netip.Addr       `query:"a,omitzero"`
		B *struct{ X int } `body:"json"`
	}{S: -7})
	if p.Query != "s=-7" || p.Body != nil {
		t.Fatalf("unexpected query/body: %+v", p)
	}

	checkBad[struct {
		B map[int]string `body:"multipart"`
	}](t, "/", "POST", "invalid multipart body")

	// Recursive pointer inside multipart type hits multipart errMsg
	type recMP *recMP
	checkBad[struct {
		B map[string]recMP `body:"multipart"`
	}](t, "/", "POST", "recursive multipart")

	// Empty slice omitted with query,omitzero and empty binary []byte omitted with multipart,omitzero
	p = compileAndBuild(t, "/", "POST", struct {
		Tags []string `query:"tags,omitzero"`
		B    struct {
			File []byte `json:"file,omitzero"`
		} `body:"multipart"`
	}{})
	if len(p.Query) != 0 {
		t.Fatalf("expected empty query, got %+v", p.Query)
	}
	mw := multipart.NewWriter(&bytes.Buffer{})
	if err := p.Body.(testBuiltMultipart).Build(mw); err != nil {
		t.Fatal(err)
	}
	_ = mw.Close()

	// Invalid form struct error inside compileBody and error inside evalKV
	checkBad[struct {
		B struct {
			Bad chan int `form:"bad"`
		} `body:"form"`
	}](t, "/", "POST", "unsupported parameter")
	type rawBadStr struct {
		S string `body:"raw"`
	}
	_ = rawBadStr{}
	buildError(t, "/", "POST", struct {
		S string `body:"json"`
	}{string([]byte{0xff})}, "UTF-8")

	// Compile direct fastScalar & eval coverage: repeated slots, >8 segments, query slice + omitted, header single + multi, cookie + control err, %2f rawPath=false, body modes
	type fastIn struct {
		ID  string `path:"id"`
		N   int    `query:"n"`
		I64 int64  `query:"i64,omitzero"`
		Ok  bool   `query:"ok"`
		H   string `header:"X-One"`
	}
	buildFast, _, err := Compile[fastIn]("/a/{id}/b/c/d/e/f/g/{id}", "GET", testBodies)
	if err != nil {
		t.Fatal(err)
	}
	if dp, err := buildFast(fastIn{ID: "x y", N: 5, Ok: true, H: "v"}); err != nil || dp.Path != "/a/x%20y/b/c/d/e/f/g/x%20y" || !dp.RawPath || dp.Query != "n=5&ok=true" || dp.Headers.Get("X-One") != "v" {
		t.Fatalf("fastIn = %+v, %v", dp, err)
	}
	if _, err := buildFast(fastIn{ID: ""}); err == nil {
		t.Fatal("expected missing fast path error")
	}
	if _, err := buildFast(fastIn{ID: "ok", H: "\n"}); err == nil {
		t.Fatal("expected header control char error")
	}
	buildPtrOpt, _, err := Compile[*QueryFields]("/static", "GET", testBodies)
	if err != nil {
		t.Fatal(err)
	}
	if dp, err := buildPtrOpt(nil); err != nil || dp.Path != "/static" || !dp.RawPath {
		t.Fatalf("nil fastScalar opt = %+v, %v", dp, err)
	}
	if p := compileAndBuild(t, "/{id}", "GET", PathFields{ID: "7"}); p.Path != "/7" {
		t.Fatalf("short fastScalar path = %+v", p)
	}
	if _, err := buildFast(fastIn{ID: "ok"}); err != nil {
		t.Fatal(err)
	}

	type directIn struct {
		ID   string   `path:"id"`
		Q    int      `query:"q"`
		Tags []string `query:"tags,omitzero"`
		H    []string `header:"X-Multi"`
		C    string   `cookie:"sid"`
		Body struct {
			Name string `json:"name"`
		} `body:"json"`
	}
	buildDir, noopDir, err := Compile[directIn]("/a/{id}/b/c/d/e/f/g/{id}", "POST", testBodies)
	if err != nil || noopDir {
		t.Fatalf("Compile = %v, %v", noopDir, err)
	}
	inDir := directIn{ID: "x y", Tags: []string{"t1", "t2"}, H: []string{"h1", "h2"}, C: "v"}
	inDir.Body.Name = "ok"
	dp, err := buildDir(inDir)
	if err != nil || dp.Path != "/a/x%20y/b/c/d/e/f/g/x%20y" || !dp.RawPath || dp.Query != "q=0&tags=t1&tags=t2" || len(dp.Headers["X-Multi"]) != 2 || dp.Headers.Get("Cookie") != "sid=v" {
		t.Fatalf("direct build = %+v, %v", dp, err)
	}
	if dpEsc, err := buildDir(directIn{ID: "a/b"}); err != nil || dpEsc.RawPath {
		t.Fatalf("expected rawPath=false for %%2F: %+v, %v", dpEsc, err)
	}
	if _, err := buildDir(directIn{ID: "."}); err == nil {
		t.Fatal("expected dot path error in Compile")
	}
	if _, err := buildDir(directIn{ID: "ok", C: "\n"}); err == nil {
		t.Fatal("expected cookie control error in Compile")
	}
	buildDirNoop, noopTrue, err := Compile[struct{}]("/ping", "GET", testBodies)
	if err != nil || !noopTrue {
		t.Fatalf("Compile noop = %v, %v", noopTrue, err)
	}
	if dpZero, err := buildDirNoop(struct{}{}); err != nil || dpZero.Path != "" {
		t.Fatalf("Compile noop build = %+v, %v", dpZero, err)
	}
	buildDirPtrVal, _, err := Compile[struct {
		Body ptrValBody `body:"json"`
	}]("/", "POST", testBodies)
	if err != nil {
		t.Fatal(err)
	}
	if dpPV, err := buildDirPtrVal(struct {
		Body ptrValBody `body:"json"`
	}{Body: ptrValBody{X: 7}}); err != nil || dpPV.Body != (ptrValBody{X: 7}) {
		t.Fatalf("Compile ptrValBody = %+v, %v", dpPV, err)
	}
	buildDirCustom, _, err := Compile[struct {
		Body string `body:"json"`
	}]("/", "POST", testBodies)
	if err != nil {
		t.Fatal(err)
	}
	if dpCust, err := buildDirCustom(struct {
		Body string `body:"json"`
	}{Body: "hi"}); err != nil || string(dpCust.Body.(jsontext.Value)) != `"hi"` {
		t.Fatalf("Compile custom body = %+v, %v", dpCust, err)
	}
	badPtrCookie := "\x00"
	buildDirSmall, _, err := Compile[struct {
		ID string  `path:"id"`
		C  *string `cookie:"sid"`
	}]("/{id}", "GET", testBodies)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildDirSmall(struct {
		ID string  `path:"id"`
		C  *string `cookie:"sid"`
	}{ID: "ok", C: &badPtrCookie}); err == nil {
		t.Fatal("expected encodeParam error on ptr cookie")
	}
}

type ptrValBody struct{ X int }

func (*ptrValBody) Validate() error { return nil }
