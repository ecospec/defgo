package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pb33f/go-yaml"
	"github.com/pb33f/libopenapi"
	"github.com/pb33f/libopenapi/datamodel"
	"github.com/pb33f/libopenapi/datamodel/high/base"
	v2 "github.com/pb33f/libopenapi/datamodel/high/v2"
	"github.com/pb33f/libopenapi/index"
)

type handlerTransport func(http.ResponseWriter, *http.Request)

func (h handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec.Result(), nil
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

func declByName(t *testing.T, b *irBundle, name string) *schemaDecl {
	t.Helper()
	for _, d := range b.Schemas {
		if d.Name == name {
			return d
		}
	}
	t.Fatalf("declaration %q not found", name)
	return nil
}

func fieldByWire(t *testing.T, d *schemaDecl, wire string) objectField {
	t.Helper()
	for _, f := range d.Fields {
		if f.WireName == wire {
			return f
		}
	}
	t.Fatalf("field %q not found on %s", wire, d.Name)
	return objectField{}
}

func hasDiagCode(ds []diagnostic, code diagCode) bool {
	return slices.ContainsFunc(ds, func(d diagnostic) bool { return d.Code == code })
}

func lowerInline(t *testing.T, yamlSpec string, cfg genConfig) (*irBundle, []diagnostic, bool) {
	t.Helper()
	cfg.Inline = []byte(yamlSpec)
	return loadAndLower(t.Context(), cfg)
}

func TestBoundedFSMetadataAndLimits(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.yaml")
	data := "type: string\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	f := &boundedFS{root: dir, max: 128}
	f.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	f.SetRolodex(index.NewRolodex(index.CreateOpenAPIIndexConfig()))
	if files := f.GetFiles(); files != nil {
		t.Fatalf("GetFiles() = %v, want nil", files)
	}
	opened, err := f.Open("schema.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	m := opened.(*memoryFile)
	m.WaitForIndexing()
	info, statErr := m.Stat()
	node, err := m.GetContentAsYAMLNode()
	if statErr != nil || info == nil || err != nil || node == nil || m.GetIndex() == nil || m.GetFullPath() != path || m.GetContent() != data || m.GetFileExtension() != index.ExtractFileType(path) || len(m.GetErrors()) != 0 {
		t.Fatalf("file metadata: %+v, %v, %v", m, err, statErr)
	}
	first := make([]byte, 4)
	if _, err := io.ReadFull(m, first); err != nil {
		t.Fatal(err)
	}
	cached, err := f.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer cached.Close()
	var copied bytes.Buffer
	if _, err := io.Copy(&copied, cached); err != nil || copied.String() != data {
		t.Fatalf("cached reader shares offset: %q, %v", copied.String(), err)
	}
	for _, name := range []string{"missing.yaml", "."} {
		if _, err := f.Open(name); err == nil {
			t.Fatalf("accepted invalid reference %q", name)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "bad.yaml"), []byte("type: [}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Open("bad.yaml"); err == nil {
		t.Fatal("accepted malformed YAML")
	}

	f2 := &boundedFS{root: dir, max: 32}
	f2.SetRolodex(index.NewRolodex(index.CreateOpenAPIIndexConfig()))
	for _, tc := range []struct {
		name, body string
		want       index.FileExtension
	}{
		{"a.yaml", "type: string\n", index.YAML},
		{"b.yml", "type: integer\n", index.YAML},
		{"c.json", `{"type":"boolean"}`, index.JSON},
	} {
		if err := os.WriteFile(filepath.Join(dir, tc.name), []byte(tc.body), 0600); err != nil {
			t.Fatal(err)
		}
		opened, err := f2.Open(tc.name)
		if err != nil {
			t.Fatalf("Open(%s): %v", tc.name, err)
		}
		if got := opened.(*memoryFile).GetFileExtension(); got != tc.want {
			t.Fatalf("%s ext = %v, want %v", tc.name, got, tc.want)
		}
		opened.Close()
	}
	if err := os.WriteFile(filepath.Join(dir, "large.yaml"), []byte(strings.Repeat("a", 64)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.Open("large.yaml"); err == nil || !strings.Contains(err.Error(), "MaxBytes") {
		t.Fatalf("expected MaxBytes error, got %v", err)
	}
	subDir := filepath.Join(dir, "sub")
	if err := os.Mkdir(subDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(subDir, filepath.Join(dir, "dirlink")); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.Open("dirlink"); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("expected non-regular error, got %v", err)
	}
}

func TestNestedRelativeRefs(t *testing.T) {
	dir := t.TempDir()
	for _, d := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0700); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		"spec.yaml":   "openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: {}\ncomponents:\n  schemas:\n    Thing: {$ref: './a/node.yaml#/Thing'}\n",
		"a/node.yaml": "Thing:\n  type: object\n  properties:\n    child: {$ref: '../b/node.yaml#/Child'}\n    parent: {$ref: '#/Thing'}\n",
		"b/node.yaml": "Child: {type: object, properties: {value: {type: string}}}\n",
	}
	for path, data := range files {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	b, ds, fatal := loadAndLower(t.Context(), genConfig{Input: filepath.Join(dir, "spec.yaml")})
	if b == nil || fatal || len(ds) > 0 {
		t.Fatal(ds)
	}
	thing := declByName(t, b, "Thing")
	child := fieldByWire(t, thing, "child").Schema
	if len(child.Fields) != 1 || child.Fields[0].WireName != "value" || !strings.HasSuffix(filepath.ToSlash(child.Fields[0].Schema.Pos.File), "b/node.yaml") {
		t.Fatalf("%+v", child)
	}
}

func TestOnlyCircularAndBoundedReader(t *testing.T) {
	circular := &index.ResolvingError{CircularReference: &index.CircularReferenceResult{}}
	missing := errors.New("missing reference")
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, true},
		{circular, true},
		{fmt.Errorf("wrapped: %w", circular), true},
		{errors.Join(circular, circular), true},
		{errors.Join(circular, missing), false},
		{fmt.Errorf("wrapped: %w", missing), false},
		{&index.ResolvingError{}, false},
	} {
		if got := onlyCircular(tc.err); got != tc.want {
			t.Fatalf("onlyCircular(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
	if got, err := readBounded(bytes.NewBufferString("1234"), 4, "too big"); err != nil || string(got) != "1234" {
		t.Fatalf("exact limit: %q, %v", got, err)
	}
	if _, err := readBounded(bytes.NewBufferString("12345"), 4, "too big"); err == nil {
		t.Fatal("expected overflow")
	}
	if _, err := readBounded(failingReader{}, 4, "too big"); err == nil {
		t.Fatal("expected reader error")
	}
}

func TestLoadInputsLimitsRemoteAndPositions(t *testing.T) {
	const base = "http://spec.example.test"
	const minSpec = "openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: {}\n"
	var hits atomic.Int32
	tr := handlerTransport(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/bad":
			w.WriteHeader(503)
		case "/pet.yaml":
			fmt.Fprint(w, "Pet: {type: string}\n")
		case "/large.yaml":
			fmt.Fprint(w, strings.Repeat(" ", 1024))
		case "/spec.yaml":
			fmt.Fprint(w, minSpec+"components:\n  schemas:\n    Pet: {$ref: './pet.yaml#/Pet'}\n")
		default:
			fmt.Fprint(w, minSpec)
		}
	})
	client := &http.Client{Transport: tr}
	if b, ds, fatal := loadAndLower(t.Context(), genConfig{Input: base, HTTPClient: client}); b == nil || fatal || len(ds) > 0 || hits.Load() != 1 {
		t.Fatal(ds)
	}
	for _, cfg := range []genConfig{
		{Input: base + "/bad", HTTPClient: client},
		{Input: base, RoundTripper: tr, MaxBytes: 5},
		{Inline: []byte(minSpec), MaxBytes: 5},
		{Input: "missing.yaml"},
		{Inline: []byte(minSpec), MaxBytes: -1},
		{Inline: []byte(minSpec), MaxBytes: math.MaxInt64},
	} {
		b, ds, fatal := loadAndLower(t.Context(), cfg)
		if b != nil || !fatal || len(ds) == 0 || ds[0].Code != CLI_OPENAPI_LOAD {
			t.Fatalf("%+v %v", cfg, ds)
		}
	}
	if b, ds, _ := loadAndLower(t.Context(), genConfig{Inline: []byte(minSpec), Input: "label.yaml", MaxBytes: int64(len(minSpec))}); b == nil || len(ds) > 0 {
		t.Fatal(ds)
	}

	hits.Store(0)
	if _, ds, fatal := loadAndLower(t.Context(), genConfig{Input: "https://spec.example.test/spec.yaml", HTTPClient: client}); !fatal || len(ds) == 0 || hits.Load() != 1 {
		t.Fatalf("remote disabled: hits=%d %v", hits.Load(), ds)
	}
	b, ds, fatal := loadAndLower(t.Context(), genConfig{Input: "https://spec.example.test/spec.yaml", RoundTripper: tr, AllowRemoteRefs: true})
	if b == nil || fatal || len(ds) > 0 || declByName(t, b, "Pet").GoTypeHint != "string" || hits.Load() != 3 {
		t.Fatal(ds, hits.Load())
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if b, _, fatal := loadAndLower(ctx, genConfig{Input: "http://localhost/canceled"}); b != nil || !fatal {
		t.Fatal("canceled request accepted")
	}
	remRefSpec := minSpec + "components:\n  schemas:\n    X: {$ref: 'https://spec.example.test/large.yaml#/X'}\n"
	if b, _, fatal := lowerInline(t, remRefSpec, genConfig{RoundTripper: tr, AllowRemoteRefs: true, MaxBytes: 512}); b != nil || !fatal {
		t.Fatal("oversized remote reference accepted")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x.yaml"), []byte(strings.Repeat(" ", 1024)), 0600); err != nil {
		t.Fatal(err)
	}
	if b, _, fatal := lowerInline(t, minSpec+"components:\n  schemas:\n    X: {$ref: './x.yaml#/X'}\n", genConfig{BaseDir: dir, MaxBytes: 512}); b != nil || !fatal {
		t.Fatal("oversized file reference accepted")
	}

	for _, tc := range []struct {
		source string
		line   int
	}{
		{"openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: []\n", 3},
		{"openapi: 4.0.0\ninfo: {}\n", 1},
		{"openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths:\n  /x: [}\n", 4},
		{`{"openapi":"3.1.0",`, 1},
		{"{\n  \"openapi\": \"3.1.0\",\n", 3},
		{"hello", 1},
		{"openapi: 3.0.3\ninfo: {title: T, version: '1'}", 1},
		{"openapi: 3.1.0\ninfo: {title: T}\npaths: {}\n", 1},
	} {
		b, ds, fatal := loadAndLower(t.Context(), genConfig{Inline: []byte(tc.source), Input: "bad.yaml"})
		if b != nil || !fatal || len(ds) == 0 || ds[0].Pos.Line != tc.line || ds[0].Pos.Column < 1 {
			t.Fatalf("%q: %v", tc.source, ds)
		}
		if (strings.Contains(tc.source, "paths: []") || strings.Contains(tc.source, "/x: [}")) && ds[0].Pos.Column != 8 {
			t.Fatalf("wrong source column: %v", ds)
		}
	}
}

func TestTypeHelpersAndNaming(t *testing.T) {
	strDecl := &schemaDecl{Kind: kindScalar, GoTypeHint: "string"}
	compDecl := &schemaDecl{Name: "Record", ComponentName: "Record", Kind: kindObject}
	for _, tc := range []struct {
		name  string
		field objectField
		want  string
	}{
		{"required-value", objectField{Schema: strDecl, Required: true}, "string"},
		{"required-promoted", objectField{Schema: compDecl, Required: true, PointerPromoted: true}, "*Record"},
		{"required-nullable", objectField{Schema: strDecl, Required: true, Nullable: true}, "*string"},
		{"optional-omit", objectField{Schema: strDecl}, "*string"},
		{"optional-promoted", objectField{Schema: compDecl, PointerPromoted: true}, "*Record"},
	} {
		if got := tc.field.goType(); got != tc.want {
			t.Errorf("%s: goType() = %q, want %q", tc.name, got, tc.want)
		}
	}

	if got := (objectField{WireName: `a"b`, Required: true}).structTag(); got != `json:"a\"b"` {
		t.Errorf("structTag required = %q", got)
	}
	if got := (objectField{WireName: "when"}).structTag(); got != `json:"when,omitzero"` {
		t.Errorf("structTag optional = %q", got)
	}
	if got := (objectField{WireName: "id", BindingTag: `path:"id"`, Required: true}).structTag(); got != `path:"id"` {
		t.Errorf("structTag explicit = %q", got)
	}

	aliasDecl := &schemaDecl{Kind: kindAlias, Alias: strDecl}
	for _, tc := range []struct {
		name string
		decl *schemaDecl
		want string
	}{
		{"nil", nil, "jsontext.Value"},
		{"unknown", &schemaDecl{ComponentName: "Any", Name: "Any", Kind: kindUnknown}, "jsontext.Value"},
		{"component", &schemaDecl{ComponentName: "Pet", Name: "Pet", Kind: kindObject}, "Pet"},
		{"scalar", strDecl, "string"},
		{"null", &schemaDecl{Kind: kindNull, GoTypeHint: "jsontext.Value"}, "jsontext.Value"},
		{"array-typed", &schemaDecl{Kind: kindArray, Element: strDecl}, "[]string"},
		{"array-untyped", &schemaDecl{Kind: kindArray}, "[]jsontext.Value"},
		{"map-typed", &schemaDecl{Kind: kindMap, Element: strDecl}, "map[string]string"},
		{"map-untyped", &schemaDecl{Kind: kindMap}, "map[string]jsontext.Value"},
		{"alias", aliasDecl, "string"},
	} {
		if got := tc.decl.goType(); got != tc.want {
			t.Errorf("%s: goType() = %q, want %q", tc.name, got, tc.want)
		}
	}

	for _, kind := range []schemaKind{kindAlias, kindArray, kindMap} {
		a := &schemaDecl{Name: "A", Kind: kindAlias}
		b := &schemaDecl{Name: "B", Kind: kind}
		a.Alias = b
		want := "A"
		if kind == kindAlias {
			b.Alias = a
		} else {
			b.Element = a
			if kind == kindArray {
				want = "[]" + want
			} else {
				want = "map[string]" + want
			}
		}
		if got := a.goType(); got != want {
			t.Fatalf("cycle goType(%d) = %s, want %s", kind, got, want)
		}
	}

	for _, tc := range []struct{ typ, format, want string }{
		{"string", "date-time", "time.Time"},
		{"string", "byte", "[]byte"},
		{"string", "binary", "[]byte"},
		{"string", "", "string"},
		{"integer", "int32", "int32"},
		{"integer", "int64", "int64"},
		{"number", "float", "float32"},
		{"number", "float32", "float32"},
		{"number", "double", "float64"},
		{"boolean", "", "bool"},
		{"file", "", "[]byte"},
		{"unknown", "", "jsontext.Value"},
	} {
		if got := scalarHint([]string{tc.typ}, tc.format); got != tc.want {
			t.Fatalf("scalarHint(%q, %q) = %q, want %q", tc.typ, tc.format, got, tc.want)
		}
	}
	if got := scalarHint(nil, ""); got != "jsontext.Value" {
		t.Fatalf("scalarHint(nil) = %q", got)
	}
	if got := canonicalRef("#/definitions/Pet"); got != "#/components/schemas/Pet" {
		t.Fatal(got)
	}

	gotPath, ds := convertPath("/orders/{order_id}/items/{item-id}", sourcePos{})
	if gotPath != "/orders/:orderId/items/:itemId" || len(ds) != 0 {
		t.Fatal(gotPath, ds)
	}
	for _, path := range []string{"/{?q}", "/{+path}", "/{}", "/{{a}}", "/{x", "/x}", "/{a-b}/{a_b}", "/v{version}", "/{id}.json"} {
		if _, ds := convertPath(path, sourcePos{Line: 2, Column: 5}); len(ds) != 1 || ds[0].Code != CLI_UNSUPPORTED_PATH_TEMPLATE || ds[0].Pos.Line != 2 {
			t.Fatal(path, ds)
		}
	}
	for in, want := range map[string]string{"get_order_id": "GetOrderID", "getURL": "GetURL", "HTTP_api": "HTTPAPI", "123": "N123", "": "Value"} {
		if got := goName(in); got != want {
			t.Errorf("goName(%q) = %s, want %s", in, got, want)
		}
	}
	for in, want := range map[string]string{"order_id": "orderId", "123": "n123", "": "value"} {
		if got := templateName(in); got != want {
			t.Errorf("templateName(%q) = %s, want %s", in, got, want)
		}
	}
	for in, want := range map[string]string{"order_id": "order-id", "HTTP_api": "http-api", "": "shared"} {
		if got := kebabName(in, "shared"); got != want {
			t.Errorf("kebabName(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestCycleAnalysisAndPromotion(t *testing.T) {
	b, ds, fatal := loadAndLower(t.Context(), genConfig{Input: "testdata/openapi31.yaml"})
	if fatal || len(ds) > 0 {
		t.Fatal(ds)
	}
	cat := declByName(t, b, "CategoryNode")
	if !cat.Recursive || !fieldByWire(t, cat, "parent").PointerPromoted || fieldByWire(t, cat, "parent").goType() != "*CategoryNode" {
		t.Fatal(cat)
	}
	for _, w := range []string{"children", "meta"} {
		if fieldByWire(t, cat, w).PointerPromoted {
			t.Fatalf("%s unexpectedly promoted", w)
		}
	}
	if !fieldByWire(t, declByName(t, b, "A"), "b").PointerPromoted || !fieldByWire(t, declByName(t, b, "B"), "a").PointerPromoted {
		t.Fatal("mutual recursion not promoted")
	}

	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Outer: {type: object, required: [inner], properties: {inner: {$ref: '#/components/schemas/Inner'}}}
    Inner: {type: object, properties: {name: {type: string}}}
    DictNode:
      type: object
      additionalProperties: {$ref: '#/components/schemas/DictNode'}
      properties:
        label: {type: string}
    BoxedList:
      $ref: '#/components/schemas/BoxList'
    BoxList:
      type: array
      items: {$ref: '#/components/schemas/Box'}
    Box:
      type: object
      required: [children]
      properties:
        children: {$ref: '#/components/schemas/BoxedList'}
    PartA:
      allOf:
        - {$ref: '#/components/schemas/PartB'}
    PartB:
      type: object
      required: [back]
      properties:
        back: {$ref: '#/components/schemas/PartA'}
    AliasA: {$ref: '#/components/schemas/AliasB'}
    AliasB: {$ref: '#/components/schemas/AliasA'}
    Self: {$ref: '#/components/schemas/Self'}
`
	b2, ds2, fatal := lowerInline(t, source, genConfig{})
	if fatal || !hasDiagCode(ds2, CLI_UNSUPPORTED_NON_OBJECT_CYCLE) {
		t.Fatal(ds2)
	}
	pos := map[string]int{}
	for i, d := range b2.Schemas {
		pos[d.Name] = i
	}
	if pos["Inner"] >= pos["Outer"] {
		t.Fatal("Outer emitted before Inner:", pos)
	}
	if dict := declByName(t, b2, "DictNode"); !dict.Recursive || fieldByWire(t, dict, "label").PointerPromoted {
		t.Fatalf("unexpected DictNode: %+v", dict)
	}
	if box := declByName(t, b2, "Box"); !box.Recursive || fieldByWire(t, box, "children").PointerPromoted {
		t.Fatalf("indirect alias-to-array should not promote field: %+v", box)
	}
	if partA := declByName(t, b2, "PartA"); !partA.Recursive || !partA.Members[0].PointerPromoted {
		t.Fatalf("expected PartA intersection member promoted: %+v", partA)
	}
	for _, name := range []string{"AliasA", "AliasB", "Self"} {
		if d := declByName(t, b2, name); d.Kind != kindUnknown || d.GoTypeHint != "jsontext.Value" || !d.Recursive {
			t.Fatalf("non-object cycle fallback failed for %s: %+v", name, d)
		}
	}
}

func TestNullableRecursiveSiblingsAndAliases(t *testing.T) {
	type tc struct {
		name, schema, want string
		componentNullable  bool
	}
	tests := []tc{
		{"nullable-component", "{$ref: '#/components/schemas/Node'}", "*NullableNode", true},
		{"nullable-sibling", "{$ref: '#/components/schemas/Node', nullable: true}", "*Node", false},
		{"x-nullable-sibling", "{$ref: '#/components/schemas/Node', x-nullable: true}", "*Node", false},
		{"nullable-array", "{type: array, nullable: true, items: {$ref: '#/components/schemas/Node'}}", "*[]Node", false},
		{"nullable-map", "{type: object, nullable: true, additionalProperties: {$ref: '#/components/schemas/Node'}}", "*map[string]Node", false},
		{"oneOf-ref", "{oneOf: [{$ref: '#/components/schemas/Node'}, {type: 'null'}]}", "*Node", false},
		{"anyOf-array", "{anyOf: [{type: array, items: {$ref: '#/components/schemas/Node'}}, {type: 'null'}]}", "*[]Node", false},
		{"nested-alias-array", "{oneOf: [{anyOf: [{type: array, items: {$ref: '#/components/schemas/Node'}}, {type: 'null'}]}, {type: 'null'}]}", "*[]Node", false},
	}
	for _, ver := range []string{"3.0.3", "3.1.0"} {
		for _, tt := range tests {
			t.Run(ver+"/"+tt.name, func(t *testing.T) {
				name := "Node"
				if tt.componentNullable {
					name = "NullableNode"
				}
				src := fmt.Sprintf(`openapi: %s
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    %s:
      type: object
      nullable: %t
      required: [requiredParent]
      properties:
        parent: %s
        plain: {$ref: '#/components/schemas/%s'}
        requiredParent: {$ref: '#/components/schemas/%s', nullable: true}
`, ver, name, tt.componentNullable, strings.ReplaceAll(tt.schema, "/Node", "/"+name), name, name)
				b, ds, fatal := lowerInline(t, src, genConfig{})
				if fatal || len(ds) > 0 {
					t.Fatal(ds)
				}
				node := declByName(t, b, name)
				if !node.Recursive {
					t.Fatal("self-reference not recognized")
				}
				if p := fieldByWire(t, node, "parent"); p.Required || p.PointerPromoted || p.goType() != tt.want {
					t.Fatalf("parent = %+v type=%s want %s", p, p.goType(), tt.want)
				}
				if rp := fieldByWire(t, node, "requiredParent"); !rp.Required || !rp.Nullable || rp.PointerPromoted || rp.goType() != "*"+name {
					t.Fatalf("requiredParent = %+v", rp)
				}
				if !tt.componentNullable {
					if plain := fieldByWire(t, node, "plain"); plain.Nullable || plain.goType() != "*Node" {
						t.Fatalf("nullable sibling leaked onto plain ref: %+v", plain)
					}
				}
			})
		}
	}
}

func TestOperationsParamsStrategiesAndEdgeSpecs(t *testing.T) {
	// Fixture validation across Swagger 2.0 + OpenAPI 3.0 / 3.1 / 3.2
	sw, swDs, swFatal := loadAndLower(t.Context(), genConfig{Input: "testdata/swagger.yaml"})
	if swFatal || len(swDs) != 1 || swDs[0].Code != CLI_UNSUPPORTED_PARAM_STYLE || len(sw.Operations) != 3 {
		t.Fatalf("swagger: ops=%d ds=%v", len(sw.Operations), swDs)
	}
	if fieldByWire(t, sw.Operations[1].InputSchema, "Body").BindingTag != `body:"multipart"` {
		t.Fatal(sw.Operations[1].InputSchema.Fields)
	}
	if fieldByWire(t, sw.Operations[2].InputSchema, "Body").BindingTag != `body:"form"` {
		t.Fatal(sw.Operations[2].InputSchema.Fields)
	}

	b30, ds30, fatal30 := loadAndLower(t.Context(), genConfig{
		Input:            "testdata/openapi30.yaml",
		ErrorStrategy:    errorStrategyUnion,
		Mixed2xxStrategy: mixed2xxSplit,
		StrictRequired:   true,
	})
	if fatal30 || !hasDiagCode(ds30, CLI_UNSUPPORTED_WEBHOOKS) || !hasDiagCode(ds30, CLI_MIXED_2XX_RESPONSE) || len(b30.Operations) != 4 {
		t.Fatalf("openapi30: ops=%d ds=%v", len(b30.Operations), ds30)
	}
	if b30.Operations[0].OutputSchema == nil || b30.Operations[1].OutputSchema != nil || b30.Operations[1].Name != "GetOrderIDNoContent" {
		t.Fatal("mixed2xx split mismatch", b30.Operations[0], b30.Operations[1])
	}
	if b30.Operations[0].ErrorSchema == nil || !declByName(t, b30, "Record").StrictRequired {
		t.Fatal("error union or strict required missing")
	}

	sel, _, _ := loadAndLower(t.Context(), genConfig{
		Input:   "testdata/openapi30.yaml",
		Include: []string{"POST /orders/{order_id}", "headOrder"},
		Exclude: []string{"headOrder"},
	})
	if len(sel.Operations) != 1 || sel.Operations[0].Method != "POST" {
		t.Fatal("include/exclude filter failed", sel.Operations)
	}

	b32, ds32, fatal32 := loadAndLower(t.Context(), genConfig{Input: "testdata/openapi32.yaml"})
	if fatal32 || len(b32.Operations) != 4 || len(b32.Operations[0].SSEEvents) != 2 || b32.Operations[1].Method != "QUERY" {
		t.Fatalf("openapi32: %v %+v", ds32, b32)
	}

	// Swagger parameter metadata + GET/HEAD ignored body + all warning diagnostics + parameter shapes
	swMeta := `swagger: '2.0'
info: {title: T, version: '1'}
paths:
  /x/{id}:
    parameters:
      - {name: id, in: path, required: true, type: array, items: {type: integer}, collectionFormat: csv}
    get:
      parameters:
        - name: q
          in: query
          type: string
          x-nullable: true
          enum: [first, second]
          minimum: 1
          maximum: 9
          minLength: 1
          maxLength: 9
          format: custom
          pattern: '^[a-z]+$'
        - {name: tags, in: header, type: array, items: {type: string}}
        - {name: bodyPayload, in: body, schema: {type: string}}
        - {name: arrQuery, in: query, type: array, items: {type: string}, collectionFormat: multi}
        - {name: pipeQuery, in: query, type: array, items: {type: string}, collectionFormat: pipes}
        - {name: ssvQuery, in: query, type: array, items: {type: string}, collectionFormat: ssv}
        - {name: tsvQuery, in: query, type: array, items: {type: string}, collectionFormat: tsv}
      responses:
        default: {description: fallback, schema: {type: string}}
`
	bSw, dsSw, fatalSw := lowerInline(t, swMeta, genConfig{ErrorStrategy: errorStrategyUnion})
	if fatalSw || !hasDiagCode(dsSw, CLI_GET_HEAD_BODY_IGNORED) || !hasDiagCode(dsSw, CLI_UNSUPPORTED_PARAM_STYLE) {
		t.Fatal(dsSw)
	}
	if bSw.Operations[0].ErrorSchema == nil {
		t.Fatal("expected error schema for default response")
	}

	// Parameter locations & shapes & path templates + component-only 3.1
	edge31 := `openapi: 3.1.0
info: {title: T, version: '1'}
paths:
  /orders/{order_id}/{order_id}:
    get:
      operationId: dupOp
      parameters:
        - {name: session, in: cookie, schema: {type: string}}
        - {name: filter, in: querystring, content: {'application/x-www-form-urlencoded': {schema: {type: string}}}}
        - {name: 'Bad Header', in: header, schema: {type: string}}
        - {name: X-Obj, in: header, schema: {type: object}}
        - {name: qArr, in: query, schema: {oneOf: [{type: array, items: {type: string}}, {type: 'null'}]}}
        - {name: qBin, in: query, schema: {type: string, format: binary}}
        - {name: qObj, in: query, schema: {type: object}}
      responses: {'204': {description: ok}}
  /orders2:
    post:
      operationId: dupOp
      requestBody:
        content:
          text/plain: {schema: {type: string}}
      responses:
        '200':
          description: mixed
          content:
            application/json: {schema: {type: string}}
        '204':
          description: empty
  /{+bad}:
    get:
      responses: {'204': {description: ok}}
components:
  schemas:
    NullOnly: {type: 'null'}
    StringOrInt: {type: [string, integer]}
    MissingMap: {type: object, additionalProperties: true}
    Extended:
      allOf:
        - {type: object, properties: {id: {type: string}}}
      properties:
        extra: {type: integer}
    Alpha: {type: object, properties: {kind: {const: alpha}}}
    Beta: {type: object, properties: {kind: {const: beta}}}
    ImplicitUnion:
      oneOf:
        - {$ref: '#/components/schemas/Alpha'}
        - {$ref: '#/components/schemas/Beta'}
      discriminator: {propertyName: kind}
    Status: {type: string, enum: [a, a2, a, a-2]}
`
	bEdge, dsEdge, fatalEdge := lowerInline(t, edge31, genConfig{Mixed2xxStrategy: mixed2xxOmit})
	if fatalEdge {
		t.Fatal(dsEdge)
	}
	for _, want := range []diagCode{
		CLI_UNSUPPORTED_COOKIE_PARAM,
		CLI_UNSUPPORTED_QUERYSTRING_PARAM,
		CLI_OPENAPI_INVALID,
		CLI_UNSUPPORTED_PARAM_STYLE,
		CLI_DUPLICATE_OPERATION_NAME,
		CLI_UNSUPPORTED_PATH_TEMPLATE,
		CLI_MIXED_2XX_RESPONSE,
	} {
		if !hasDiagCode(dsEdge, want) {
			t.Fatalf("missing expected diagnostic %s in %v", want, dsEdge)
		}
	}
	if op := bEdge.Operations[0]; fieldByWire(t, op.InputSchema, "order_id").goType() != "string" || fieldByWire(t, op.InputSchema, "qArr").goType() != "*[]string" {
		t.Fatalf("param input mismatch: %+v", op.InputSchema)
	}
	if len(bEdge.Operations) < 2 || bEdge.Operations[1].OutputSchema != nil {
		t.Fatalf("expected mixed2xxOmit to clear OutputSchema: %+v", bEdge.Operations)
	}
	if d := declByName(t, bEdge, "ImplicitUnion"); d.Kind != kindDiscriminatedUnion || d.Variants[0].DiscriminatorValues[0] != "alpha" {
		t.Fatalf("const discriminator fallback failed: %+v", d.Variants)
	}
	seenEnum := map[string]bool{}
	for _, m := range declByName(t, bEdge, "Status").EnumValues {
		if seenEnum[m.GoName] {
			t.Fatalf("duplicate enum name %s", m.GoName)
		}
		seenEnum[m.GoName] = true
	}

	// Invalid lowering strategy & missing ref with cycle
	if _, ds, fatal := loadAndLower(t.Context(), genConfig{ErrorStrategy: "bad"}); !hasDiagCode(ds, CLI_OPENAPI_INVALID) || fatal {
		t.Fatalf("invalid strategy: fatal=%v ds=%v", fatal, ds)
	}
	missCycle := "openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: {}\ncomponents:\n  schemas:\n    A: {type: object, required: [a], properties: {a: {$ref: '#/components/schemas/A'}}}\n    B: {$ref: '#/components/schemas/Missing'}\n"
	if _, _, fatal := lowerInline(t, missCycle, genConfig{}); !fatal {
		t.Fatal("missing ref must be fatal")
	}
}

func TestOpenAPILoaderAndLoweringEdgeBranches(t *testing.T) {
	const minSpec = "openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: {}\n"

	// boundedFS statFile hook error
	t.Run("boundedFS statFile error", func(t *testing.T) {
		dir := t.TempDir()
		writeTestFile(t, dir, "s.yaml", "type: string\n")
		oldStat := statFile
		defer func() { statFile = oldStat }()
		statFile = func(*os.File) (os.FileInfo, error) { return nil, errors.New("stat failed") }
		bfs := &boundedFS{root: dir, max: 128}
		bfs.SetRolodex(index.NewRolodex(index.CreateOpenAPIIndexConfig()))
		if _, err := bfs.Open("s.yaml"); err == nil || !strings.Contains(err.Error(), "stat failed") {
			t.Fatalf("stat error = %v", err)
		}
	})

	// Invalid HTTP URL triggering http.NewRequestWithContext error
	if _, ds, fatal := loadAndLower(t.Context(), genConfig{Input: "http://[::1]:bad/spec.yaml"}); !fatal || !hasDiagCode(ds, CLI_OPENAPI_LOAD) {
		t.Fatalf("invalid url: fatal=%v ds=%v", fatal, ds)
	}

	// absPath error in loadAndLower
	t.Run("absPath hook error", func(t *testing.T) {
		oldAbs := absPath
		defer func() { absPath = oldAbs }()
		absPath = func(string) (string, error) { return "", errors.New("abs failed") }
		if _, ds, fatal := lowerInline(t, minSpec, genConfig{BaseDir: t.TempDir()}); !fatal || !hasDiagCode(ds, CLI_OPENAPI_LOAD) {
			t.Fatalf("absPath: fatal=%v ds=%v", fatal, ds)
		}
	})

	// newOpenAPIDoc error in loadAndLower
	t.Run("newOpenAPIDoc hook error", func(t *testing.T) {
		oldDoc := newOpenAPIDoc
		defer func() { newOpenAPIDoc = oldDoc }()
		newOpenAPIDoc = func([]byte, *datamodel.DocumentConfiguration) (libopenapi.Document, error) {
			return nil, errors.New("doc init failed")
		}
		if _, ds, fatal := lowerInline(t, minSpec, genConfig{}); !fatal || !hasDiagCode(ds, CLI_OPENAPI_INVALID) {
			t.Fatalf("newOpenAPIDoc: fatal=%v ds=%v", fatal, ds)
		}
	})

	// refID with empty pos.File (Input == "" and BaseDir set) referencing external schema
	t.Run("inline refID without Input", func(t *testing.T) {
		dir := t.TempDir()
		writeTestFile(t, dir, "ext.yaml", "X: {type: string}\n")
		b, ds, fatal := lowerInline(t, minSpec+"components:\n  schemas:\n    X: {$ref: './ext.yaml#/X'}\n", genConfig{BaseDir: dir})
		if fatal || len(ds) > 0 || declByName(t, b, "X").GoTypeHint != "string" {
			t.Fatalf("fatal=%v ds=%v b=%+v", fatal, ds, b)
		}
	})

	// addEnums (strict=true decode + marshal errors) and Const decode error
	badEnumsAndConst := minSpec + `components:
  schemas:
    BadEnumDecode:
      type: integer
      enum: [!!int "bad", 1]
    BadEnumMarshal:
      type: number
      enum: [!!float .nan]
    BadConst:
      const: !!int "bad"
`
	if b, ds, fatal := lowerInline(t, badEnumsAndConst, genConfig{}); b != nil || fatal || len(ds) != 3 {
		t.Fatalf("expected 3 lowering diagnostics, got b=%v fatal=%v ds=%v", b, fatal, ds)
	}

	// fillProxy nil/unresolved schema + fillKind (kindUnknown + empty) + discriminated fallback
	t.Run("fillProxy unresolved and kind fallbacks", func(t *testing.T) {
		l := &lowerer{cfg: genConfig{}, bundle: &irBundle{}, names: map[string]bool{}, byID: map[string]*schemaDecl{}, byNode: map[*yaml.Node]*schemaDecl{}, comps: map[string]compEntry{}}
		l.fillProxy(&schemaDecl{}, &base.SchemaProxy{}, "NilSchema", "shared")
		l.fillProxy(&schemaDecl{}, base.CreateSchemaProxyRef("#/missing"), "MissingRef", "shared")
		if len(l.diags) != 2 {
			t.Fatalf("expected 2 fillProxy diagnostics, got %v", l.diags)
		}
		if isNullProxy(nil) {
			t.Fatal("isNullProxy(nil) must be false")
		}
	})

	// Components-only OpenAPI 3.1 doc (doc.Paths == nil) + fillKind + discriminator fallback
	compOnly := `openapi: 3.1.0
info: {title: T, version: '1'}
components:
  schemas:
    CustomScalar: {type: custom}
    EmptySchema: {}
    PlainA: {type: object, properties: {kind: {type: string}}}
    PlainB: {type: object, properties: {kind: {type: string}}}
    DiscFallback:
      oneOf:
        - {$ref: '#/components/schemas/PlainA'}
        - {$ref: '#/components/schemas/PlainB'}
      discriminator: {propertyName: kind}
`
	bComp, dsComp, fatalComp := lowerInline(t, compOnly, genConfig{})
	if fatalComp || len(dsComp) > 0 {
		t.Fatalf("compOnly: fatal=%v ds=%v", fatalComp, dsComp)
	}
	if d := declByName(t, bComp, "CustomScalar"); d.Kind != kindUnknown || d.GoTypeHint != "jsontext.Value" {
		t.Fatalf("CustomScalar = %+v", d)
	}
	if d := declByName(t, bComp, "EmptySchema"); d.Kind != kindUnknown || d.GoTypeHint != "jsontext.Value" {
		t.Fatalf("EmptySchema = %+v", d)
	}
	if d := declByName(t, bComp, "DiscFallback"); d.Kind != kindDiscriminatedUnion || d.Variants[0].DiscriminatorValues[0] != "PlainA" {
		t.Fatalf("DiscFallback = %+v", d.Variants)
	}

	// lowerV2 with nil Paths, Include/Exclude filtering, formData with schema, v2Params custom type & items2 edges
	t.Run("lowerV2 and v2Params edges", func(t *testing.T) {
		l := &lowerer{cfg: genConfig{}, bundle: &irBundle{}, names: map[string]bool{}, byID: map[string]*schemaDecl{}, byNode: map[*yaml.Node]*schemaDecl{}, comps: map[string]compEntry{}}
		l.lowerV2(&v2.Swagger{})
		if len(l.bundle.Operations) != 0 {
			t.Fatalf("expected 0 ops on nil Paths, got %v", l.bundle.Operations)
		}

		swEdge := `swagger: '2.0'
info: {title: T, version: '1'}
paths:
  /skip:
    get:
      operationId: skippedOp
      responses: {'204': {description: ok}}
  /keep:
    post:
      operationId: keptOp
      parameters:
        - {name: badEnum, in: query, type: integer, enum: [!!int "bad", 1]}
        - {name: customQ, in: query, type: custom}
        - {name: noItems, in: query, type: array}
        - {name: nestedArr, in: query, type: array, items: {type: array, items: {type: string}}}
        - {name: formField, in: formData, schema: {type: string}}
      responses: {'204': {description: ok}}
`
		bSw, dsSw, fatalSw := lowerInline(t, swEdge, genConfig{Exclude: []string{"skippedOp"}})
		if fatalSw || len(bSw.Operations) != 1 || bSw.Operations[0].Name != "KeptOp" || !hasDiagCode(dsSw, CLI_UNSUPPORTED_PARAM_STYLE) {
			t.Fatalf("swEdge: fatal=%v ds=%v ops=%+v", fatalSw, dsSw, bSw.Operations)
		}
		if f := fieldByWire(t, bSw.Operations[0].InputSchema, "Body"); f.Schema.Fields[0].WireName != "formField" || f.Schema.Fields[0].Schema.GoTypeHint != "string" {
			t.Fatalf("formData schema field mismatch: %+v", f.Schema.Fields)
		}
	})

	// lowerOp + lowerSSE + shapeOfProxy edges
	opEdges := `openapi: 3.2.0
info: {title: T, version: '1'}
paths:
  /items:
    get:
      operationId: getItems
      parameters:
        - {name: badLoc, in: bogus, schema: {type: string}}
        - {name: foo-bar, in: query, schema: {type: string}}
        - {name: foo_bar, in: query, schema: {type: string}}
        - {name: customParam, in: query, schema: {type: custom}}
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema: {$ref: '#/components/schemas/ItemA'}
        '201':
          description: created
          content:
            application/json:
              schema: {$ref: '#/components/schemas/ItemA'}
        '202':
          description: accepted
          content:
            application/json:
              schema: {$ref: '#/components/schemas/ItemB'}
  /events:
    get:
      operationId: streamEvents
      responses:
        '200':
          description: stream
          content:
            text/event-stream:
              itemSchema:
                oneOf:
                  - {$ref: '#/components/schemas/Ping'}
                  - {type: object, properties: {x: {type: string}}}
components:
  schemas:
    ItemA: {type: object, properties: {a: {type: string}}}
    ItemB: {type: object, properties: {b: {type: integer}}}
    Ping: {type: object, properties: {ok: {type: boolean}}}
`
	bOp, dsOp, fatalOp := lowerInline(t, opEdges, genConfig{})
	if fatalOp || !hasDiagCode(dsOp, CLI_OPENAPI_INVALID) || !hasDiagCode(dsOp, CLI_UNSUPPORTED_PARAM_STYLE) {
		t.Fatalf("opEdges: fatal=%v ds=%v", fatalOp, dsOp)
	}
	if len(bOp.Operations) != 2 {
		t.Fatalf("expected 2 ops, got %d", len(bOp.Operations))
	}
	getOp := bOp.Operations[0]
	if fieldByWire(t, getOp.InputSchema, "foo_bar").GoName != "FooBar2" {
		t.Fatalf("collision goName mismatch: %+v", getOp.InputSchema.Fields)
	}
	if getOp.OutputSchema == nil || getOp.OutputSchema.Kind != kindUnion || len(getOp.OutputSchema.Variants) != 2 {
		t.Fatalf("expected 2-variant union output (deduped ItemA + ItemB), got %+v", getOp.OutputSchema)
	}
	sseOp := bOp.Operations[1]
	if len(sseOp.SSEEvents) != 2 || sseOp.SSEEvents[0].Name != "Ping" || sseOp.SSEEvents[1].Name != "message2" {
		t.Fatalf("unexpected SSE events: %+v", sseOp.SSEEvents)
	}

	// shapeOfProxy branches
	t.Run("shapeOfProxy branches", func(t *testing.T) {
		if got := shapeOfProxy(nil, map[*base.Schema]bool{}); got != 2 {
			t.Fatalf("nil proxy shape = %d, want 2", got)
		}
		if got := shapeOfProxy(base.CreateSchemaProxyRef("#/missing"), map[*base.Schema]bool{}); got != 2 {
			t.Fatalf("missing proxy shape = %d, want 2", got)
		}
		shapeSpec := minSpec + `components:
  schemas:
    MultiType: {type: [string, integer]}
    MultiUnion: {oneOf: [{type: string}, {type: integer}]}
    ArrNoItems: {type: array}
    ArrObjItems: {type: array, items: {type: object}}
    Empty: {}
`
		doc, err := libopenapi.NewDocument([]byte(shapeSpec))
		if err != nil {
			t.Fatal(err)
		}
		defer doc.Release()
		m, bErr := doc.BuildV3Model()
		if bErr != nil || m == nil {
			t.Fatal(bErr)
		}
		for _, name := range []string{"MultiType", "MultiUnion", "ArrNoItems", "ArrObjItems", "Empty"} {
			px := m.Model.Components.Schemas.GetOrZero(name)
			if got := shapeOfProxy(px, map[*base.Schema]bool{}); got != 2 {
				t.Fatalf("shapeOfProxy(%s) = %d, want 2", name, got)
			}
		}
	})
}
