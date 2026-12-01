package loader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"github.com/pb33f/libopenapi/index"
)

func fixture(t *testing.T, name string) *Spec {
	t.Helper()
	s, ds := Load(t.Context(), LoadOptions{Input: "testdata/" + name + ".yaml"})
	if len(ds) > 0 || s == nil {
		t.Fatalf("load %s: %v", name, ds)
	}
	return s
}

func TestOnlyCircularErrorLeaves(t *testing.T) {
	circular := &index.ResolvingError{CircularReference: &index.CircularReferenceResult{}}
	missing := errors.New("missing reference")
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, true}, {circular, true}, {fmt.Errorf("wrapped: %w", circular), true},
		{errors.Join(circular, circular), true}, {errors.Join(circular, missing), false},
		{fmt.Errorf("wrapped: %w", missing), false}, {&index.ResolvingError{}, false},
	} {
		if got := onlyCircular(tc.err); got != tc.want {
			t.Fatalf("onlyCircular(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestMergeParametersPreservesIdentityAndInput(t *testing.T) {
	path := []Parameter{{Name: "id", In: "path", Required: true}, {Name: "id", In: "query"}}
	operation := []Parameter{{Name: "id", In: "query", Description: "override"}, {Name: "id", In: "header"}}
	before := slices.Clone(path)
	want := []Parameter{path[0], operation[0], operation[1]}
	if got := MergeParameters(path, operation); !reflect.DeepEqual(got, want) {
		t.Fatalf("merged = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(path, before) {
		t.Fatal("merge mutated path parameters")
	}
}

func TestSwaggerParameterMetadata(t *testing.T) {
	source := `swagger: '2.0'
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
      responses:
        default: {description: failure, schema: {type: string}}
`
	s, ds := Load(t.Context(), LoadOptions{Inline: []byte(source)})
	if s == nil || len(ds) != 0 {
		t.Fatal(ds)
	}
	op := s.Paths[0].Operations[0]
	p := op.Parameters[0]
	if !p.Schema.Nullable || !reflect.DeepEqual(p.Schema.Enum, []any{"first", "second"}) {
		t.Fatalf("parameter metadata: %+v", p.Schema)
	}
	want := []string{"minimum: 1", "maximum: 9", "minLength: 1", "maxLength: 9", "format: custom", "pattern: ^[a-z]+$"}
	if !reflect.DeepEqual(p.Schema.Constraints, want) || s.Paths[0].Parameters[0].Style != "simple" || op.Parameters[1].Style != "simple" {
		t.Fatalf("constraints or styles: %+v", s.Paths[0])
	}
	if len(op.Responses) != 1 || op.Responses[0].Status != "default" || op.Responses[0].Content[0].Schema.Types[0] != "string" {
		t.Fatalf("default response: %+v", op.Responses)
	}
}

func TestBoundedFSMetadataAndIndependentReaders(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.yaml")
	data := "type: string\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	f := &boundedFS{root: dir, max: 128}
	f.SetRolodex(index.NewRolodex(index.CreateOpenAPIIndexConfig()))
	opened, err := f.Open("schema.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	m := opened.(*memoryFile)
	node, err := m.GetContentAsYAMLNode()
	if err != nil || node == nil || m.GetIndex() == nil || m.GetFullPath() != path || m.GetContent() != data || m.GetFileExtension() != index.ExtractFileType(path) || len(m.GetErrors()) != 0 {
		t.Fatalf("file metadata: %+v, %v", m, err)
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
	if got := componentName("no-fragment"); got != "" {
		t.Fatalf("componentName = %q", got)
	}
}
func TestSwagger(t *testing.T) {
	s := fixture(t, "swagger")
	if s.Version != "2.0" || s.BasePath != "/v1" || len(s.Schemas) != 1 {
		t.Fatalf("%+v", s)
	}
	pet := s.Schemas[0]
	if pet.ID != "#/components/schemas/Pet" || !pet.Properties[1].Schema.Nullable {
		t.Fatalf("%+v", pet)
	}
	op := s.Paths[0].Operations[0]
	ref := op.RequestBody.Content[0].Schema
	if ref.Ref != "#/definitions/Pet" || ref.ComponentName != "Pet" || len(ref.Properties) != 2 || ref.Target != pet || !op.RequestBody.Required {
		t.Fatalf("%+v", ref)
	}
	if op.Parameters[0].Style != "pipeDelimited" || op.Parameters[1].Style != "form" || !*op.Parameters[1].Explode {
		t.Fatal(op.Parameters)
	}
	if op.Responses[0].Content[0].Name != "application/json" || op.Pos.Line == 0 || op.Parameters[0].Pos.Line == 0 || op.Responses[0].Pos.Line == 0 || pet.Pos.Line == 0 {
		t.Fatal(op, pet.Pos)
	}
	upload := s.Paths[1].Operations[0]
	if upload.RequestBody.Content[0].Name != "multipart/form-data" || len(upload.RequestBody.Content[0].Schema.Properties) != 2 || len(upload.Responses[0].Content) != 2 {
		t.Fatal(upload)
	}
	if s.Paths[2].Operations[0].RequestBody.Content[0].Name != "application/x-www-form-urlencoded" {
		t.Fatal(s.Paths[2])
	}
}
func TestVersionsAndProvenance(t *testing.T) {
	for _, v := range []string{"openapi30", "openapi31", "openapi32"} {
		t.Run(v, func(t *testing.T) {
			s := fixture(t, v)
			if len(s.Schemas) == 0 || s.Schemas[0].Pos.Line == 0 || s.Paths[0].Operations[0].Pos.Column == 0 {
				t.Fatalf("%+v", s)
			}
			if v == "openapi32" {
				m := s.Paths[0].Operations[0].Responses[0].Content[0]
				if m.ItemSchema == nil || len(m.ItemSchema.OneOf) != 2 || m.Schema.Types[0] != "string" || s.Paths[1].Operations[0].Method != "QUERY" {
					t.Fatal(s.Paths)
				}
			}
			if v == "openapi31" {
				p := s.Schemas[0].Properties
				if !p[0].Schema.Nullable || !p[1].Schema.HasConst || p[1].Schema.Const != "ready" || !p[2].Schema.Nullable || len(p[4].Schema.PrefixItems) != 2 {
					t.Fatal(p)
				}
				if strings.Join(p[5].Schema.Constraints, ",") != "exclusiveMinimum: 1.5,exclusiveMaximum: 9.5" {
					t.Fatal(p[5])
				}
			}
		})
	}
}

const minimal = "openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: {}\n"

func TestInputsAndLimits(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/bad" {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, minimal)
	}))
	defer server.Close()
	s, ds := Load(t.Context(), LoadOptions{Input: server.URL, HTTPClient: server.Client()})
	if s == nil || len(ds) > 0 || hits.Load() != 1 {
		t.Fatal(ds)
	}
	for _, opts := range []LoadOptions{{Input: server.URL + "/bad", HTTPClient: server.Client()}, {Input: server.URL, MaxBytes: 5}, {Inline: []byte(minimal), MaxBytes: 5}, {Input: "missing.yaml"}, {Inline: []byte(minimal), MaxBytes: -1}} {
		s, ds := Load(t.Context(), opts)
		if s != nil || len(ds) == 0 || ds[0].Code != diag.CLI_OPENAPI_LOAD {
			t.Fatalf("%+v %v", opts, ds)
		}
	}
	s, ds = Load(t.Context(), LoadOptions{Inline: []byte(minimal), Input: "label.yaml", MaxBytes: int64(len(minimal))})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	for _, ext := range []string{"yaml", "yml", "json"} {
		t.Run(ext, func(t *testing.T) {
			data := []byte(minimal)
			if ext == "json" {
				data = []byte(`{"openapi":"3.1.0","info":{"title":"T","version":"1"},"paths":{}}`)
			}
			path := filepath.Join(t.TempDir(), "spec."+ext)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if s, ds := Load(t.Context(), LoadOptions{Input: path}); s == nil || len(ds) > 0 {
				t.Fatal(ds)
			}
		})
	}
}
func TestRelativeReference(t *testing.T) {
	dir := t.TempDir()
	root := minimal + "components:\n  schemas:\n    Pet: {$ref: './pet.yaml#/Pet'}\n"
	if err := os.WriteFile(filepath.Join(dir, "spec.yaml"), []byte(root), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pet.yaml"), []byte("Pet:\n  type: object\n  properties:\n    name: {type: string}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s, ds := Load(t.Context(), LoadOptions{Input: filepath.Join(dir, "spec.yaml")})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	p := s.Schemas[0]
	if p.Ref != "./pet.yaml#/Pet" || len(p.Properties) != 1 {
		t.Fatalf("%+v", p)
	}
	if !strings.HasSuffix(p.Properties[0].Schema.Pos.File, "pet.yaml") || p.Properties[0].Schema.Pos.Line != 4 {
		t.Fatal(p.Properties[0].Schema.Pos)
	}
}
func TestRemoteReferences(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/pet.yaml" {
			fmt.Fprint(w, "Pet: {type: string}\n")
			return
		}
		fmt.Fprint(w, minimal+"components:\n  schemas:\n    Pet: {$ref: './pet.yaml#/Pet'}\n")
	}))
	defer server.Close()
	_, ds := Load(t.Context(), LoadOptions{Input: server.URL + "/spec.yaml", HTTPClient: server.Client()})
	if len(ds) == 0 || hits.Load() != 1 {
		t.Fatalf("remote disabled: %d %v", hits.Load(), ds)
	}
	s, ds := Load(t.Context(), LoadOptions{Input: server.URL + "/spec.yaml", RoundTripper: server.Client().Transport, AllowRemoteRefs: true})
	if s == nil || len(ds) > 0 || s.Schemas[0].Types[0] != "string" {
		t.Fatal(ds)
	}
}
func TestInvalidPositions(t *testing.T) {
	cases := []struct {
		source string
		line   int
	}{{"openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: []\n", 3}, {"openapi: 4.0.0\ninfo: {}\n", 1}, {"openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths:\n  /x: [}\n", 4}, {`{"openapi":"3.1.0",`, 1}, {"hello", 1}, {"openapi: 3.0.3\ninfo: {title: T, version: '1'}", 1}}
	for _, tt := range cases {
		s, ds := Load(t.Context(), LoadOptions{Inline: []byte(tt.source), Input: "bad.yaml"})
		if s != nil || len(ds) == 0 || ds[0].Pos.Line != tt.line || ds[0].Pos.Column < 1 {
			t.Fatalf("%q: %v", tt.source, ds)
		}
		if (strings.Contains(tt.source, "paths: []") || strings.Contains(tt.source, "/x: [}")) && ds[0].Pos.Column != 8 {
			t.Fatalf("wrong source column: %v", ds)
		}

	}
}
func TestBoundedReader(t *testing.T) {
	if _, err := readBounded(bytes.NewBufferString("12345"), 4); err == nil {
		t.Fatal("expected overflow")
	}
}
func TestAliasCycle(t *testing.T) {
	source := minimal + "components:\n  schemas:\n    AliasA: {$ref: '#/components/schemas/AliasB'}\n    AliasB: {$ref: '#/components/schemas/AliasA'}\n"
	s, ds := Load(t.Context(), LoadOptions{Inline: []byte(source)})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	if s.Schemas[0].Target != s.Schemas[1] || s.Schemas[1].Target != s.Schemas[0] {
		t.Fatal("alias identity lost")
	}
}
func TestMissingRefAlongsideCycle(t *testing.T) {
	source := minimal + "components:\n  schemas:\n    A: {type: object, required: [a], properties: {a: {$ref: '#/components/schemas/A'}}}\n    B: {$ref: '#/components/schemas/Missing'}\n"
	s, ds := Load(t.Context(), LoadOptions{Inline: []byte(source)})
	if s != nil || len(ds) == 0 {
		t.Fatal("missing ref must be fatal", ds)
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
		"spec.yaml":   minimal + "components:\n  schemas:\n    Thing: {$ref: './a/node.yaml#/Thing'}\n",
		"a/node.yaml": "Thing:\n  type: object\n  properties:\n    child: {$ref: '../b/node.yaml#/Child'}\n    parent: {$ref: '#/Thing'}\n",
		"b/node.yaml": "Child: {type: object, properties: {value: {type: string}}}\n",
	}
	for path, data := range files {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s, ds := Load(t.Context(), LoadOptions{Input: filepath.Join(dir, "spec.yaml")})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	p := s.Schemas[0].Properties[0].Schema
	if len(p.Properties) != 1 || p.Properties[0].Name != "value" || !strings.HasSuffix(p.Properties[0].Schema.Pos.File, "b/node.yaml") {
		t.Fatalf("%+v", p)
	}
}
func TestReferenceLimitsAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if s, ds := Load(ctx, LoadOptions{Input: "http://localhost/canceled"}); s != nil || len(ds) == 0 {
		t.Fatal("canceled request accepted")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, strings.Repeat(" ", 1024)) }))
	defer server.Close()
	spec := minimal + fmt.Sprintf("components:\n  schemas:\n    X: {$ref: '%s/x.yaml#/X'}\n", server.URL)
	if s, ds := Load(t.Context(), LoadOptions{Inline: []byte(spec), AllowRemoteRefs: true, MaxBytes: 512}); s != nil || len(ds) == 0 {
		t.Fatal("oversized remote reference accepted")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x.yaml"), []byte(strings.Repeat(" ", 1024)), 0600); err != nil {
		t.Fatal(err)
	}
	spec = minimal + "components:\n  schemas:\n    X: {$ref: './x.yaml#/X'}\n"
	if s, ds := Load(t.Context(), LoadOptions{Inline: []byte(spec), BaseDir: dir, MaxBytes: 512}); s != nil || len(ds) == 0 {
		t.Fatal("oversized file reference accepted")
	}
}

func TestSwaggerCollectionFormats(t *testing.T) {
	for _, tc := range []struct {
		format, style string
		explode       bool
	}{{"csv", "form", false}, {"ssv", "spaceDelimited", false}, {"tsv", "tabDelimited", false}, {"pipes", "pipeDelimited", false}, {"multi", "form", true}} {
		source := fmt.Sprintf("swagger: '2.0'\ninfo: {title: T, version: '1'}\npaths:\n  /x:\n    get:\n      parameters:\n        - {name: q, in: query, type: array, items: {type: string}, collectionFormat: %s}\n      responses: {'204': {description: ok}}\n", tc.format)
		s, ds := Load(t.Context(), LoadOptions{Inline: []byte(source)})
		if len(ds) > 0 {
			t.Fatal(ds)
		}
		p := s.Paths[0].Operations[0].Parameters[0]
		if p.Style != tc.style || p.Explode == nil || *p.Explode != tc.explode || p.CollectionFormat != tc.format {
			t.Fatal(p)
		}
	}
}
