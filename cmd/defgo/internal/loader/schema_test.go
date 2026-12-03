package loader

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestCanonicalRefAndComponentName(t *testing.T) {
	for _, tc := range []struct{ ref, want string }{
		{"#/definitions/Pet", "#/components/schemas/Pet"},
		{"#/components/schemas/Pet", "#/components/schemas/Pet"},
		{"./pet.yaml#/definitions/Pet", "./pet.yaml#/components/schemas/Pet"},
		{"./pet.yaml#/Pet", "./pet.yaml#/Pet"},
	} {
		if got := CanonicalRef(tc.ref); got != tc.want {
			t.Errorf("CanonicalRef(%q) = %q, want %q", tc.ref, got, tc.want)
		}
	}
	for _, tc := range []struct{ ref, want string }{
		{"#/components/schemas/Pet", "Pet"},
		{"#/definitions/ns~1Pet~0v1", "ns/Pet~v1"},
		{"./pet.yaml#/Pet", "Pet"},
		{"no-fragment", ""},
		{"#plain", ""},
	} {
		if got := componentName(tc.ref); got != tc.want {
			t.Errorf("componentName(%q) = %q, want %q", tc.ref, got, tc.want)
		}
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

func TestOpenAPI31SchemaNormalization(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Target: {type: string}
    Holder:
      type: object
      required: [req]
      additionalProperties: false
      properties:
        req: {type: [string, 'null']}
        literal: {const: ready}
        nullConst: {const: null}
        unionNull: {anyOf: [{$ref: '#/components/schemas/Target'}, {type: 'null'}]}
        xNullableRef: {$ref: '#/components/schemas/Target', x-nullable: true}
        tuple: {type: array, prefixItems: [{type: string}, {type: integer}], items: false}
        bounded: {type: number, exclusiveMinimum: 1.5, exclusiveMaximum: 9.5}
        boolSchema: true
`
	s, ds := Load(t.Context(), LoadOptions{Inline: []byte(source)})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	target := s.Schemas[0]
	if target.Nullable {
		t.Fatal("x-nullable sibling mutated target")
	}
	holder := s.Schemas[1]
	if holder.AdditionalPropertiesAllowed == nil || *holder.AdditionalPropertiesAllowed {
		t.Fatalf("expected additionalProperties: false, got %v", holder.AdditionalPropertiesAllowed)
	}
	props := map[string]*Schema{}
	for _, p := range holder.Properties {
		props[p.Name] = p.Schema
	}
	if !reflect.DeepEqual(props["req"].Types, []string{"string", "null"}) || !props["req"].Nullable {
		t.Fatalf("req: %+v", props["req"])
	}
	if !props["literal"].HasConst || props["literal"].Const != "ready" {
		t.Fatalf("literal: %+v", props["literal"])
	}
	if !props["nullConst"].HasConst || props["nullConst"].Const != nil || !props["nullConst"].Nullable {
		t.Fatalf("nullConst: %+v", props["nullConst"])
	}
	if !props["unionNull"].Nullable {
		t.Fatalf("unionNull should be marked nullable: %+v", props["unionNull"])
	}
	if !props["xNullableRef"].Nullable || props["xNullableRef"].Target != target {
		t.Fatalf("xNullableRef: %+v", props["xNullableRef"])
	}
	if len(props["tuple"].PrefixItems) != 2 {
		t.Fatalf("tuple: %+v", props["tuple"])
	}
	if want := []string{"exclusiveMinimum: 1.5", "exclusiveMaximum: 9.5"}; !reflect.DeepEqual(props["bounded"].Constraints, want) {
		t.Fatalf("bounded constraints = %v, want %v", props["bounded"].Constraints, want)
	}
	if props["boolSchema"].Boolean == nil || !*props["boolSchema"].Boolean {
		t.Fatalf("boolSchema: %+v", props["boolSchema"])
	}
}
