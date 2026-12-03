package ir

import (
	"reflect"
	"slices"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
)

func TestOpenAPI31SchemaLowering(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi31"), LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	data := declaration(t, b, "Data")
	if f := field(t, data, "maybe"); f.Nullability != FieldOptionalOmit || f.GoType() != "*string" {
		t.Fatal(f, f.GoType())
	}
	if f := field(t, data, "count"); f.Nullability != FieldOptionalOmit || f.GoType() != "*int64" {
		t.Fatal(f, f.GoType())
	}
	for _, name := range []string{"fixed", "truth", "zero", "nothing"} {
		if f := field(t, data, name); f.Schema.Decl.Kind != KindLiteral || !f.Schema.Decl.Literal.Raw.IsValid() {
			t.Fatal(f)
		}
	}
	if f := field(t, data, "when"); f.Schema.Decl.GoTypeHint != "time.Time" || f.JSONTag() != `json:"when,omitzero"` {
		t.Fatal(f)
	}
	if f := field(t, data, "tuple"); len(f.Schema.Decl.PrefixItems) != 2 {
		t.Fatal(f)
	}
	if f := field(t, data, "flexible"); f.Schema.Decl.Kind != KindUnion || f.Schema.Decl.Union.Mode != "type" || !f.Nullable {
		t.Fatal(f)
	}

	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    NullOnly: {type: 'null'}
    StringOrInt: {type: [string, integer]}
    TrueSchema: true
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b2, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	if d := declaration(t, b2, "NullOnly"); d.Kind != KindNull || d.GoTypeHint != "jsontext.Value" {
		t.Fatal(d)
	}
	if d := declaration(t, b2, "StringOrInt"); d.Kind != KindUnion || d.Union.Mode != "type" || len(d.Union.Members) != 2 || d.Nullable {
		t.Fatal(d)
	}
	if d := declaration(t, b2, "TrueSchema"); d.Kind != KindUnknown || d.Boolean == nil || !*d.Boolean {
		t.Fatal(d)
	}
}

func TestObjectSchemaLowering(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Freeform: {type: object}
    ClosedEmpty: {type: object, additionalProperties: false}
    StringMap: {type: object, additionalProperties: {type: string}}
    AnyMap: {type: object, additionalProperties: true}
    Extensible:
      type: object
      properties:
        additionalProperties: {type: string}
        foo_bar: {type: string}
        fooBar: {type: integer}
      additionalProperties: {type: number}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{StrictRequired: true})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	if declaration(t, b, "Freeform").Kind != KindUnknown {
		t.Fatal("freeform values must be retained")
	}
	closed := declaration(t, b, "ClosedEmpty")
	if closed.Kind != KindObject || !closed.Object.StrictRequired || closed.Object.AdditionalPropertiesAllowed == nil || *closed.Object.AdditionalPropertiesAllowed {
		t.Fatalf("ClosedEmpty: %+v", closed)
	}
	if d := declaration(t, b, "StringMap"); d.Kind != KindMap || d.Element.GoType() != "string" {
		t.Fatalf("StringMap: %+v", d)
	}
	if d := declaration(t, b, "AnyMap"); d.Kind != KindMap || d.Element.GoType() != "jsontext.Value" {
		t.Fatalf("AnyMap: %+v", d)
	}
	ext := declaration(t, b, "Extensible")
	if ext.Kind != KindObject || ext.Object.AdditionalProperties == nil || ext.Object.AdditionalProperties.GoType() != "float64" {
		t.Fatalf("Extensible: %+v", ext)
	}
	if got := field(t, ext, "additionalProperties").GoName; got != "AdditionalProperties2" {
		t.Fatalf("additionalProperties GoName = %q, want AdditionalProperties2", got)
	}
	if got := field(t, ext, "fooBar").GoName; got != "FooBar2" {
		t.Fatalf("fooBar GoName = %q, want FooBar2", got)
	}
}

func TestAllOfIntersectionLowering(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi30"), LoweringOptions{})
	if slices.ContainsFunc(ds, func(d diag.Diagnostic) bool { return d.Severity == diag.SeverityError }) {
		t.Fatal(ds)
	}
	combined := declaration(t, b, "Combined")
	if combined.Kind != KindIntersection || len(combined.Intersection.Members) != 2 {
		t.Fatalf("Combined: %+v", combined)
	}

	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Base: {type: object, properties: {id: {type: string}}}
    Extended:
      allOf:
        - {$ref: '#/components/schemas/Base'}
      properties:
        extra: {type: integer}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b2, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	ext := declaration(t, b2, "Extended")
	if ext.Kind != KindIntersection || len(ext.Intersection.Members) != 2 {
		t.Fatalf("Extended: %+v", ext)
	}
	own := ext.Intersection.Members[1].Schema.Decl
	if own.Kind != KindObject || own.ComponentName != "" || field(t, own, "extra").Schema.GoType() != "int64" {
		t.Fatalf("synthetic own fields member: %+v", own)
	}
}

func TestUnionAndDiscriminatorLowering(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi30"), LoweringOptions{})
	if slices.ContainsFunc(ds, func(d diag.Diagnostic) bool { return d.Severity == diag.SeverityError }) {
		t.Fatal(ds)
	}
	apiErr := declaration(t, b, "APIError")
	if apiErr.Kind != KindDiscriminatedUnion || apiErr.DiscriminatedUnion.TagWireName != "kind" || apiErr.DiscriminatedUnion.TagFieldName != "Kind" {
		t.Fatalf("APIError: %+v", apiErr)
	}
	if len(apiErr.DiscriminatedUnion.Variants) != 2 || apiErr.DiscriminatedUnion.Variants[0].DiscriminatorValues[0] != "missing" {
		t.Fatalf("variants: %+v", apiErr.DiscriminatedUnion.Variants)
	}

	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Alpha: {type: object, properties: {kind: {type: string}}}
    Beta: {type: object, properties: {kind: {type: string}}}
    ImplicitUnion:
      oneOf:
        - {$ref: '#/components/schemas/Alpha'}
        - {$ref: '#/components/schemas/Beta'}
      discriminator: {propertyName: kind}
    AnyOfWithDiscriminator:
      anyOf:
        - {$ref: '#/components/schemas/Alpha'}
        - {$ref: '#/components/schemas/Beta'}
      discriminator: {propertyName: kind}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b2, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	imp := declaration(t, b2, "ImplicitUnion")
	if imp.Kind != KindDiscriminatedUnion || imp.DiscriminatedUnion.Variants[0].DiscriminatorValues[0] != "Alpha" || imp.DiscriminatedUnion.Variants[1].DiscriminatorValues[0] != "Beta" {
		t.Fatalf("ImplicitUnion: %+v", imp.DiscriminatedUnion)
	}
	anyU := declaration(t, b2, "AnyOfWithDiscriminator")
	if anyU.Kind != KindUnion || anyU.Union.Mode != "anyOf" || len(anyU.Union.Members) != 2 {
		t.Fatalf("AnyOfWithDiscriminator: %+v", anyU)
	}

	for _, tc := range []struct {
		name   string
		schema *loader.Schema
		values []string
	}{
		{name: "nil", values: nil},
		{name: "ref", schema: &loader.Schema{Ref: "#/components/schemas/Tag", Target: &loader.Schema{HasConst: true, Const: "ping"}}, values: []string{"ping"}},
	} {
		t.Run("const-fallback/"+tc.name, func(t *testing.T) {
			union := &loader.Schema{
				ComponentName: "Event",
				Discriminator: &loader.Discriminator{PropertyName: "kind"},
				OneOf:         []*loader.Schema{{Types: []string{"object"}, Properties: []loader.Property{{Name: "kind", Schema: tc.schema}}}},
			}
			b3, ds := Lower(&loader.Spec{Schemas: []*loader.Schema{union}}, LoweringOptions{})
			if len(ds) != 0 {
				t.Fatal(ds)
			}
			variants := declaration(t, b3, "Event").DiscriminatedUnion.Variants
			if len(variants) != 1 || !reflect.DeepEqual(variants[0].DiscriminatorValues, tc.values) {
				t.Fatalf("variants: %+v", variants)
			}
		})
	}
}

func TestEnumCollisions(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Status: {type: string, enum: [a, a2, a, a-2]}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	seen := map[string]bool{}
	for _, v := range declaration(t, b, "Status").Enum.Values {
		if seen[v.GoName] {
			t.Fatal("duplicate enum constant", v.GoName)
		}
		seen[v.GoName] = true
	}
}
