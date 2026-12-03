package ir

import (
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
)

func TestFieldNullability(t *testing.T) {
	tests := []struct {
		required bool
		nullable bool
		want     Nullability
	}{
		{true, false, FieldRequiredValue},
		{true, true, FieldRequiredNullable},
		{false, false, FieldOptionalOmit},
		{false, true, FieldOptionalOmit},
	}
	for _, tc := range tests {
		if got := FieldNullability(tc.required, tc.nullable); got != tc.want {
			t.Errorf("FieldNullability(%t, %t) = %d, want %d", tc.required, tc.nullable, got, tc.want)
		}
	}
}

func TestObjectFieldGoType(t *testing.T) {
	strRef := SchemaRef{Decl: &SchemaDecl{Kind: KindScalar, GoTypeHint: "string"}}
	compRef := SchemaRef{Decl: &SchemaDecl{Name: "Record", ComponentName: "Record", Kind: KindObject}}
	tests := []struct {
		name  string
		field ObjectField
		want  string
	}{
		{"required-value", ObjectField{Schema: strRef, Nullability: FieldRequiredValue}, "string"},
		{"required-promoted", ObjectField{Schema: compRef, Nullability: FieldRequiredValue, PointerPromoted: true}, "*Record"},
		{"required-nullable", ObjectField{Schema: strRef, Nullability: FieldRequiredNullable}, "*string"},
		{"optional-omit", ObjectField{Schema: strRef, Nullability: FieldOptionalOmit}, "*string"},
		{"optional-promoted", ObjectField{Schema: compRef, Nullability: FieldOptionalOmit, PointerPromoted: true}, "*Record"},
	}
	for _, tc := range tests {
		if got := tc.field.GoType(); got != tc.want {
			t.Errorf("%s: GoType() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestObjectFieldJSONTag(t *testing.T) {
	for _, required := range []bool{false, true} {
		for _, nullable := range []bool{false, true} {
			f := ObjectField{WireName: "when", Required: required, Nullable: nullable, Nullability: FieldNullability(required, nullable)}
			got := f.JSONTag()
			if strings.Contains(got, "format") {
				t.Fatal(f)
			}
			want := `json:"when,omitzero"`
			if required {
				want = `json:"when"`
			}
			if got != want {
				t.Errorf("required=%t nullable=%t: JSONTag() = %q, want %q", required, nullable, got, want)
			}
		}
	}
	quoted := ObjectField{WireName: `a"b`, Required: true}
	if got := quoted.JSONTag(); got != `json:"a\"b"` {
		t.Errorf("quoted wire name tag = %q", got)
	}
	if got := quoted.StructTag(); got != `json:"a\"b"` {
		t.Errorf("StructTag fallback = %q", got)
	}
	bound := ObjectField{WireName: "id", BindingTag: `path:"id"`, Required: true}
	if got := bound.StructTag(); got != `path:"id"` {
		t.Errorf("StructTag explicit = %q", got)
	}
}

func TestSchemaRefGoType(t *testing.T) {
	strDecl := &SchemaDecl{Kind: KindScalar, GoTypeHint: "string"}
	aliasDecl := &SchemaDecl{Kind: KindAlias, Alias: &SchemaRef{Decl: strDecl}}
	tests := []struct {
		name string
		ref  SchemaRef
		want string
	}{
		{"nil-decl", SchemaRef{}, "jsontext.Value"},
		{"unknown", SchemaRef{Decl: &SchemaDecl{ComponentName: "Any", Name: "Any", Kind: KindUnknown}}, "jsontext.Value"},
		{"component", SchemaRef{Decl: &SchemaDecl{ComponentName: "Pet", Name: "Pet", Kind: KindObject}}, "Pet"},
		{"scalar", SchemaRef{Decl: strDecl}, "string"},
		{"null", SchemaRef{Decl: &SchemaDecl{Kind: KindNull, GoTypeHint: "jsontext.Value"}}, "jsontext.Value"},
		{"array-typed", SchemaRef{Decl: &SchemaDecl{Kind: KindArray, Element: &SchemaRef{Decl: strDecl}}}, "[]string"},
		{"array-untyped", SchemaRef{Decl: &SchemaDecl{Kind: KindArray}}, "[]jsontext.Value"},
		{"map-typed", SchemaRef{Decl: &SchemaDecl{Kind: KindMap, Element: &SchemaRef{Decl: strDecl}}}, "map[string]string"},
		{"map-untyped", SchemaRef{Decl: &SchemaDecl{Kind: KindMap}}, "map[string]jsontext.Value"},
		{"alias", SchemaRef{Decl: aliasDecl}, "string"},
	}
	for _, tc := range tests {
		if got := tc.ref.GoType(); got != tc.want {
			t.Errorf("%s: GoType() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestSchemaRefGoTypeAliasCycles(t *testing.T) {
	for _, kind := range []Kind{KindAlias, KindArray, KindMap} {
		t.Run(string(kind), func(t *testing.T) {
			a := &SchemaDecl{Name: "A", Kind: KindAlias, Recursive: true}
			b := &SchemaDecl{Name: "B", Kind: kind, Recursive: true}
			a.Alias = &SchemaRef{Decl: b}
			want := "A"
			if kind == KindAlias {
				b.Alias = &SchemaRef{Decl: a}
			} else {
				b.Element = &SchemaRef{Decl: a}
				if kind == KindArray {
					want = "[]" + want
				} else {
					want = "map[string]" + want
				}
			}
			if got := (SchemaRef{Decl: a}).GoType(); got != want {
				t.Fatalf("GoType() = %s, want %s", got, want)
			}
		})
	}
}

func TestScalarHints(t *testing.T) {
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
		s := &loader.Spec{Schemas: []*loader.Schema{{ComponentName: "Scalar", Types: []string{tc.typ}, Format: tc.format, Constraints: []string{"minimum: 5", "pattern: [A-Z]"}}}}
		b, ds := Lower(s, LoweringOptions{})
		if len(ds) > 0 || b.Schemas[0].GoTypeHint != tc.want {
			t.Fatal(tc, b, ds)
		}
		if len(b.Schemas[0].Constraints) != 2 {
			t.Fatalf("constraints lost: %+v", b.Schemas[0])
		}
	}
	if got := scalarHint(nil, ""); got != "jsontext.Value" {
		t.Fatalf("scalarHint(nil) = %q", got)
	}
}
