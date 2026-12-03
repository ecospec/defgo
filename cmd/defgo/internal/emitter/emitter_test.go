package emitter

import (
	"bytes"
	"encoding/json/jsontext"
	"go/ast"
	"go/format"
	"go/token"
	"reflect"
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/ir"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
)

func TestEmitFixtures(t *testing.T) {
	for _, name := range []string{"swagger", "openapi30", "openapi31", "openapi32"} {
		t.Run(name, func(t *testing.T) {
			spec, ds := loader.Load(t.Context(), loader.LoadOptions{Input: "../loader/testdata/" + name + ".yaml"})
			if spec == nil {
				t.Fatal(ds)
			}
			bundle, _ := ir.Lower(spec, ir.LoweringOptions{StrictRequired: true, ErrorStrategy: ir.ErrorStrategyUnion, Mixed2xxStrategy: ir.Mixed2xxSplit})
			first, err := Emit(bundle, Options{Package: "sdk"})
			if err != nil {
				t.Fatal(err)
			}
			second, err := Emit(bundle, Options{Package: "sdk"})
			if err != nil || !reflect.DeepEqual(first, second) {
				t.Fatal("nondeterministic", err)
			}
			for _, file := range first {
				formatted, err := format.Source(file.Content)
				if err != nil || !bytes.Equal(formatted, file.Content) {
					t.Fatal(file.Name, err)
				}
			}
		})
	}
}

func TestEmitErrorsAndSourceValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bundle *ir.Bundle
		want   string
	}{
		{"duplicate operation", &ir.Bundle{Schemas: []*ir.SchemaDecl{{Name: "X"}}, Operations: []*ir.Operation{{Name: "X"}}}, "duplicate declaration X"},
		{"invalid declaration", &ir.Bundle{Schemas: []*ir.SchemaDecl{{Name: "bad-name"}}}, "schema_shared_gen.go"},
		{"invalid enum", &ir.Bundle{Schemas: []*ir.SchemaDecl{{Name: "Enum", Kind: ir.KindEnum, Enum: &ir.EnumSchema{Values: []ir.EnumMember{{GoName: "Value", Raw: jsontext.Value("(")}}}}}}, "emitter:"},
		{"invalid operation", &ir.Bundle{Operations: []*ir.Operation{{Name: "bad-op", Method: "GET", PathTemplate: "/"}}}, "emitter:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Emit(tc.bundle, Options{Package: "sdk"}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
	s := &source{fset: token.NewFileSet()}
	s.typeDecl("Pair", &ast.StructType{Fields: &ast.FieldList{List: []*ast.Field{{Names: []*ast.Ident{ast.NewIdent("A"), ast.NewIdent("B")}, Type: ast.NewIdent("string")}}}}, "", nil, false)
	data, err := s.format("sdk")
	if err != nil || !strings.Contains(string(data), "A, B string") {
		t.Fatalf("multi-name field: %s, %v", data, err)
	}
	t.Run("invalid expression", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("invalid expression did not panic")
			}
		}()
		expr("[")
	})
}

func TestEmitterInvalid(t *testing.T) {
	if _, err := Emit(nil, Options{Package: "sdk"}); err == nil {
		t.Fatal("nil")
	}
	for _, name := range []string{"", "_", "for", "bad-name"} {
		if _, err := Emit(&ir.Bundle{}, Options{Package: name}); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := Emit(&ir.Bundle{Schemas: []*ir.SchemaDecl{{Name: "X"}, {Name: "X"}}}, Options{Package: "sdk"}); err == nil {
		t.Fatal("duplicate")
	}
}
