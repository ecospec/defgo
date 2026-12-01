package emitter

import (
	"bytes"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"

	"github.com/defjs/defgo/cmd/defgo/internal/ir"
	"github.com/defjs/defgo/cmd/defgo/internal/loader"
	"github.com/defjs/defgo/cmd/defgo/internal/params"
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
func TestMinimalHelperClosure(t *testing.T) {
	for _, style := range []string{"form", "pipeDelimited", "deepObject", "json"} {
		p := params.Parameter{Name: "q", In: "query", Style: style, Shape: params.Scalar}
		if style == "json" {
			p.Style = ""
			p.MediaType = "application/json"
		}
		_, plan, _ := params.Plan("/", []params.Parameter{p}, false, false, loader.Operation{}.Pos)
		hs := params.ResolveHelperClosure(params.CollectBundleHelpers([]*params.BuilderPlan{plan}))
		bundle := &ir.Bundle{UtilClosure: hs}
		files, err := Emit(bundle, Options{Package: "sdk"})
		if err != nil {
			t.Fatal(err)
		}
		if len(hs) == 0 {
			if len(files) != 0 {
				t.Fatal(files)
			}
			continue
		}
		if len(files) != 1 || files[0].Name != "util_gen.go" {
			t.Fatal(files)
		}
		f, err := parser.ParseFile(token.NewFileSet(), "", files[0].Content, 0)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, d := range f.Decls {
			if _, ok := d.(*ast.FuncDecl); ok {
				count++
			}
		}
		if count != len(hs) {
			t.Fatalf("helpers=%d closure=%d", count, len(hs))
		}
	}
}
func TestScalarOperationDoesNotNeedUtils(t *testing.T) {
	spec := &loader.Spec{Paths: []loader.Path{{Path: "/things/{id}", Operations: []loader.Operation{{Method: "GET", OperationID: "find", Parameters: []loader.Parameter{{Name: "q", In: "query", Schema: &loader.Schema{Types: []string{"string"}}}}}}}}}
	bundle, _ := ir.Lower(spec, ir.LoweringOptions{})
	files, err := Emit(bundle, Options{Package: "sdk"})
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if file.Name == "util_gen.go" {
			t.Fatal("scalar operation emitted helpers")
		}
	}
}
func TestDocsAndTags(t *testing.T) {
	d := &ir.SchemaDecl{Name: "Record", FileKey: "shared", Kind: ir.KindObject, Description: "Record describes a thing.", Object: &ir.ObjectSchema{Fields: []ir.ObjectField{{GoName: "When", WireName: "when", Required: true, Description: "When the thing happened.", Constraints: []string{"format: date-time"}, Schema: ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "time.Time"}}}}}}
	files, err := Emit(&ir.Bundle{Schemas: []*ir.SchemaDecl{d}}, Options{Package: "sdk"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := parser.ParseFile(token.NewFileSet(), "", files[0].Content, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range f.Decls {
		if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.TYPE {
			if gen.Doc == nil || !strings.Contains(gen.Doc.Text(), "Record describes") {
				t.Fatal("missing type doc")
			}
			field := gen.Specs[0].(*ast.TypeSpec).Type.(*ast.StructType).Fields.List[0]
			if field.Doc == nil || !strings.Contains(field.Doc.Text(), "Remarks: OpenAPI constraints") {
				t.Fatalf("field doc misplaced: %s", files[0].Content)
			}
			if field.Tag.Value != "`json:\"when\"`" {
				t.Fatal(field.Tag.Value)
			}
		}
	}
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
