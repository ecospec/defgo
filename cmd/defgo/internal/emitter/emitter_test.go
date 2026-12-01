package emitter

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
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

func TestSchemaInspectionEdges(t *testing.T) {
	plain := &ir.SchemaDecl{Kind: ir.KindObject, Object: &ir.ObjectSchema{}}
	strict := &ir.SchemaDecl{Kind: ir.KindObject, Object: &ir.ObjectSchema{StrictRequired: true, RequiredWireKeys: []string{"id"}}}
	binary := &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "[]byte"}
	alias := &ir.SchemaDecl{Kind: ir.KindAlias, Alias: &ir.SchemaRef{Decl: binary}}
	cycle := &ir.SchemaDecl{Kind: ir.KindAlias}
	cycle.Alias = &ir.SchemaRef{Decl: cycle}
	for _, tc := range []struct {
		name string
		decl *ir.SchemaDecl
		want bool
	}{
		{"nil", nil, false}, {"plain", plain, false}, {"strict", strict, true}, {"scalar", binary, false},
		{"union", &ir.SchemaDecl{Kind: ir.KindUnion}, true}, {"discriminated", &ir.SchemaDecl{Kind: ir.KindDiscriminatedUnion}, true},
		{"empty alias", &ir.SchemaDecl{Kind: ir.KindAlias}, false}, {"alias", &ir.SchemaDecl{Kind: ir.KindAlias, Alias: &ir.SchemaRef{Decl: strict}}, true},
		{"cycle", cycle, true},
		{"empty intersection", &ir.SchemaDecl{Kind: ir.KindIntersection, Intersection: &ir.IntersectionSchema{}}, false},
		{"plain intersection", &ir.SchemaDecl{Kind: ir.KindIntersection, Intersection: &ir.IntersectionSchema{Members: []ir.IntersectionMember{{Schema: ir.SchemaRef{Decl: plain}}}}}, false},
		{"strict intersection", &ir.SchemaDecl{Kind: ir.KindIntersection, Intersection: &ir.IntersectionSchema{Members: []ir.IntersectionMember{{Schema: ir.SchemaRef{Decl: strict}}}}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasJSONMethods(tc.decl, map[*ir.SchemaDecl]bool{}); got != tc.want {
				t.Fatalf("hasJSONMethods = %v, want %v", got, tc.want)
			}
		})
	}
	for _, d := range []*ir.SchemaDecl{nil, cycle} {
		if schemaKind(d) != ir.KindUnknown || isBinary(d) {
			t.Fatalf("invalid alias resolved: %+v", d)
		}
	}
	if schemaKind(alias) != ir.KindScalar || !isBinary(alias) {
		t.Fatal("binary alias not resolved")
	}
	object := &ir.SchemaDecl{Kind: ir.KindObject, Object: &ir.ObjectSchema{Fields: []ir.ObjectField{
		{GoName: "File", WireName: "file", Schema: ir.SchemaRef{Decl: alias}},
		{GoName: "Label", WireName: "label", Schema: ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "string"}}},
	}}}
	objectAlias := &ir.SchemaDecl{Kind: ir.KindAlias, Alias: &ir.SchemaRef{Decl: object}}
	intersection := &ir.SchemaDecl{Kind: ir.KindIntersection, Intersection: &ir.IntersectionSchema{Members: []ir.IntersectionMember{
		{Schema: ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindMap, Element: &ir.SchemaRef{Decl: alias}}}},
		{Schema: ir.SchemaRef{Decl: objectAlias}},
	}}}
	fields := map[string]bool{}
	if !multipartFields(intersection, fields, map[*ir.SchemaDecl]bool{}) || !reflect.DeepEqual(fields, map[string]bool{"file": true, "label": false}) {
		t.Fatalf("multipart fields: %v", fields)
	}
	for _, d := range []*ir.SchemaDecl{nil, cycle, binary, {Kind: ir.KindAlias}, {Kind: ir.KindMap}} {
		if multipartFields(d, map[string]bool{}, map[*ir.SchemaDecl]bool{}) {
			t.Fatalf("unexpected binary fallback: %+v", d)
		}
	}
	if f := field(&ir.SchemaRef{Decl: objectAlias}, "File"); f == nil || f.WireName != "file" {
		t.Fatalf("alias field: %+v", f)
	}
	for _, r := range []*ir.SchemaRef{nil, {}, {Decl: object}} {
		if field(r, "Missing") != nil {
			t.Fatal("found nonexistent field")
		}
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
		{"missing query", &ir.Bundle{Operations: []*ir.Operation{{Name: "Get", Method: "GET", InputSchema: &ir.SchemaRef{}, BuilderPlan: &params.BuilderPlan{HasQuery: true}}}}, "missing Query field"},
		{"missing headers", &ir.Bundle{Operations: []*ir.Operation{{Name: "Get", Method: "GET", InputSchema: &ir.SchemaRef{}, BuilderPlan: &params.BuilderPlan{Headers: []params.HeaderParamPlan{{PropName: "X"}}}}}}, "missing Headers field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Emit(tc.bundle, Options{Package: "sdk"}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
	s := &source{fset: token.NewFileSet()}
	if err := emitHelpers(s, []params.UtilHelperSpec{{ID: "missing"}}); err == nil || err.Error() != "missing helper missing" {
		t.Fatalf("unknown helper: %v", err)
	}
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

func TestEmittedSchemaEdgeCodecs(t *testing.T) {
	text := &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "string"}
	flag := &ir.SchemaDecl{Name: "Flag", ComponentName: "Flag", Kind: ir.KindAlias, Alias: &ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "bool"}}}
	wide := &ir.SchemaDecl{Name: "Wide", Kind: ir.KindObject, Object: &ir.ObjectSchema{StrictRequired: true, AdditionalProperties: &ir.SchemaRef{Decl: text}}}
	for i := range 65 {
		key := fmt.Sprintf("f%d", i)
		wide.Object.Fields = append(wide.Object.Fields, ir.ObjectField{GoName: fmt.Sprintf("F%d", i), WireName: key, Required: true, Schema: ir.SchemaRef{Decl: text}})
		wide.Object.RequiredWireKeys = append(wide.Object.RequiredWireKeys, key)
	}
	wide.Object.RequiredWireKeys = append(wide.Object.RequiredWireKeys, "extra")
	required := &ir.SchemaDecl{Name: "Required", Kind: ir.KindObject, Object: &ir.ObjectSchema{StrictRequired: true, RequiredWireKeys: []string{"name"}, Fields: []ir.ObjectField{{GoName: "Name", WireName: "name", Required: true, Schema: ir.SchemaRef{Decl: text}}}}}
	plain := &ir.SchemaDecl{Name: "Plain", Kind: ir.KindObject, Object: &ir.ObjectSchema{Fields: []ir.ObjectField{{GoName: "Note", WireName: "note", Required: true, Schema: ir.SchemaRef{Decl: text}}}}}
	joined := &ir.SchemaDecl{Name: "Joined", Kind: ir.KindIntersection, Intersection: &ir.IntersectionSchema{Members: []ir.IntersectionMember{{Schema: ir.SchemaRef{Decl: required}, PointerPromoted: true}, {Schema: ir.SchemaRef{Decl: plain}}}}}
	union := &ir.SchemaDecl{Name: "Choice", Kind: ir.KindUnion, Union: &ir.UnionSchema{Members: []ir.SchemaRef{
		{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "int64"}},
		{Decl: &ir.SchemaDecl{Kind: ir.KindArray, Element: &ir.SchemaRef{Decl: text}}},
		{Decl: &ir.SchemaDecl{Kind: ir.KindMap, Element: &ir.SchemaRef{Decl: text}}},
		{Decl: flag},
	}}}
	tagged := &ir.SchemaDecl{Name: "Tagged", Kind: ir.KindObject, Object: &ir.ObjectSchema{Fields: []ir.ObjectField{{GoName: "Tick", WireName: "back`tick", Required: true, Schema: ir.SchemaRef{Decl: text}}}}}
	enum := &ir.SchemaDecl{Name: "Number", Kind: ir.KindEnum, Enum: &ir.EnumSchema{Values: []ir.EnumMember{{GoName: "Number", Type: "number", Raw: jsontext.Value("1")}, {GoName: "Null", Raw: jsontext.Value("null")}}}}
	files, err := Emit(&ir.Bundle{Schemas: []*ir.SchemaDecl{flag, wide, required, plain, joined, union, tagged, enum, {Name: "Unknown"}}}, Options{Package: "sdk"})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	files = append(files, GeneratedFile{Name: "go.mod", Content: []byte("module example.com/emitted\ngo 1.27\n")}, GeneratedFile{Name: "codecs_test.go", Content: []byte(`package sdk
import (
 jsonv2 "encoding/json/v2"
 "fmt"
 "reflect"
 "strings"
 "testing"
)
func TestWideRequired(t *testing.T) {
 values := map[string]string{"extra":"required", "unknown":"retained"}
 for i := range 65 {values[fmt.Sprintf("f%d",i)]="present"}
 raw,err:=jsonv2.Marshal(values);if err!=nil{t.Fatal(err)}
 var value Wide
 if err:=jsonv2.Unmarshal(raw,&value);err!=nil{t.Fatal(err)}
 if value.F64!="present" || !reflect.DeepEqual(value.AdditionalProperties,map[string]string{"extra":"required","unknown":"retained"}){t.Fatalf("%+v",value)}
 for _,key:=range []string{"f64","extra"} {
  delete(values,key);raw,err=jsonv2.Marshal(values);if err!=nil{t.Fatal(err)}
  if err:=jsonv2.Unmarshal(raw,&value);err==nil||!strings.Contains(err.Error(),key){t.Fatalf("missing %s: %v",key,err)}
  values[key]="present"
 }
}
func TestUnionWrappers(t *testing.T) {
 for _,tc:=range []struct{raw string;want any}{{"42",ChoiceCase1{Value:42}},{"[\"x\"]",ChoiceCase2{Value:[]string{"x"}}},{"{\"a\":\"x\"}",ChoiceCase3{Value:map[string]string{"a":"x"}}},{"true",ChoiceCase4{Value:true}}} {
  var value Choice
  if err:=jsonv2.Unmarshal([]byte(tc.raw),&value);err!=nil{t.Fatal(err)}
  if !reflect.DeepEqual(value.Value,tc.want){t.Fatalf("got %#v, want %#v",value.Value,tc.want)}
  raw,err:=jsonv2.Marshal(value);if err!=nil||string(raw)!=tc.raw{t.Fatalf("round trip: %s, %v",raw,err)}
 }
}
func TestIntersectionAndTags(t *testing.T) {
 var value Joined
 if err:=jsonv2.Unmarshal([]byte("{\"name\":\"ok\",\"note\":\"n\"}"),&value);err!=nil{t.Fatal(err)}
 if value.Required==nil||value.Name!="ok"||value.Note!="n"{t.Fatalf("%+v",value)}
 raw,err:=jsonv2.Marshal(value);if err!=nil{t.Fatal(err)}
 var fields map[string]string
 if err:=jsonv2.Unmarshal(raw,&fields);err!=nil||!reflect.DeepEqual(fields,map[string]string{"name":"ok","note":"n"}){t.Fatalf("%s, %v",raw,err)}
 tag:=reflect.TypeFor[Tagged]().Field(0).Tag.Get("json")
 if tag!="back"+string(rune(96))+"tick"{t.Fatalf("tag escaping: %q",tag)}
 if Number2!=1{t.Fatal(Number2)}
}
`)})
	for _, file := range files {
		if err := os.WriteFile(filepath.Join(dir, file.Name), file.Content, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-count=1", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated codecs: %v\n%s", err, output)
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
