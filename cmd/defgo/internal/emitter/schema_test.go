package emitter

import (
	"encoding/json/jsontext"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/ir"
)

func TestSchemaInspectionEdges(t *testing.T) {
	plain := &ir.SchemaDecl{Kind: ir.KindObject, Object: &ir.ObjectSchema{}}
	strict := &ir.SchemaDecl{Kind: ir.KindObject, Object: &ir.ObjectSchema{StrictRequired: true, RequiredWireKeys: []string{"id"}}}
	binary := &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "[]byte"}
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
