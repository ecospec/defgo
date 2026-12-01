package ir

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"github.com/defjs/defgo/cmd/defgo/internal/loader"
)

func loadFixture(t *testing.T, name string) *loader.Spec {
	t.Helper()
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Input: "../loader/testdata/" + name + ".yaml"})
	if s == nil || len(ds) > 0 {
		t.Fatalf("load: %v", ds)
	}
	return s
}
func declaration(t *testing.T, b *Bundle, name string) *SchemaDecl {
	t.Helper()
	for _, d := range b.Schemas {
		if d.Name == name {
			return d
		}
	}
	t.Fatalf("missing declaration %s", name)
	return nil
}
func field(t *testing.T, d *SchemaDecl, name string) ObjectField {
	t.Helper()
	if d.Object == nil {
		t.Fatalf("%s isn't an object: %+v", d.Name, d)
	}
	for _, f := range d.Object.Fields {
		if f.WireName == name {
			return f
		}
	}
	t.Fatalf("missing %s.%s", d.Name, name)
	return ObjectField{}
}
func hasCode(ds []diag.Diagnostic, code diag.Code) bool {
	return slices.ContainsFunc(ds, func(d diag.Diagnostic) bool { return d.Code == code })
}
func TestOpenAPI30StrategiesAndNullability(t *testing.T) {
	s := loadFixture(t, "openapi30")
	b, ds := Lower(s, LoweringOptions{StrictRequired: true, ErrorStrategy: ErrorStrategyUnion})
	for _, code := range []diag.Code{diag.CLI_UNSUPPORTED_WEBHOOKS, diag.CLI_UNSUPPORTED_COOKIE_PARAM, diag.CLI_GET_HEAD_BODY_IGNORED, diag.CLI_DUPLICATE_OPERATION_NAME, diag.CLI_UNSUPPORTED_PATH_TEMPLATE, diag.CLI_MIXED_2XX_RESPONSE} {
		if !hasCode(ds, code) {
			t.Errorf("missing %s in %v", code, ds)
		}
	}
	if len(b.Operations) != 3 {
		t.Fatalf("operations: %+v", b.Operations)
	}
	op := b.Operations[0]
	if op.Name != "GetOrderID" || op.Group != "order-api" || op.PathTemplate != "/orders/:orderId" || op.OutputSchema != nil || op.Mixed2xxNote == "" || op.ErrorSchema == nil || op.InputSchema == nil || !op.BuilderPlan.QueryRequired {
		t.Fatalf("%+v", op)
	}
	if op.ErrorSchema.Decl.Kind != KindDiscriminatedUnion {
		t.Fatalf("%+v", op.ErrorSchema.Decl)
	}
	union := op.ErrorSchema.Decl.DiscriminatedUnion
	if union.TagWireName != "kind" || union.TagFieldName != "Kind" || len(union.Variants) != 2 || union.Variants[0].DiscriminatorValues[0] != "missing" {
		t.Fatalf("%+v", union)
	}
	if b.Operations[1].Name != "GetOrderID2" || b.Operations[1].BuilderPlan.HasBody || b.Operations[2].BodySchema != nil {
		t.Fatal(b.Operations)
	}
	record := declaration(t, b, "Record")
	if !record.Object.StrictRequired || !reflect.DeepEqual(record.Object.RequiredWireKeys, []string{"id", "nullableRequired", "when"}) || record.FileKey != "order-api" {
		t.Fatalf("%+v", record)
	}
	tests := []struct {
		name, goType, tag string
		nullability       Nullability
	}{{"id", "int32", `json:"id"`, FieldRequiredValue}, {"optional", "*string", `json:"optional,omitzero"`, FieldOptionalOmit}, {"patch", "defgo.Patch[string]", `json:"patch,omitzero"`, FieldOptionalPatch}, {"nullableRequired", "*string", `json:"nullableRequired"`, FieldRequiredNullable}, {"when", "time.Time", `json:"when"`, FieldRequiredValue}}
	for _, tt := range tests {
		f := field(t, record, tt.name)
		if f.GoType() != tt.goType || f.JSONTag() != tt.tag || f.Nullability != tt.nullability {
			t.Errorf("%s: %s %s %d", tt.name, f.GoType(), f.JSONTag(), f.Nullability)
		}
	}
	if declaration(t, b, "Combined").Kind != KindIntersection || declaration(t, b, "Combined").FileKey != "shared" || len(declaration(t, b, "Status").Enum.Values) != 2 {
		t.Fatal("unreferenced declarations")
	}
	split, ds := Lower(s, LoweringOptions{Mixed2xxStrategy: Mixed2xxSplit, ErrorStrategy: ErrorStrategyNone})
	if len(split.Operations) != 4 || split.Operations[0].OutputSchema == nil || split.Operations[0].ErrorSchema != nil || split.Operations[1].OutputSchema != nil || split.Operations[1].Name != "GetOrderIDNoContent" || !hasCode(ds, diag.CLI_MIXED_2XX_RESPONSE) {
		t.Fatal(split.Operations, ds)
	}
	if !reflect.DeepEqual(split.Operations[0].SuccessStatuses, []string{"200"}) || !reflect.DeepEqual(split.Operations[1].SuccessStatuses, []string{"204"}) {
		t.Fatal("split status filtering")
	}
	if declaration(t, split, "Record").Object.StrictRequired {
		t.Fatal("options mutated original")
	}
}
func Test31FidelityAndCycles(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi31"), LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	data := declaration(t, b, "Data")
	if f := field(t, data, "maybe"); f.Nullability != FieldOptionalPatch || f.GoType() != "defgo.Patch[string]" {
		t.Fatal(f, f.GoType())
	}
	if f := field(t, data, "count"); f.Nullability != FieldOptionalPatch || f.GoType() != "defgo.Patch[int64]" {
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
	if f := field(t, data, "flexible"); f.Schema.Decl.Kind != KindUnion || !f.Nullable {
		t.Fatal(f)
	}
	node := declaration(t, b, "CategoryNode")
	if !node.Recursive || !field(t, node, "parent").PointerPromoted || field(t, node, "parent").GoType() != "*CategoryNode" {
		t.Fatal(node)
	}
	for _, name := range []string{"children", "meta"} {
		if field(t, node, name).PointerPromoted {
			t.Fatalf("%s promoted", name)
		}
	}
	if field(t, node, "children").GoType() != "[]CategoryNode" || field(t, node, "meta").GoType() != "map[string]CategoryNode" {
		t.Fatal("indirection lost")
	}
	if tree := declaration(t, b, "Tree"); !tree.Recursive || field(t, tree, "children").PointerPromoted || b.Cycles.NonObjectCycles["Tree"] {
		t.Fatal(tree)
	}
	if !field(t, declaration(t, b, "A"), "b").PointerPromoted || !field(t, declaration(t, b, "B"), "a").PointerPromoted {
		t.Fatal("mutual recursion not promoted")
	}
	if b.Operations[0].SSE.Events[0].Name != "message" || b.Operations[0].SSE.Events[0].Schema.GoType() != "string" {
		t.Fatal(b.Operations[0])
	}
}
func TestNullableRecursiveFields(t *testing.T) {
	type testCase struct {
		name, schema, valueType string
		componentNullable       bool
		promoted                bool
	}
	tests := []testCase{
		{"nullable-component", "{$ref: '#/components/schemas/Node'}", "*NullableNode", true, true},
		{"nullable-sibling", "{$ref: '#/components/schemas/Node', nullable: true}", "*Node", false, true},
		{"x-nullable-sibling", "{$ref: '#/components/schemas/Node', x-nullable: true}", "*Node", false, true},
		{"nullable-array", "{type: array, nullable: true, items: {$ref: '#/components/schemas/Node'}}", "[]Node", false, false},
		{"nullable-map", "{type: object, nullable: true, additionalProperties: {$ref: '#/components/schemas/Node'}}", "map[string]Node", false, false},
	}
	for _, mode := range []string{"oneOf", "anyOf"} {
		for _, shape := range []struct{ name, schema, valueType string }{
			{"ref", "{$ref: '#/components/schemas/Node'}", "*Node"},
			{"array", "{type: array, items: {$ref: '#/components/schemas/Node'}}", "[]Node"},
			{"map", "{type: object, additionalProperties: {$ref: '#/components/schemas/Node'}}", "map[string]Node"},
		} {
			tests = append(tests, testCase{mode + "-" + shape.name, fmt.Sprintf("{%s: [%s, {type: 'null'}]}", mode, shape.schema), shape.valueType, false, shape.name == "ref"})
		}
	}
	tests = append(tests, testCase{"nested-alias-array", "{oneOf: [{anyOf: [{type: array, items: {$ref: '#/components/schemas/Node'}}, {type: 'null'}]}, {type: 'null'}]}", "[]Node", false, false})
	for _, version := range []string{"3.0.3", "3.1.0"} {
		for _, tt := range tests {
			t.Run(version+"/"+tt.name, func(t *testing.T) {
				name := "Node"
				if tt.componentNullable {
					name = "NullableNode"
				}
				source := fmt.Sprintf(`openapi: %s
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
`, version, name, tt.componentNullable, strings.ReplaceAll(tt.schema, "/Node", "/"+name), name, name)
				s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
				if s == nil || len(ds) > 0 {
					t.Fatalf("load: %v", ds)
				}
				if s.Schemas[0].Nullable != tt.componentNullable {
					t.Fatal("reference sibling nullability mutated the target")
				}
				b, ds := Lower(s, LoweringOptions{})
				if len(ds) > 0 {
					t.Fatal(ds)
				}
				node := declaration(t, b, name)
				if !node.Recursive {
					t.Fatal("self-reference not recognized")
				}
				f := field(t, node, "parent")
				want := "defgo.Patch[" + tt.valueType + "]"
				if f.Nullability != FieldOptionalPatch || f.PointerPromoted != tt.promoted || f.GoType() != want {
					t.Errorf("parent: nullability=%v promoted=%t type=%s; want patch, %t, %s", f.Nullability, f.PointerPromoted, f.GoType(), tt.promoted, want)
				}
				if f := field(t, node, "requiredParent"); f.Nullability != FieldRequiredNullable || f.PointerPromoted || f.GoType() != "*"+name {
					t.Errorf("required nullable reference: %+v, type=%s", f, f.GoType())
				}
				if !tt.componentNullable {
					if f := field(t, node, "plain"); f.Nullability != FieldOptionalOmit || f.PointerPromoted || f.GoType() != "*Node" {
						t.Errorf("plain reference affected by nullable sibling: %+v, type=%s", f, f.GoType())
					}
				}
				// Model Patch's by-value storage so invalid recursive instantiations fail.
				code := "package defgo\ntype Patch[T any] struct { val T }\ntype " + name + " struct {\n"
				for _, f := range node.Object.Fields {
					code += f.GoName + " " + strings.TrimPrefix(f.GoType(), "defgo.") + "\n"
				}
				code += "}\n"
				fset := token.NewFileSet()
				file, err := parser.ParseFile(fset, "recursive.go", code, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := new(types.Config).Check("defgo", fset, []*ast.File{file}, nil); err != nil {
					t.Errorf("invalid recursive Go types: %v\n%s", err, code)
				}
			})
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

func Test32SSEQueryStringAndAdditionalMethod(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi32"), LoweringOptions{})
	if len(b.Operations) != 4 || b.Operations[0].SSE == nil {
		t.Fatal(b.Operations)
	}
	events := b.Operations[0].SSE.Events
	if len(events) != 2 || events[0].Name != "created" || events[1].Name != "deleted" || events[0].Schema.Decl.Kind != KindObject {
		t.Fatal(events)
	}
	search := b.Operations[1]
	if search.Method != "QUERY" || search.BuilderPlan.QueryString == nil || !search.BuilderPlan.QueryRequired || len(search.Parameters) != 1 {
		t.Fatal(search)
	}
	for _, op := range b.Operations[2:] {
		if op.BuilderPlan.QueryString != nil {
			t.Fatal(op)
		}
	}
	count := 0
	for _, d := range ds {
		if d.Code == diag.CLI_UNSUPPORTED_QUERYSTRING_PARAM {
			count++
		}
	}
	if count != 2 {
		t.Fatal(ds)
	}
}
func TestSwaggerLowering(t *testing.T) {
	b, ds := Lower(loadFixture(t, "swagger"), LoweringOptions{})
	if len(ds) > 0 || len(b.Operations) != 3 {
		t.Fatal(ds)
	}
	op := b.Operations[0]
	if op.BodySchema == nil || op.OutputSchema == nil || op.OutputSchema.Decl.Name != "Pet" || op.BuilderPlan.QueryFields[0].Style != "pipeDelimited" || !op.BuilderPlan.QueryFields[1].Explode {
		t.Fatal(op)
	}
	if len(b.UtilClosure) == 0 || b.Operations[1].BodySchema.Decl.Kind != KindObject {
		t.Fatal(b)
	}
}
func TestAliasCycleFallback(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    AliasA: {$ref: '#/components/schemas/AliasB'}
    AliasB: {$ref: '#/components/schemas/AliasA'}
    Self: {$ref: '#/components/schemas/Self'}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) != 3 || !hasCode(ds, diag.CLI_UNSUPPORTED_NON_OBJECT_CYCLE) {
		t.Fatal(ds)
	}
	for _, name := range []string{"AliasA", "AliasB", "Self"} {
		d := declaration(t, b, name)
		if d.Kind != KindUnknown || d.GoTypeHint != "jsontext.Value" || !d.Recursive {
			t.Fatal(d)
		}
	}
}
func TestSelectorsAndDeterminism(t *testing.T) {
	s := loadFixture(t, "openapi30")
	b, _ := Lower(s, LoweringOptions{Include: []string{"POST /orders/{order_id}", "headOrder"}, Exclude: []string{"headOrder"}})
	if len(b.Operations) != 1 || b.Operations[0].Method != "POST" {
		t.Fatal(b.Operations)
	}
	b2, _ := Lower(s, LoweringOptions{Include: []string{"POST /orders/{order_id}"}})
	names := func(b *Bundle) []string {
		out := []string{}
		for _, d := range b.Schemas {
			out = append(out, d.Name+":"+d.FileKey)
		}
		return out
	}
	if !reflect.DeepEqual(names(b), names(b2)) {
		t.Fatal(names(b), names(b2))
	}
}
func TestErrorUnionsAndSSEFallback(t *testing.T) {
	for _, version := range []string{"3.0.3", "3.1.0"} {
		source := fmt.Sprintf(`openapi: %s
info: {title: T, version: '1'}
paths:
  /events:
    get:
      operationId: watch
      responses:
        '200': {description: stream, content: {text/event-stream: {schema: {type: object, properties: {value: {type: string}}}}}}
        '400': {description: bad, content: {application/json: {schema: {type: string}}}}
        '500': {description: down, content: {application/problem+json: {schema: {type: integer}}}}
        default: {description: fallback, content: {application/json: {schema: {type: boolean}}}}
`, version)
		s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
		if len(ds) > 0 {
			t.Fatal(ds)
		}
		b, ds := Lower(s, LoweringOptions{ErrorStrategy: ErrorStrategyUnion})
		if len(ds) > 0 {
			t.Fatal(ds)
		}
		op := b.Operations[0]
		if op.ErrorSchema.Decl.Name != "WatchError" || op.ErrorSchema.Decl.Kind != KindUnion || len(op.ErrorSchema.Decl.Union.Members) != 3 || op.SSE.Events[0].Schema.Decl.Name != "WatchMessageEvent" {
			t.Fatal(op)
		}
	}
}
func TestNoValidationTagsAndScalars(t *testing.T) {
	for _, tc := range []struct{ typ, format, want string }{{"string", "date-time", "time.Time"}, {"string", "byte", "[]byte"}, {"string", "binary", "[]byte"}, {"integer", "int32", "int32"}, {"integer", "int64", "int64"}, {"number", "float", "float32"}, {"number", "double", "float64"}, {"boolean", "", "bool"}, {"unknown", "", "jsontext.Value"}} {
		s := &loader.Spec{Schemas: []*loader.Schema{{ComponentName: "Scalar", Types: []string{tc.typ}, Format: tc.format, Constraints: []string{"minimum: 5", "pattern: [A-Z]"}}}}
		b, ds := Lower(s, LoweringOptions{})
		if len(ds) > 0 || b.Schemas[0].GoTypeHint != tc.want {
			t.Fatal(tc, b, ds)
		}
	}
	for _, required := range []bool{false, true} {
		for _, nullable := range []bool{false, true} {
			f := ObjectField{WireName: "when", Required: required, Nullable: nullable, Nullability: FieldNullability(required, nullable)}
			if strings.Contains(f.JSONTag(), "format") {
				t.Fatal(f)
			}
		}
	}
}

func TestInlineSSEEventNamesAndEnumCollisions(t *testing.T) {
	source := `openapi: 3.2.0
info: {title: T, version: '1'}
paths:
  /events:
    get:
      operationId: watch
      responses:
        '200':
          description: stream
          content:
            text/event-stream:
              itemSchema:
                oneOf:
                  - {type: object, properties: {kind: {const: ping}}}
                  - {type: object, properties: {kind: {const: pong}}}
                discriminator: {propertyName: kind}
components:
  schemas:
    Status: {type: string, enum: [a, a2, a, a-2]}
    Freeform: {type: object}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	events := b.Operations[0].SSE.Events
	if events[0].Name != "ping" || events[0].Schema.Decl.Name != "WatchPingEvent" || events[1].Name != "pong" {
		t.Fatal(events)
	}
	seen := map[string]bool{}
	for _, v := range declaration(t, b, "Status").Enum.Values {
		if seen[v.GoName] {
			t.Fatal("duplicate enum constant", v.GoName)
		}
		seen[v.GoName] = true
	}
	if declaration(t, b, "Freeform").Kind != KindUnknown {
		t.Fatal("freeform values must be retained")
	}
}
func TestInputWrapperAndDependencyOrder(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths:
  /{path}:
    post:
      operationId: create
      parameters:
        - {name: path, in: path, required: true, schema: {type: string}}
        - {name: q, in: query, schema: {type: array, items: {type: string}}}
      requestBody: {content: {application/json: {schema: {type: string}}}}
      responses: {'204': {description: ok}}
components:
  schemas:
    Outer: {type: object, required: [inner], properties: {inner: {$ref: '#/components/schemas/Inner'}}}
    Inner: {type: object, properties: {name: {type: string}}}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	op := b.Operations[0]
	if op.BuilderPlan.PathWrapperProp != "Path" || field(t, op.InputSchema.Decl, "Path").Schema.Decl.Object == nil || len(b.UtilClosure) != 0 {
		t.Fatal(op)
	}
	positions := map[string]int{}
	for i, d := range b.Schemas {
		positions[d.Name] = i
	}
	if positions["Inner"] >= positions["Outer"] {
		t.Fatal(positions)
	}
}

func TestNullableObjectParameterNeedsHelper(t *testing.T) {
	s := &loader.Spec{Paths: []loader.Path{{Path: "/", Operations: []loader.Operation{{Method: "GET", Parameters: []loader.Parameter{{Name: "filter", In: "query", Schema: &loader.Schema{AnyOf: []*loader.Schema{{Types: []string{"object"}}, {Types: []string{"null"}}}, Nullable: true}}}}}}}}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 || !b.Operations[0].BuilderPlan.NeedsCustomQuery || len(b.UtilClosure) == 0 {
		t.Fatal(b, ds)
	}
}

func TestImplicitPathParameters(t *testing.T) {
	for _, segment := range []string{"order_id", "query", "headers", "body", "path"} {
		t.Run(segment, func(t *testing.T) {
			source := fmt.Sprintf(`openapi: 3.1.0
info: {title: T, version: '1'}
paths:
  /orders/{%s}/{%s}/{version}:
    parameters:
      - {name: version, in: path, required: true, style: label, schema: {type: integer}}
    get:
      operationId: getOrder
      parameters:
        - {name: %s, in: query, schema: {type: boolean}}
      responses: {'204': {description: ok}}
`, segment, segment, segment)
			s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
			if s == nil || len(ds) != 0 {
				t.Fatal(ds)
			}
			b, ds := Lower(s, LoweringOptions{})
			if len(ds) != 0 || len(b.Operations) != 1 {
				t.Fatal(b, ds)
			}
			op := b.Operations[0]
			if len(op.BuilderPlan.PathParams) != 2 || len(op.Parameters) != 3 || op.InputSchema == nil || op.InputSchema.Decl.Name != "GetOrderInput" {
				t.Fatalf("%+v", op)
			}
			explicit, implicit := op.BuilderPlan.PathParams[0], op.BuilderPlan.PathParams[1]
			if explicit.RawName != "version" || explicit.Style != "label" || op.Parameters[0].Schema.GoType() != "int64" || implicit.RawName != segment || implicit.Style != "simple" || implicit.Explode || implicit.NeedsSerializer {
				t.Fatalf("path plans: %+v, parameters: %+v", op.BuilderPlan.PathParams, op.Parameters)
			}
			p := op.Parameters[2]
			if p.Name != segment || p.In != "path" || p.PropName != implicit.PropName || !p.Required || p.Schema.GoType() != "string" {
				t.Fatalf("implicit parameter: %+v", p)
			}
			input := op.InputSchema.Decl
			if segment != "order_id" {
				if op.BuilderPlan.PathWrapperProp != "Path" {
					t.Fatal("missing path wrapper")
				}
				wrapper := field(t, input, "Path")
				if !wrapper.Required {
					t.Fatal(wrapper)
				}
				input = wrapper.Schema.Decl
			} else if op.BuilderPlan.PathWrapperProp != "" {
				t.Fatal("unexpected path wrapper")
			}
			f := field(t, input, implicit.PropName)
			if !f.Required || f.GoType() != "string" || f.Nullability != FieldRequiredValue {
				t.Fatal(f)
			}
			if len(s.Paths[0].Parameters) != 1 || len(s.Paths[0].Operations[0].Parameters) != 1 {
				t.Fatal("source parameters mutated")
			}
			again, ds := Lower(s, LoweringOptions{})
			if len(ds) != 0 || !reflect.DeepEqual(b, again) {
				t.Fatal("repeated lowering changed the result", ds)
			}
		})
	}
}

func TestDiscriminatorConstFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema *loader.Schema
		values []string
		event  string
	}{
		{name: "nil", event: "message1"},
		{name: "ref", schema: &loader.Schema{Ref: "#/components/schemas/Tag", Target: &loader.Schema{HasConst: true, Const: "ping"}}, values: []string{"ping"}, event: "ping"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			union := &loader.Schema{
				ComponentName: "Event",
				Discriminator: &loader.Discriminator{PropertyName: "kind"},
				OneOf:         []*loader.Schema{{Types: []string{"object"}, Properties: []loader.Property{{Name: "kind", Schema: tc.schema}}}},
			}
			s := &loader.Spec{Schemas: []*loader.Schema{union}, Paths: []loader.Path{{Path: "/events", Operations: []loader.Operation{{Method: "GET", Responses: []loader.Response{{Status: "200", Content: []loader.MediaType{{Name: "text/event-stream", Schema: union}}}}}}}}}
			b, ds := Lower(s, LoweringOptions{})
			if len(ds) != 0 {
				t.Fatal(ds)
			}
			variants := declaration(t, b, "Event").DiscriminatedUnion.Variants
			if len(variants) != 1 || !reflect.DeepEqual(variants[0].DiscriminatorValues, tc.values) {
				t.Fatalf("variants: %+v", variants)
			}
			events := b.Operations[0].SSE.Events
			if len(events) != 1 || events[0].Name != tc.event {
				t.Fatalf("events: %+v", events)
			}
		})
	}
}

func TestEmitterMetadataAndPackageNames(t *testing.T) {
	body := &loader.Schema{Types: []string{"string"}}
	spec := &loader.Spec{Paths: []loader.Path{{Path: "/", Operations: []loader.Operation{
		{OperationID: "item", Tags: []string{"first"}, Method: "POST", RequestBody: &loader.RequestBody{Content: []loader.MediaType{{Name: "text/plain", Schema: body}, {Name: "application/json", Schema: body}}}},
		{OperationID: "item", Tags: []string{"second"}, Method: "GET"},
	}}}}
	bundle, ds := Lower(spec, LoweringOptions{})
	if bundle.Operations[0].BodyMediaType != "application/json" {
		t.Fatal(bundle.Operations[0].BodyMediaType)
	}
	if bundle.Operations[1].Name != "Item2" || !hasCode(ds, diag.CLI_DUPLICATE_OPERATION_NAME) {
		t.Fatal(bundle.Operations[1], ds)
	}
	for _, schema := range bundle.Schemas {
		for _, op := range bundle.Operations {
			if schema.Name == op.Name {
				t.Fatal("package name collision")
			}
		}
	}
}
