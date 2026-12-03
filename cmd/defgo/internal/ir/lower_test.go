package ir

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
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
	for _, code := range []diag.Code{
		diag.CLI_UNSUPPORTED_WEBHOOKS,
		diag.CLI_UNSUPPORTED_COOKIE_PARAM,
		diag.CLI_UNSUPPORTED_PARAM_STYLE,
		diag.CLI_GET_HEAD_BODY_IGNORED,
		diag.CLI_DUPLICATE_OPERATION_NAME,
		diag.CLI_UNSUPPORTED_PATH_TEMPLATE,
		diag.CLI_MIXED_2XX_RESPONSE,
	} {
		if !hasCode(ds, code) {
			t.Errorf("missing %s in %v", code, ds)
		}
	}
	if len(b.Operations) != 3 {
		t.Fatalf("operations: %+v", b.Operations)
	}
	op := b.Operations[0]
	if op.Name != "GetOrderID" || op.Group != "order-api" || op.PathTemplate != "/orders/:orderId" || op.OutputSchema != nil || op.Mixed2xxNote == "" || op.ErrorSchema == nil || op.InputSchema == nil || len(op.BuilderPlan.Headers) != 1 {
		t.Fatalf("%+v", op)
	}
	inputDecl := op.InputSchema.Decl
	if inputDecl.Object.StrictRequired || field(t, inputDecl, "order_id").StructTag() != `path:"orderId"` || field(t, inputDecl, "X-Trace").StructTag() != `header:"X-Trace"` || field(t, inputDecl, "Body").StructTag() != `body:"json"` {
		t.Fatalf("flat input fields = %+v", inputDecl.Object.Fields)
	}
	if op.ErrorSchema.Decl.Kind != KindDiscriminatedUnion {
		t.Fatalf("%+v", op.ErrorSchema.Decl)
	}
	union := op.ErrorSchema.Decl.DiscriminatedUnion
	if union.TagWireName != "kind" || union.TagFieldName != "Kind" || len(union.Variants) != 2 || union.Variants[0].DiscriminatorValues[0] != "missing" {
		t.Fatalf("%+v", union)
	}
	if b.Operations[1].Name != "GetOrderID2" || b.Operations[2].BodySchema != nil {
		t.Fatal(b.Operations)
	}
	record := declaration(t, b, "Record")
	if !record.Object.StrictRequired || !reflect.DeepEqual(record.Object.RequiredWireKeys, []string{"id", "nullableRequired", "when"}) || record.FileKey != "order-api" {
		t.Fatalf("%+v", record)
	}
	tests := []struct {
		name, goType, tag string
		nullability       Nullability
	}{
		{"id", "int32", `json:"id"`, FieldRequiredValue},
		{"optional", "*string", `json:"optional,omitzero"`, FieldOptionalOmit},
		{"patch", "*string", `json:"patch,omitzero"`, FieldOptionalOmit},
		{"nullableRequired", "*string", `json:"nullableRequired"`, FieldRequiredNullable},
		{"when", "time.Time", `json:"when"`, FieldRequiredValue},
	}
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

func Test31SSELowering(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi31"), LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	if b.Operations[0].SSE.Events[0].Name != "message" || b.Operations[0].SSE.Events[0].Schema.GoType() != "string" {
		t.Fatal(b.Operations[0])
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
	if search.Method != "QUERY" || search.InputSchema != nil || len(search.Parameters) != 0 {
		t.Fatal(search)
	}
	mixed := b.Operations[3]
	if mixed.InputSchema == nil || field(t, mixed.InputSchema.Decl, "q").StructTag() != `query:"q,omitzero"` {
		t.Fatal(mixed)
	}
	count := 0
	for _, d := range ds {
		if d.Code == diag.CLI_UNSUPPORTED_QUERYSTRING_PARAM {
			count++
		}
	}
	if count != 3 {
		t.Fatal(ds)
	}
}

func TestSwaggerLowering(t *testing.T) {
	b, ds := Lower(loadFixture(t, "swagger"), LoweringOptions{})
	if len(ds) != 1 || ds[0].Code != diag.CLI_UNSUPPORTED_PARAM_STYLE || len(b.Operations) != 3 {
		t.Fatalf("ops=%d ds=%v", len(b.Operations), ds)
	}
	op := b.Operations[0]
	if op.BodySchema == nil || op.OutputSchema == nil || op.OutputSchema.Decl.Name != "Pet" || len(op.BuilderPlan.QueryFields) != 1 || op.BuilderPlan.QueryFields[0].WireName != "ids" {
		t.Fatal(op)
	}
	if field(t, b.Operations[1].InputSchema.Decl, "Body").StructTag() != `body:"multipart"` {
		t.Fatal(b.Operations[1].InputSchema.Decl.Object.Fields)
	}
	if field(t, b.Operations[2].InputSchema.Decl, "Body").StructTag() != `body:"form"` {
		t.Fatal(b.Operations[2].InputSchema.Decl.Object.Fields)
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

func TestInlineSSEEventNames(t *testing.T) {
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
}

func TestSSEDiscriminatorConstFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema *loader.Schema
		event  string
	}{
		{name: "nil", event: "message1"},
		{name: "ref", schema: &loader.Schema{Ref: "#/components/schemas/Tag", Target: &loader.Schema{HasConst: true, Const: "ping"}}, event: "ping"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			union := &loader.Schema{
				ComponentName: "Event",
				Discriminator: &loader.Discriminator{PropertyName: "kind"},
				OneOf:         []*loader.Schema{{Types: []string{"object"}, Properties: []loader.Property{{Name: "kind", Schema: tc.schema}}}},
			}
			s := &loader.Spec{
				Schemas: []*loader.Schema{union},
				Paths:   []loader.Path{{Path: "/events", Operations: []loader.Operation{{Method: "GET", Responses: []loader.Response{{Status: "200", Content: []loader.MediaType{{Name: "text/event-stream", Schema: union}}}}}}}},
			}
			b, ds := Lower(s, LoweringOptions{})
			if len(ds) != 0 {
				t.Fatal(ds)
			}
			events := b.Operations[0].SSE.Events
			if len(events) != 1 || events[0].Name != tc.event {
				t.Fatalf("events: %+v", events)
			}
		})
	}
}

func TestFlatInputAndParameterShapes(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths:
  /{path}/{body}:
    post:
      operationId: create
      parameters:
        - {name: path, in: path, required: true, schema: {type: string}}
        - {name: body, in: path, required: true, schema: {type: string}}
        - {name: q, in: query, schema: {type: array, items: {type: string}}}
      requestBody: {content: {application/json: {schema: {type: string}}}}
      responses: {'204': {description: ok}}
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
	decl := op.InputSchema.Decl
	if field(t, decl, "path").StructTag() != `path:"path"` || field(t, decl, "body").GoName != "Body2" || field(t, decl, "body").StructTag() != `path:"body"` || field(t, decl, "q").StructTag() != `query:"q,omitzero"` || field(t, decl, "Body").StructTag() != `body:"json,omitzero"` {
		t.Fatalf("unexpected flat input fields: %+v", decl.Object.Fields)
	}

	// Parameter shape filtering & union/binary/cycle checks
	cyclic := &loader.Schema{Types: []string{"string"}}
	cyclic.AnyOf = []*loader.Schema{cyclic}
	unionArray := &loader.Schema{OneOf: []*loader.Schema{{Types: []string{"array"}, Items: &loader.Schema{Types: []string{"string"}}}, {Types: []string{"null"}}}}
	nestedArray := &loader.Schema{Types: []string{"array"}, Items: &loader.Schema{Types: []string{"object"}}}
	multiType := &loader.Schema{Types: []string{"string", "integer"}}
	multiUnion := &loader.Schema{OneOf: []*loader.Schema{{Types: []string{"string"}}, {Types: []string{"integer"}}}}
	binary := &loader.Schema{Types: []string{"string"}, Format: "binary"}
	s2 := &loader.Spec{Paths: []loader.Path{{Path: "/shapes/{id}", Operations: []loader.Operation{{Method: "GET", Parameters: []loader.Parameter{
		{Name: "id", In: "path", Required: true, Schema: &loader.Schema{Types: []string{"unknown"}}},
		{Name: "filter", In: "query", Schema: &loader.Schema{AnyOf: []*loader.Schema{{Types: []string{"object"}}, {Types: []string{"null"}}}, Nullable: true}},
		{Name: "empty", In: "query", Schema: nil},
		{Name: "emptyObj", In: "query", Schema: &loader.Schema{}},
		{Name: "cyc", In: "query", Schema: cyclic},
		{Name: "nested", In: "query", Schema: nestedArray},
		{Name: "multi", In: "query", Schema: multiType},
		{Name: "union", In: "query", Schema: multiUnion},
		{Name: "bin", In: "query", Schema: binary},
		{Name: "badScalar", In: "query", Schema: &loader.Schema{Types: []string{"file"}}},
		{Name: "arr", In: "query", Schema: unionArray},
	}}}}}}
	b2, ds2 := Lower(s2, LoweringOptions{})
	op2 := b2.Operations[0]
	if op2.InputSchema == nil || field(t, op2.InputSchema.Decl, "id").GoType() != "string" || field(t, op2.InputSchema.Decl, "arr").GoType() != "*[]string" || len(op2.InputSchema.Decl.Object.Fields) != 2 {
		t.Fatalf("unexpected filtered shape fields: %+v ds=%v", op2.InputSchema, ds2)
	}
	if !hasCode(ds2, diag.CLI_UNSUPPORTED_PARAM_STYLE) {
		t.Fatalf("expected style/shape warnings: %v", ds2)
	}

	// Non-object path type falling back after lowering
	s3 := &loader.Spec{Paths: []loader.Path{{Path: "/x/{id}", Operations: []loader.Operation{{Method: "GET", Parameters: []loader.Parameter{
		{Name: "id", In: "path", Required: true, Schema: &loader.Schema{Types: []string{"file"}}},
	}}}}}}
	b3, ds3 := Lower(s3, LoweringOptions{})
	if field(t, b3.Operations[0].InputSchema.Decl, "id").GoType() != "string" || !hasCode(ds3, diag.CLI_UNSUPPORTED_PARAM_STYLE) {
		t.Fatalf("expected fallback string path param: %+v ds=%v", b3.Operations[0].InputSchema, ds3)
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
			if len(ds) != 1 || ds[0].Code != diag.CLI_UNSUPPORTED_PARAM_STYLE || len(b.Operations) != 1 {
				t.Fatal(b, ds)
			}
			op := b.Operations[0]
			if len(op.BuilderPlan.PathParams) != 2 || len(op.Parameters) != 3 || op.InputSchema == nil || op.InputSchema.Decl.Name != "GetOrderInput" {
				t.Fatalf("%+v", op)
			}
			explicit, implicit := op.BuilderPlan.PathParams[0], op.BuilderPlan.PathParams[1]
			if explicit.RawName != "version" || !explicit.FallbackString || op.Parameters[0].Schema.GoType() != "string" || implicit.RawName != segment || implicit.FallbackString {
				t.Fatalf("path plans: %+v, parameters: %+v", op.BuilderPlan.PathParams, op.Parameters)
			}
			p := op.Parameters[1]
			if p.Name != segment || p.In != "path" || p.PropName != implicit.PropName || !p.Required || p.Schema.GoType() != "string" {
				t.Fatalf("implicit parameter: %+v", p)
			}
			input := op.InputSchema.Decl
			f := field(t, input, segment)
			if f.GoName != implicit.PropName || !f.Required || f.GoType() != "string" || f.Nullability != FieldRequiredValue {
				t.Fatal(f)
			}
			if len(s.Paths[0].Parameters) != 1 || len(s.Paths[0].Operations[0].Parameters) != 1 {
				t.Fatal("source parameters mutated")
			}
			again, ds := Lower(s, LoweringOptions{})
			if len(ds) != 1 || !reflect.DeepEqual(b, again) {
				t.Fatal("repeated lowering changed the result", ds)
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

func TestLowerValidationAndEdgeCases(t *testing.T) {
	if b, ds := Lower(nil, LoweringOptions{}); b != nil || !hasCode(ds, diag.CLI_OPENAPI_INVALID) {
		t.Fatalf("nil spec: %v %v", b, ds)
	}
	for _, opts := range []LoweringOptions{
		{ErrorStrategy: "bogus"},
		{Mixed2xxStrategy: "bogus"},
	} {
		if b, ds := Lower(&loader.Spec{}, opts); b != nil || !hasCode(ds, diag.CLI_OPENAPI_INVALID) {
			t.Fatalf("%+v: %v %v", opts, b, ds)
		}
	}

	errSchema := &loader.Schema{Ref: "#/components/schemas/Err", ComponentName: "Err", Types: []string{"string"}}
	spec := &loader.Spec{
		Schemas: []*loader.Schema{errSchema},
		Paths: []loader.Path{{Path: "/items", Operations: []loader.Operation{{
			Method:      "POST",
			OperationID: "createItem",
			RequestBody: &loader.RequestBody{},
			Responses: []loader.Response{
				{Status: "400", Content: []loader.MediaType{{Name: "application/json", Schema: errSchema}}},
				{Status: "404", Content: []loader.MediaType{{Name: "application/json", Schema: &loader.Schema{Ref: "#/components/schemas/Err"}}}},
			},
		}}}},
	}
	b, ds := Lower(spec, LoweringOptions{ErrorStrategy: ErrorStrategyUnion})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	op := b.Operations[0]
	if op.BodyMediaType != "" || op.ErrorSchema == nil || op.ErrorSchema.Decl.Name != "Err" {
		t.Fatalf("unexpected lowering: %+v", op)
	}
}
