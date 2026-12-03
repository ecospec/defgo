package loader

import (
	"fmt"
	"reflect"
	"testing"
)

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

func TestSwaggerCollectionFormats(t *testing.T) {
	for _, tc := range []struct {
		format, style string
		explode       bool
	}{
		{"csv", "form", false},
		{"ssv", "spaceDelimited", false},
		{"tsv", "tabDelimited", false},
		{"pipes", "pipeDelimited", false},
		{"multi", "form", true},
	} {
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

func TestSwaggerMinimalWithoutDefinitions(t *testing.T) {
	source := "swagger: '2.0'\ninfo: {title: T, version: '1'}\npaths: {}\n"
	s, ds := Load(t.Context(), LoadOptions{Inline: []byte(source)})
	if s == nil || len(ds) > 0 || s.Version != "2.0" || len(s.Schemas) != 0 || len(s.Paths) != 0 {
		t.Fatalf("unexpected swagger result: %+v, %v", s, ds)
	}
}
