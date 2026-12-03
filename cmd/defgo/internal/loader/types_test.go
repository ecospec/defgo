package loader

import (
	"reflect"
	"slices"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
)

func TestSchemaResolved(t *testing.T) {
	if got := (*Schema)(nil).Resolved(); got != nil {
		t.Fatalf("nil.Resolved() = %+v", got)
	}
	leaf := &Schema{ComponentName: "Leaf", Types: []string{"string"}}
	if got := leaf.Resolved(); got != leaf {
		t.Fatalf("leaf.Resolved() = %+v, want %+v", got, leaf)
	}
	mid := &Schema{Ref: "#/components/schemas/Leaf", Target: leaf}
	head := &Schema{Ref: "#/components/schemas/Mid", Target: mid}
	if got := head.Resolved(); got != leaf {
		t.Fatalf("chain Resolved() = %+v, want %+v", got, leaf)
	}

	self := &Schema{ComponentName: "Self"}
	self.Target = self
	if got := self.Resolved(); got != self {
		t.Fatalf("self-cycle Resolved() = %+v, want %+v", got, self)
	}

	a := &Schema{ComponentName: "A"}
	b := &Schema{ComponentName: "B"}
	a.Target = b
	b.Target = a
	if got := a.Resolved(); got != a {
		t.Fatalf("mutual-cycle Resolved() = %+v, want %+v", got, a)
	}
}

func TestMergeParametersPreservesIdentityAndInput(t *testing.T) {
	path := []Parameter{{Name: "id", In: "path", Required: true}, {Name: "id", In: "query"}}
	operation := []Parameter{{Name: "id", In: "query", Description: "override"}, {Name: "id", In: "header"}}
	before := slices.Clone(path)
	want := []Parameter{path[0], operation[0], operation[1]}
	if got := MergeParameters(path, operation); !reflect.DeepEqual(got, want) {
		t.Fatalf("merged = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(path, before) {
		t.Fatal("merge mutated path parameters")
	}
}

func TestLoaderModelTypes(t *testing.T) {
	explode := true
	allowed := false
	boolSchema := true
	itemSchema := &Schema{Types: []string{"string"}}
	disc := &Discriminator{
		PropertyName: "kind",
		Mapping:      []Mapping{{Value: "a", Ref: "#/components/schemas/A"}},
	}
	spec := &Spec{
		Version:     "3.1.0",
		Source:      "api.yaml",
		BasePath:    "/v1",
		HasWebhooks: true,
		Schemas: []*Schema{{
			ID:                          "#/components/schemas/A",
			ComponentName:               "A",
			Pos:                         diag.SourcePos{File: "api.yaml", Line: 10, Column: 5},
			Types:                       []string{"object"},
			Properties:                  []Property{{Name: "kind", Schema: itemSchema}},
			Required:                    []string{"kind"},
			AdditionalPropertiesAllowed: &allowed,
			Discriminator:               disc,
			Boolean:                     &boolSchema,
		}},
		Paths: []Path{{
			Path: "/items",
			Operations: []Operation{{
				Method:      "POST",
				OperationID: "createItem",
				Parameters:  []Parameter{{Name: "flag", In: "query", Explode: &explode, Schema: itemSchema}},
				RequestBody: &RequestBody{Required: true, Content: []MediaType{{Name: "application/json", Schema: itemSchema}}},
				Responses:   []Response{{Status: "200", Content: []MediaType{{Name: "text/event-stream", ItemSchema: itemSchema}}}},
			}},
		}},
	}
	if spec.Schemas[0].Resolved() != spec.Schemas[0] || !spec.HasWebhooks || spec.Paths[0].Operations[0].Responses[0].Content[0].ItemSchema != itemSchema {
		t.Fatalf("unexpected model state: %+v", spec)
	}
}
