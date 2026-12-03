package ir

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
)

func TestCycleDetectionAndPointerPromotion(t *testing.T) {
	b, ds := Lower(loadFixture(t, "openapi31"), LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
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
}

func TestDependencyOrderAndIndirection(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    Outer: {type: object, required: [inner], properties: {inner: {$ref: '#/components/schemas/Inner'}}}
    Inner: {type: object, properties: {name: {type: string}}}
    DictNode:
      type: object
      additionalProperties: {$ref: '#/components/schemas/DictNode'}
      properties:
        label: {type: string}
    BoxedList:
      $ref: '#/components/schemas/BoxList'
    BoxList:
      type: array
      items: {$ref: '#/components/schemas/Box'}
    Box:
      type: object
      required: [children]
      properties:
        children: {$ref: '#/components/schemas/BoxedList'}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	positions := map[string]int{}
	for i, d := range b.Schemas {
		positions[d.Name] = i
	}
	if positions["Inner"] >= positions["Outer"] {
		t.Fatal(positions)
	}
	dict := declaration(t, b, "DictNode")
	if !dict.Recursive || field(t, dict, "label").PointerPromoted {
		t.Fatalf("unexpected DictNode cycle state: %+v", dict)
	}
	box := declaration(t, b, "Box")
	if !box.Recursive || field(t, box, "children").PointerPromoted {
		t.Fatalf("indirect alias-to-array should not promote field: %+v", box)
	}
}

func TestNullableRecursiveFields(t *testing.T) {
	type testCase struct {
		name, schema, valueType string
		componentNullable       bool
		promoted                bool
	}
	tests := []testCase{
		{"nullable-component", "{$ref: '#/components/schemas/Node'}", "*NullableNode", true, false},
		{"nullable-sibling", "{$ref: '#/components/schemas/Node', nullable: true}", "*Node", false, false},
		{"x-nullable-sibling", "{$ref: '#/components/schemas/Node', x-nullable: true}", "*Node", false, false},
		{"nullable-array", "{type: array, nullable: true, items: {$ref: '#/components/schemas/Node'}}", "*[]Node", false, false},
		{"nullable-map", "{type: object, nullable: true, additionalProperties: {$ref: '#/components/schemas/Node'}}", "*map[string]Node", false, false},
	}
	for _, mode := range []string{"oneOf", "anyOf"} {
		for _, shape := range []struct{ name, schema, valueType string }{
			{"ref", "{$ref: '#/components/schemas/Node'}", "*Node"},
			{"array", "{type: array, items: {$ref: '#/components/schemas/Node'}}", "*[]Node"},
			{"map", "{type: object, additionalProperties: {$ref: '#/components/schemas/Node'}}", "*map[string]Node"},
		} {
			tests = append(tests, testCase{mode + "-" + shape.name, fmt.Sprintf("{%s: [%s, {type: 'null'}]}", mode, shape.schema), shape.valueType, false, false})
		}
	}
	tests = append(tests, testCase{"nested-alias-array", "{oneOf: [{anyOf: [{type: array, items: {$ref: '#/components/schemas/Node'}}, {type: 'null'}]}, {type: 'null'}]}", "*[]Node", false, false})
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
				want := tt.valueType
				if f.Nullability != FieldOptionalOmit || f.PointerPromoted != tt.promoted || f.GoType() != want {
					t.Errorf("parent: nullability=%v promoted=%t type=%s; want omit, %t, %s", f.Nullability, f.PointerPromoted, f.GoType(), tt.promoted, want)
				}
				if f := field(t, node, "requiredParent"); f.Nullability != FieldRequiredNullable || f.PointerPromoted || f.GoType() != "*"+name {
					t.Errorf("required nullable reference: %+v, type=%s", f, f.GoType())
				}
				if !tt.componentNullable {
					if f := field(t, node, "plain"); f.Nullability != FieldOptionalOmit || f.PointerPromoted || f.GoType() != "*Node" {
						t.Errorf("plain reference affected by nullable sibling: %+v, type=%s", f, f.GoType())
					}
				}
			})
		}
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

func TestIntersectionCyclePromotion(t *testing.T) {
	source := `openapi: 3.1.0
info: {title: T, version: '1'}
paths: {}
components:
  schemas:
    PartA:
      allOf:
        - {$ref: '#/components/schemas/PartB'}
    PartB:
      type: object
      required: [back]
      properties:
        back: {$ref: '#/components/schemas/PartA'}
`
	s, ds := loader.Load(t.Context(), loader.LoadOptions{Inline: []byte(source)})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	b, ds := Lower(s, LoweringOptions{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	partA := declaration(t, b, "PartA")
	partB := declaration(t, b, "PartB")
	if !partA.Recursive || !partB.Recursive {
		t.Fatalf("expected recursive intersection cycle: A=%+v B=%+v", partA, partB)
	}
	promoted := partA.Intersection.Members[0].PointerPromoted || field(t, partB, "back").PointerPromoted
	if !promoted {
		t.Fatalf("expected cycle edge promotion between PartA and PartB: A=%+v B=%+v", partA.Intersection, partB.Object)
	}
}
