package scc

import (
	"reflect"
	"slices"
	"testing"
)

func TestCycles(t *testing.T) {
	tests := []struct {
		name               string
		nodes              []Node
		recursive, invalid []string
		promote            []EdgeKey
	}{
		{"tree", []Node{{"Tree", true, []Edge{{"Tree", EdgeDirect, "parent"}, {"Tree", EdgeIndirection, "children"}, {"Tree", EdgeIndirection, "attrs"}}}}, []string{"Tree"}, nil, []EdgeKey{{"Tree", "Tree", "parent"}}},
		{"slice only", []Node{{"Tree", true, []Edge{{"Tree", EdgeIndirection, "children"}}}}, []string{"Tree"}, nil, nil},
		{"mutual", []Node{{"A", true, []Edge{{"B", EdgeDirect, "b"}}}, {"B", true, []Edge{{"A", EdgeDirect, "a"}}}}, []string{"A", "B"}, nil, []EdgeKey{{"A", "B", "b"}, {"B", "A", "a"}}},
		{"alias", []Node{{"A", false, []Edge{{"B", EdgeAlias, ""}}}, {"B", false, []Edge{{"A", EdgeAlias, ""}}}}, []string{"A", "B"}, []string{"A", "B"}, nil},
		{"self alias", []Node{{"A", false, []Edge{{"A", EdgeAlias, ""}}}}, []string{"A"}, []string{"A"}, nil},
		{"hidden alias cycle", []Node{{"A", false, []Edge{{"B", EdgeAlias, ""}, {"Obj", EdgeIndirection, ""}}}, {"B", false, []Edge{{"A", EdgeAlias, ""}}}, {"Obj", true, []Edge{{"A", EdgeIndirection, ""}}}}, []string{"A", "B", "Obj"}, []string{"A", "B"}, nil},
		{"acyclic", []Node{{"A", true, []Edge{{"B", EdgeDirect, "b"}, {"missing", EdgeDirect, ""}}}, {"B", false, nil}}, nil, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Analyze(tt.nodes)
			for _, n := range tt.nodes {
				if r.Recursive[n.ID] != slices.Contains(tt.recursive, n.ID) || r.NonObjectCycles[n.ID] != slices.Contains(tt.invalid, n.ID) {
					t.Fatalf("%s: %+v", n.ID, r)
				}
			}
			if len(r.PromoteEdges) != len(tt.promote) {
				t.Fatalf("promotions: %+v", r.PromoteEdges)
			}
			for _, key := range tt.promote {
				if !r.PromoteEdges[key] {
					t.Fatal(key)
				}
			}
			reverse := slices.Clone(tt.nodes)
			slices.Reverse(reverse)
			if !reflect.DeepEqual(r, Analyze(reverse)) {
				t.Fatal("unstable output")
			}
			if tt.name == "acyclic" && !reflect.DeepEqual(r.EagerOrder, []string{"B", "A"}) {
				t.Fatal(r.EagerOrder)
			}
		})
	}
}
