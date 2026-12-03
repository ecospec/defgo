package ir

import (
	"fmt"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/scc"
)

func (l *lowering) analyze() {
	nodes := []scc.Node{}
	declarations := map[string]*SchemaDecl{}
	for _, d := range l.bundle.Schemas {
		declarations[d.Name] = d
		n := scc.Node{ID: d.Name, IsObject: d.Kind == KindObject || d.Kind == KindIntersection}
		add := func(r SchemaRef, kind scc.EdgeKind, label string) {
			if r.Decl != nil {
				if isIndirectDecl(r.Decl) {
					kind = scc.EdgeIndirection
				}
				n.Edges = append(n.Edges, scc.Edge{To: r.Decl.Name, Kind: kind, Label: label})
			}
		}
		switch d.Kind {
		case KindObject:
			for _, f := range d.Object.Fields {
				kind := scc.EdgeDirect
				if f.Nullability == FieldRequiredNullable || f.Nullability == FieldOptionalOmit {
					kind = scc.EdgeIndirection
				}
				add(f.Schema, kind, f.WireName)
			}
			if d.Object.AdditionalProperties != nil {
				add(*d.Object.AdditionalProperties, scc.EdgeIndirection, "additionalProperties")
			}
		case KindIntersection:
			for i, m := range d.Intersection.Members {
				add(m.Schema, scc.EdgeDirect, fmt.Sprint(i))
			}
		case KindArray, KindMap:
			if d.Element != nil {
				add(*d.Element, scc.EdgeIndirection, "element")
			}
			for i, r := range d.PrefixItems {
				add(r, scc.EdgeIndirection, fmt.Sprint(i))
			}
		case KindAlias:
			if d.Alias != nil {
				add(*d.Alias, scc.EdgeAlias, "alias")
			}
		case KindUnion:
			for i, r := range d.Union.Members {
				add(r, scc.EdgeIndirection, fmt.Sprint(i))
			}
		case KindDiscriminatedUnion:
			for i, v := range d.DiscriminatedUnion.Variants {
				add(v.Schema, scc.EdgeIndirection, fmt.Sprint(i))
			}
		}
		nodes = append(nodes, n)
	}
	result := scc.Analyze(nodes)
	l.bundle.Cycles = result
	for _, d := range l.bundle.Schemas {
		d.Recursive = result.Recursive[d.Name]
		if result.NonObjectCycles[d.Name] {
			d.Kind = KindUnknown
			d.GoTypeHint = "jsontext.Value"
			d.Alias = nil
			d.Object = nil
			d.Intersection = nil
			l.diagnostics = append(l.diagnostics, diag.Diagnostic{Code: diag.CLI_UNSUPPORTED_NON_OBJECT_CYCLE, Severity: diag.SeverityWarning, Message: "non-object alias cycle replaced with jsontext.Value", Location: d.Name, Pos: d.Pos})
			continue
		}
		if d.Object != nil {
			for i := range d.Object.Fields {
				f := &d.Object.Fields[i]
				if f.Schema.Decl != nil {
					f.PointerPromoted = result.PromoteEdges[scc.EdgeKey{From: d.Name, To: f.Schema.Decl.Name, Label: f.WireName}]
				}
			}
		}
		if d.Intersection != nil {
			for i := range d.Intersection.Members {
				m := &d.Intersection.Members[i]
				if m.Schema.Decl != nil {
					m.PointerPromoted = result.PromoteEdges[scc.EdgeKey{From: d.Name, To: m.Schema.Decl.Name, Label: fmt.Sprint(i)}]
				}
			}
		}
	}
	ordered := make([]*SchemaDecl, 0, len(l.bundle.Schemas))
	for _, id := range result.EagerOrder {
		ordered = append(ordered, declarations[id])
	}
	l.bundle.Schemas = ordered
}

func isIndirectDecl(d *SchemaDecl) bool {
	seen := map[*SchemaDecl]bool{}
	for d != nil && !seen[d] {
		seen[d] = true
		if d.Kind != KindAlias || d.Alias == nil {
			return d.Kind == KindArray || d.Kind == KindMap
		}
		d = d.Alias.Decl
	}
	return false
}
