package loader

import (
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/pb33f/go-yaml"
	"github.com/pb33f/libopenapi/datamodel/high/base"
	"github.com/pb33f/libopenapi/index"
	"github.com/pb33f/libopenapi/orderedmap"
)

type normalizer struct {
	spec        *Spec
	root        *yaml.Node
	rootIndex   *index.SpecIndex
	refs        map[string]*Schema
	proxies     map[*yaml.Node]*Schema
	snapshots   []*Schema
	diagnostics []diag.Diagnostic
}

func CanonicalRef(ref string) string {
	return strings.Replace(ref, "#/definitions/", "#/components/schemas/", 1)
}
func componentName(ref string) string {
	_, frag, _ := strings.Cut(ref, "#")
	_, name, ok := strings.CutLast(frag, "/")
	if !ok {
		return ""
	}
	return strings.ReplaceAll(strings.ReplaceAll(name, "~1", "/"), "~0", "~")
}
func (n *normalizer) components(m *orderedmap.Map[string, *base.SchemaProxy], prefix string) {
	for name := range m.KeysFromOldest() {
		id := CanonicalRef(prefix + strings.ReplaceAll(strings.ReplaceAll(name, "~", "~0"), "/", "~1"))
		s := &Schema{ID: id, ComponentName: name}
		n.refs[id] = s
		n.spec.Schemas = append(n.spec.Schemas, s)
	}
	for name, p := range m.FromOldest() {
		id := CanonicalRef(prefix + strings.ReplaceAll(strings.ReplaceAll(name, "~", "~0"), "/", "~1"))
		s := n.refs[id]
		// Component aliases must keep the authored edge, even if libopenapi has
		// resolved the proxy to the final target already.
		raw := member(member(n.root, "definitions"), name)
		if prefix != "#/definitions/" {
			raw = member(member(member(n.root, "components"), "schemas"), name)
		}
		ref := member(raw, "$ref")
		if ref != nil && len(raw.Content) == 2 {
			s.Ref = ref.Value
			s.Pos = position(n.spec.Source, ref)
			if target := n.refs[CanonicalRef(ref.Value)]; target != nil {
				s.Target = target
				n.snapshots = append(n.snapshots, s)
				continue
			}
		}
		value := n.schema(p)
		if value != nil {
			savedID, savedName := s.ID, s.ComponentName
			*s = *value
			s.ID, s.ComponentName = savedID, savedName
			if s.Pos.Line == 0 {
				s.Pos = position(n.spec.Source, raw)
			}
		}
	}
}
func (n *normalizer) schema(p *base.SchemaProxy) *Schema {
	if p == nil {
		return nil
	}
	ref := p.GetReference()
	node := p.GetValueNode()
	// libopenapi may move authored reference siblings into a synthetic allOf.
	if low := p.GoLow(); low != nil && low.IsTransformedRefWithSiblings() {
		node = low.TransformedRef
	}
	nullable := false
	for _, key := range []string{"nullable", "x-nullable"} {
		if value := member(node, key); value != nil && value.Value == "true" {
			nullable = true
		}
	}
	if nullable {
		if value := member(node, "$ref"); value != nil {
			ref = value.Value
		}
	}
	pos := position(n.spec.Source, p.GetValueNode())
	if p.GoLow() != nil && p.GoLow().GetIndex() != nil {
		if file := p.GoLow().GetIndex().GetSpecAbsolutePath(); file != "" && p.GoLow().GetIndex() != n.rootIndex {
			pos.File = file
		}
	}
	if ref != "" {
		id := CanonicalRef(ref)
		// External identities are absolute so a root reference and an external
		// self-reference reach the same cached schema.
		if !strings.HasPrefix(ref, "#") || (p.GoLow() != nil && p.GoLow().GetIndex() != nil && p.GoLow().GetIndex() != n.rootIndex) {
			source := pos.File
			if source == "" {
				source = n.rootIndex.GetSpecAbsolutePath()
			}
			if !strings.HasPrefix(source, "http://") && !strings.HasPrefix(source, "https://") {
				source, _ = filepath.Abs(source)
			}
			if u, err := url.Parse(source); err == nil {
				if r, err := url.Parse(ref); err == nil {
					id = CanonicalRef(u.ResolveReference(r).String())
				}
			}
		}
		if target := n.refs[id]; target != nil {
			s := &Schema{ID: id, Ref: ref, ComponentName: componentName(ref), Target: target, Pos: pos, Nullable: nullable}
			n.snapshots = append(n.snapshots, s)
			return s
		}
		s := &Schema{ID: id, Ref: ref, ComponentName: componentName(ref), Pos: pos}
		n.refs[id] = s
		n.fill(s, p)
		return s
	}
	node = p.GetValueNode()
	if node != nil {
		if s := n.proxies[node]; s != nil {
			return s
		}
	}
	s := &Schema{Pos: pos}
	if node != nil {
		n.proxies[node] = s
	}
	n.fill(s, p)
	return s
}
func (n *normalizer) fill(out *Schema, p *base.SchemaProxy) {
	s, err := p.BuildSchema()
	if err != nil || s == nil {
		if err == nil {
			err = fmt.Errorf("unresolved schema %q", p.GetReference())
		}
		n.diagnostics = append(n.diagnostics, diag.Diagnostic{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: err.Error(), Pos: out.Pos})
		return
	}
	if out.Pos.Line == 0 && s.GoLow() != nil {
		out.Pos = position(out.Pos.File, s.GoLow().RootNode)
	}
	out.Types = slices.Clone(s.Type)
	out.Format = s.Format
	out.Description = s.Description
	out.Required = slices.Clone(s.Required)
	out.Boolean = s.BooleanSchema
	out.Nullable = (s.Nullable != nil && *s.Nullable) || slices.Contains(s.Type, "null")
	if s.Extensions != nil {
		if extension := s.Extensions.GetOrZero("x-nullable"); extension != nil && extension.Value == "true" {
			out.Nullable = true
		}
	}
	for key, v := range s.Properties.FromOldest() {
		out.Properties = append(out.Properties, Property{Name: key, Schema: n.schema(v)})
	}
	if s.Items != nil && s.Items.IsA() {
		out.Items = n.schema(s.Items.A)
	}
	if s.AdditionalProperties != nil {
		if s.AdditionalProperties.IsA() {
			out.AdditionalProperties = n.schema(s.AdditionalProperties.A)
		} else {
			out.AdditionalPropertiesAllowed = new(s.AdditionalProperties.B)
		}
	}
	for _, p := range s.PrefixItems {
		out.PrefixItems = append(out.PrefixItems, n.schema(p))
	}
	for _, p := range s.AllOf {
		out.AllOf = append(out.AllOf, n.schema(p))
	}
	for _, p := range s.OneOf {
		out.OneOf = append(out.OneOf, n.schema(p))
	}
	for _, p := range s.AnyOf {
		out.AnyOf = append(out.AnyOf, n.schema(p))
	}
	if s.Discriminator != nil {
		out.Discriminator = &Discriminator{PropertyName: s.Discriminator.PropertyName}
		for k, v := range s.Discriminator.Mapping.FromOldest() {
			out.Discriminator.Mapping = append(out.Discriminator.Mapping, Mapping{k, v})
		}
	}
	for _, v := range s.Enum {
		var value any
		if err := v.Decode(&value); err != nil {
			n.diagnostics = append(n.diagnostics, diag.Diagnostic{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: err.Error(), Pos: position(out.Pos.File, v)})
		}
		out.Enum = append(out.Enum, value)
	}
	if s.Const != nil {
		out.HasConst = true
		if s.Const.Tag == "!!null" {
			out.Nullable = true
		}
		if err := s.Const.Decode(&out.Const); err != nil {
			n.diagnostics = append(n.diagnostics, diag.Diagnostic{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: err.Error(), Pos: position(out.Pos.File, s.Const)})
		}
	}
	// Preserve constraints as prose metadata in authored order, never as tags.
	if s.GoLow() != nil {
		raw := s.GoLow().RootNode
		for i := 0; raw != nil && i+1 < len(raw.Content); i += 2 {
			key, v := raw.Content[i].Value, raw.Content[i+1]
			switch key {
			case "format", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "minLength", "maxLength", "pattern", "multipleOf", "minItems", "maxItems", "uniqueItems", "minProperties", "maxProperties":
				out.Constraints = append(out.Constraints, key+": "+v.Value)
			}
		}
	}
}
func (n *normalizer) resolveSnapshots() {
	for _, s := range n.snapshots {
		target := s.Resolved()
		if target == nil || target == s || target.Target != nil {
			continue
		}
		id, ref, name, pos, edge, nullable := s.ID, s.Ref, s.ComponentName, s.Pos, s.Target, s.Nullable
		*s = *target
		s.ID, s.Ref, s.ComponentName, s.Pos, s.Target = id, ref, name, pos, edge
		s.Nullable = s.Nullable || nullable
	}
	// Nullable unions may contain reference wrappers populated in the loop above.
	seen := map[*Schema]bool{}
	var nullable func(*Schema) bool
	nullable = func(s *Schema) bool {
		if s == nil {
			return false
		}
		if seen[s] {
			return s.Nullable
		}
		seen[s] = true
		if s.Target != nil {
			s.Nullable = s.Nullable || nullable(s.Target)
		}
		for _, u := range [][]*Schema{s.AnyOf, s.OneOf} {
			for _, v := range u {
				if v != nil && slices.Contains(v.Types, "null") {
					s.Nullable = true
				}
			}
		}
		for _, p := range s.Properties {
			nullable(p.Schema)
		}
		nullable(s.Items)
		nullable(s.AdditionalProperties)
		for _, u := range [][]*Schema{s.AllOf, s.AnyOf, s.OneOf, s.PrefixItems} {
			for _, v := range u {
				nullable(v)
			}
		}
		return s.Nullable
	}
	for _, s := range n.refs {
		nullable(s)
	}
	for _, s := range n.proxies {
		nullable(s)
	}
	for _, s := range n.snapshots {
		nullable(s)
	}
}

func (n *normalizer) sourcePosition(node *yaml.Node, idx *index.SpecIndex) diag.SourcePos {
	file := n.spec.Source
	if idx != nil && idx != n.rootIndex && idx.GetSpecAbsolutePath() != "" {
		file = idx.GetSpecAbsolutePath()
	}
	return position(file, node)
}
