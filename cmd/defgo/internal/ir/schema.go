package ir

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"slices"
	"strings"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"github.com/defjs/defgo/cmd/defgo/internal/loader"
	"github.com/defjs/defgo/cmd/defgo/internal/params"
)

type lowering struct {
	options     LoweringOptions
	bundle      *Bundle
	diagnostics []diag.Diagnostic
	schemas     map[*loader.Schema]*SchemaDecl
	components  map[*loader.Schema]bool
	names       map[string]bool
}

func (l *lowering) unique(name string) string {
	base := params.GoName(name)
	name = base
	for i := 2; l.names[name]; i++ {
		name = fmt.Sprintf("%s%d", base, i)
	}
	l.names[name] = true
	return name
}
func nullOnly(s *loader.Schema) bool {
	s = s.Resolved()
	return s != nil && len(s.Types) == 1 && s.Types[0] == "null"
}
func (l *lowering) schema(s *loader.Schema, name, file string) SchemaRef {
	if s == nil {
		s = &loader.Schema{}
	}
	if s.Target != nil && !l.components[s] {
		r := l.schema(s.Target, name, file)
		r.Nullable = r.Nullable || s.Nullable
		return r
	}
	if d := l.schemas[s]; d != nil {
		return SchemaRef{Decl: d, Nullable: s.Nullable || d.Nullable}
	}
	if s.ComponentName != "" {
		name = s.ComponentName
	}
	d := &SchemaDecl{Name: l.unique(name), FileKey: file, Ref: s.Ref, ComponentName: s.ComponentName, Nullable: s.Nullable, Description: s.Description, Constraints: slices.Clone(s.Constraints), Pos: s.Pos, Boolean: s.Boolean}
	l.schemas[s] = d
	l.bundle.Schemas = append(l.bundle.Schemas, d)
	ref := SchemaRef{Decl: d, Nullable: s.Nullable}
	if s.Target != nil {
		d.Kind = KindAlias
		r := l.schema(s.Target, name+"Value", file)
		d.Alias = &r
		d.Nullable = d.Nullable || r.Nullable
		ref.Nullable = d.Nullable
		return ref
	}
	members := s.OneOf
	mode := "oneOf"
	if len(members) == 0 {
		members = s.AnyOf
		mode = "anyOf"
	}
	if len(members) > 0 {
		nonnull := []*loader.Schema{}
		hasNull := false
		for _, m := range members {
			if nullOnly(m) {
				hasNull = true
			} else {
				nonnull = append(nonnull, m)
			}
		}
		if hasNull && len(nonnull) == 1 {
			r := l.schema(nonnull[0], name+"Value", file)
			r.Nullable = true
			d.Kind = KindAlias
			d.Nullable = true
			d.Alias = &r
			ref.Nullable = true
			return ref
		}
	}
	types := []string{}
	for _, t := range s.Types {
		if t != "null" {
			types = append(types, t)
		}
	}
	switch {
	case s.HasConst:
		d.Kind = KindLiteral
		d.Literal = &LiteralSchema{Value: s.Const, Type: literalType(s.Const)}
		raw, err := jsonv2.Marshal(s.Const)
		d.Literal.Raw = raw
		l.valueError(err, s)
		d.GoTypeHint = literalHint(s.Const)
	case len(s.Enum) > 0:
		d.Kind = KindEnum
		d.Enum = &EnumSchema{}
		used := map[string]bool{}
		for _, v := range s.Enum {
			baseName := d.Name + params.GoName(fmt.Sprint(v))
			n := baseName
			for suffix := 2; used[n]; suffix++ {
				n = fmt.Sprintf("%s%d", baseName, suffix)
			}
			used[n] = true
			raw, err := jsonv2.Marshal(v)
			l.valueError(err, s)
			d.Enum.Values = append(d.Enum.Values, EnumMember{GoName: n, Type: literalType(v), Value: v, Raw: raw})
		}
		d.GoTypeHint = scalarHint(types, s.Format)
	case len(s.AllOf) > 0:
		d.Kind = KindIntersection
		d.Intersection = &IntersectionSchema{}
		for i, m := range s.AllOf {
			d.Intersection.Members = append(d.Intersection.Members, IntersectionMember{Schema: l.schema(m, fmt.Sprintf("%sPart%d", name, i+1), file)})
		}
		if len(s.Properties) > 0 {
			own := *s
			own.AllOf = nil
			own.ID = ""
			own.ComponentName = ""
			own.Ref = ""
			d.Intersection.Members = append(d.Intersection.Members, IntersectionMember{Schema: l.schema(&own, name+"Fields", file)})
		}
	case len(members) > 0:
		if s.Discriminator != nil && mode == "oneOf" {
			d.Kind = KindDiscriminatedUnion
			disc := s.Discriminator
			d.DiscriminatedUnion = &DiscriminatedUnionSchema{InterfaceName: d.Name, TagWireName: disc.PropertyName, TagFieldName: params.GoName(disc.PropertyName)}
			for i, m := range members {
				variant := UnionVariant{Schema: l.schema(m, fmt.Sprintf("%sVariant%d", name, i+1), file)}
				for _, mapping := range disc.Mapping {
					if loader.CanonicalRef(mapping.Ref) == loader.CanonicalRef(m.Ref) || mapping.Ref == m.ComponentName {
						variant.DiscriminatorValues = append(variant.DiscriminatorValues, mapping.Value)
					}
				}
				if len(variant.DiscriminatorValues) == 0 {
					if m.ComponentName != "" {
						variant.DiscriminatorValues = []string{m.ComponentName}
					} else {
						for _, p := range m.Properties {
							if p.Name == disc.PropertyName && p.Schema != nil {
								if tag := p.Schema.Resolved(); tag.HasConst {
									variant.DiscriminatorValues = []string{fmt.Sprint(tag.Const)}
								}
							}
						}
					}
				}
				d.DiscriminatedUnion.Variants = append(d.DiscriminatedUnion.Variants, variant)
			}
		} else {
			d.Kind = KindUnion
			d.Union = &UnionSchema{Mode: mode}
			for i, m := range members {
				d.Union.Members = append(d.Union.Members, l.schema(m, fmt.Sprintf("%sVariant%d", name, i+1), file))
			}
		}
	case len(types) > 1:
		d.Kind = KindUnion
		d.Union = &UnionSchema{Mode: "type"}
		for _, t := range types {
			v := *s
			v.Types = []string{t}
			v.Nullable = false
			v.ComponentName = ""
			d.Union.Members = append(d.Union.Members, l.schema(&v, name+params.GoName(t), file))
		}
	case len(s.Properties) > 0 || (slices.Contains(types, "object") && s.AdditionalProperties == nil && (s.AdditionalPropertiesAllowed != nil && !*s.AdditionalPropertiesAllowed)):
		d.Kind = KindObject
		d.Object = &ObjectSchema{StrictRequired: l.options.StrictRequired, RequiredWireKeys: slices.Clone(s.Required), AdditionalPropertiesAllowed: s.AdditionalPropertiesAllowed}
		used := map[string]bool{}
		if s.AdditionalProperties != nil {
			used["AdditionalProperties"] = true
		}
		for _, p := range s.Properties {
			r := l.schema(p.Schema, name+params.GoName(p.Name), file)
			required := slices.Contains(s.Required, p.Name)
			goName := params.GoName(p.Name)
			base := goName
			for i := 2; used[goName]; i++ {
				goName = fmt.Sprintf("%s%d", base, i)
			}
			used[goName] = true
			f := ObjectField{GoName: goName, WireName: p.Name, Schema: r, Required: required, Nullable: r.Nullable, Nullability: FieldNullability(required, r.Nullable)}
			if p.Schema != nil {
				f.Description = p.Schema.Description
				f.Constraints = slices.Clone(p.Schema.Constraints)
			}
			d.Object.Fields = append(d.Object.Fields, f)
		}
		if s.AdditionalProperties != nil {
			r := l.schema(s.AdditionalProperties, name+"AdditionalValue", file)
			d.Object.AdditionalProperties = &r
		}
	case s.AdditionalProperties != nil || (s.AdditionalPropertiesAllowed != nil && *s.AdditionalPropertiesAllowed):
		d.Kind = KindMap
		r := l.schema(s.AdditionalProperties, name+"Value", file)
		d.Element = &r
	case slices.Contains(types, "array") || s.Items != nil || len(s.PrefixItems) > 0:
		d.Kind = KindArray
		r := l.schema(s.Items, name+"Item", file)
		d.Element = &r
		for i, p := range s.PrefixItems {
			d.PrefixItems = append(d.PrefixItems, l.schema(p, fmt.Sprintf("%sItem%d", name, i+1), file))
		}
	case len(types) == 0 && slices.Contains(s.Types, "null"):
		d.Kind = KindNull
		d.GoTypeHint = "jsontext.Value"
	case len(types) > 0:
		d.Kind = KindScalar
		d.GoTypeHint = scalarHint(types, s.Format)
		if d.GoTypeHint == "jsontext.Value" {
			d.Kind = KindUnknown
		}
	default:
		d.Kind = KindUnknown
		d.GoTypeHint = "jsontext.Value"
	}
	return ref
}
func (l *lowering) valueError(err error, s *loader.Schema) {
	if err != nil {
		l.diagnostics = append(l.diagnostics, diag.Diagnostic{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: err.Error(), Pos: s.Pos})
	}
}
func scalarHint(types []string, format string) string {
	if len(types) == 0 {
		return "jsontext.Value"
	}
	switch types[0] {
	case "string":
		switch format {
		case "date-time":
			return "time.Time"
		case "byte", "binary":
			return "[]byte"
		}
		return "string"
	case "integer":
		if format == "int32" {
			return "int32"
		}
		return "int64"
	case "number":
		if format == "float" || format == "float32" {
			return "float32"
		}
		return "float64"
	case "boolean":
		return "bool"
	case "file":
		return "[]byte"
	}
	return "jsontext.Value"
}
func literalType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "bool"
	case int, int64, uint64, float32, float64:
		return "number"
	}
	return "unknown"
}
func literalHint(v any) string {
	switch literalType(v) {
	case "string":
		return "string"
	case "bool":
		return "bool"
	case "number":
		return "float64"
	}
	return "jsontext.Value"
}
func jsonMedia(name string) bool {
	name, _, _ = strings.Cut(name, ";")
	return name == "application/json" || strings.HasSuffix(name, "+json")
}
