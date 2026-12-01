// Package ir lowers normalized OpenAPI into emitter-independent Go declarations.
// Dependency direction is ir -> loader, params, scc -> diag; no emitter is needed.
package ir

import (
	"encoding/json/jsontext"
	"strconv"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"github.com/defjs/defgo/cmd/defgo/internal/params"
	"github.com/defjs/defgo/cmd/defgo/internal/scc"
)

type ErrorStrategy string

const (
	ErrorStrategyNone  ErrorStrategy = "none"
	ErrorStrategyUnion ErrorStrategy = "union"
)

type Mixed2xxStrategy string

const (
	Mixed2xxOmit  Mixed2xxStrategy = "omit"
	Mixed2xxSplit Mixed2xxStrategy = "split"
)

type LoweringOptions struct {
	ErrorStrategy    ErrorStrategy
	Mixed2xxStrategy Mixed2xxStrategy
	StrictRequired   bool
	Include, Exclude []string
}
type Kind string

const (
	KindUnknown            Kind = "unknown"
	KindScalar             Kind = "scalar"
	KindNull               Kind = "null"
	KindObject             Kind = "object"
	KindArray              Kind = "array"
	KindMap                Kind = "map"
	KindAlias              Kind = "alias"
	KindEnum               Kind = "enum"
	KindLiteral            Kind = "literal"
	KindIntersection       Kind = "intersection"
	KindUnion              Kind = "union"
	KindDiscriminatedUnion Kind = "discriminatedUnion"
)

type Nullability uint8

const (
	FieldRequiredValue Nullability = iota
	FieldRequiredNullable
	FieldOptionalOmit
	FieldOptionalPatch
)

func FieldNullability(required, nullable bool) Nullability {
	if required {
		if nullable {
			return FieldRequiredNullable
		}
		return FieldRequiredValue
	}
	if nullable {
		return FieldOptionalPatch
	}
	return FieldOptionalOmit
}

type SchemaRef struct {
	Decl     *SchemaDecl
	Nullable bool
}
type SchemaDecl struct {
	Name, FileKey, Ref, ComponentName string
	Kind                              Kind
	GoTypeHint                        string
	Nullable, Recursive               bool
	Description                       string
	Constraints                       []string
	Pos                               diag.SourcePos
	Object                            *ObjectSchema
	Enum                              *EnumSchema
	Literal                           *LiteralSchema
	Intersection                      *IntersectionSchema
	DiscriminatedUnion                *DiscriminatedUnionSchema
	Union                             *UnionSchema
	Element                           *SchemaRef
	PrefixItems                       []SchemaRef
	Alias                             *SchemaRef
	Boolean                           *bool
}
type ObjectSchema struct {
	Fields                      []ObjectField
	StrictRequired              bool
	RequiredWireKeys            []string
	AdditionalProperties        *SchemaRef
	AdditionalPropertiesAllowed *bool
}
type ObjectField struct {
	GoName, WireName   string
	Schema             SchemaRef
	Required, Nullable bool
	Nullability        Nullability
	PointerPromoted    bool
	Constraints        []string
	Description        string
}

// JSONTag contains only wire-name and omission semantics. Validation constraints
// are separate metadata, and date-time uses the standard time.Time JSON codec.
func (f ObjectField) JSONTag() string {
	options := ""
	if !f.Required {
		options = ",omitzero"
	}
	return "json:" + strconv.Quote(f.WireName+options)
}
func (f ObjectField) GoType() string {
	t := f.Schema.GoType()
	switch f.Nullability {
	case FieldOptionalPatch:
		if f.PointerPromoted {
			return "defgo.Patch[*" + t + "]"
		}
		return "defgo.Patch[" + t + "]"
	case FieldRequiredNullable, FieldOptionalOmit:
		return "*" + t
	}
	if f.PointerPromoted {
		return "*" + t
	}
	return t
}
func (r SchemaRef) GoType() string {
	return r.goType(map[*SchemaDecl]bool{})
}
func (r SchemaRef) goType(seen map[*SchemaDecl]bool) string {
	if r.Decl == nil {
		return "jsontext.Value"
	}
	d := r.Decl
	if d.ComponentName != "" && d.Kind != KindUnknown {
		return d.Name
	}
	if d.Kind == KindAlias && d.Alias != nil && !seen[d] {
		seen[d] = true
		return d.Alias.goType(seen)
	}
	switch d.Kind {
	case KindUnknown:
		return "jsontext.Value"
	case KindScalar, KindNull:
		return d.GoTypeHint
	case KindArray:
		if d.Element != nil {
			return "[]" + d.Element.goType(seen)
		}
		return "[]jsontext.Value"
	case KindMap:
		if d.Element != nil {
			return "map[string]" + d.Element.goType(seen)
		}
		return "map[string]jsontext.Value"
	}
	return d.Name
}

type EnumMember struct {
	GoName, Type string
	Value        any
	Raw          jsontext.Value
}
type EnumSchema struct{ Values []EnumMember }
type LiteralSchema struct {
	Value any
	Raw   jsontext.Value
	Type  string
}
type IntersectionMember struct {
	Schema          SchemaRef
	PointerPromoted bool
}
type IntersectionSchema struct{ Members []IntersectionMember }
type UnionVariant struct {
	DiscriminatorValues []string
	Schema              SchemaRef
}
type DiscriminatedUnionSchema struct {
	InterfaceName, TagWireName, TagFieldName string
	Variants                                 []UnionVariant
}
type UnionSchema struct {
	Members []SchemaRef
	Mode    string
}
type Parameter struct {
	Name, In, PropName string
	Schema             SchemaRef
	Required           bool
}
type Operation struct {
	Name, OperationID, Group, Method, Path, PathTemplate, Description string
	InputSchema, BodySchema, OutputSchema, ErrorSchema                *SchemaRef
	Parameters                                                        []Parameter
	BuilderPlan                                                       *params.BuilderPlan
	BodyMediaType                                                     string
	Mixed2xxNote                                                      string
	SuccessStatuses                                                   []string
	SSE                                                               *SSEOperation
	Pos                                                               diag.SourcePos
}
type SSEEvent struct {
	Name   string
	Schema SchemaRef
}
type SSEOperation struct{ Events []SSEEvent }
type Bundle struct {
	Operations  []*Operation
	Schemas     []*SchemaDecl
	UtilClosure []params.UtilHelperSpec
	Cycles      scc.Result
}
