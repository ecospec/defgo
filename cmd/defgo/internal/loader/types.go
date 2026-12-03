// Package loader normalizes libopenapi models while retaining reference identity
// and source positions. Slices retain the document's ordered-map order.
package loader

import (
	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"net/http"
)

type LoadOptions struct {
	Input           string
	Inline          []byte
	BaseDir         string
	HTTPClient      *http.Client
	RoundTripper    http.RoundTripper
	MaxBytes        int64
	AllowRemoteRefs bool
}
type Spec struct {
	Version, Source, BasePath string
	Schemas                   []*Schema
	Paths                     []Path
	HasWebhooks               bool
}
type Path struct {
	Path       string
	Parameters []Parameter
	Operations []Operation
	Pos        diag.SourcePos
}
type Operation struct {
	Method, OperationID, Summary, Description string
	Tags                                      []string
	Parameters                                []Parameter
	RequestBody                               *RequestBody
	Responses                                 []Response
	Pos                                       diag.SourcePos
}
type Parameter struct {
	Name, In, Description, Style, CollectionFormat string
	Required                                       bool
	Explode                                        *bool
	Schema                                         *Schema
	Content                                        []MediaType
	Pos                                            diag.SourcePos
}
type RequestBody struct {
	Required    bool
	Description string
	Content     []MediaType
	Pos         diag.SourcePos
}
type Response struct {
	Status, Description string
	Content             []MediaType
	Pos                 diag.SourcePos
}
type MediaType struct {
	Name               string
	Schema, ItemSchema *Schema
}
type Property struct {
	Name   string
	Schema *Schema
}
type Mapping struct{ Value, Ref string }
type Discriminator struct {
	PropertyName string
	Mapping      []Mapping
}

// Schema references have a Target as well as a snapshot of resolved fields.
// Target retains alias edges, including cycles that cannot be expanded.
type Schema struct {
	ID, Ref, ComponentName           string
	Pos                              diag.SourcePos
	Target                           *Schema
	Types                            []string
	Format, Description              string
	Nullable                         bool
	Properties                       []Property
	Required                         []string
	Items, AdditionalProperties      *Schema
	AdditionalPropertiesAllowed      *bool
	PrefixItems, AllOf, OneOf, AnyOf []*Schema
	Discriminator                    *Discriminator
	Enum                             []any
	Const                            any
	HasConst                         bool
	Boolean                          *bool
	Constraints                      []string
}

// Resolved follows alias chains, stopping safely at an alias cycle.
func (s *Schema) Resolved() *Schema {
	seen := map[*Schema]bool{}
	for s != nil && s.Target != nil && !seen[s] {
		seen[s] = true
		s = s.Target
	}
	return s
}
