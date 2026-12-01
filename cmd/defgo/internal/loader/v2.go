package loader

import (
	"fmt"
	"github.com/pb33f/libopenapi/datamodel/high/v2"
	"slices"
	"strings"
)

func (n *normalizer) v2(doc *v2.Swagger) {
	n.spec.BasePath = doc.BasePath
	if doc.Definitions != nil {
		n.components(doc.Definitions.Definitions, "#/definitions/")
	}
	if doc.Paths == nil {
		return
	}
	for path, p := range doc.Paths.PathItems.FromOldest() {
		out := Path{Path: path}
		for _, v := range p.Parameters {
			out.Parameters = append(out.Parameters, n.parameter2(v))
		}
		for method, o := range p.GetOperations().FromOldest() {
			consumes, produces := o.Consumes, o.Produces
			if len(consumes) == 0 {
				consumes = doc.Consumes
			}
			if len(produces) == 0 {
				produces = doc.Produces
			}
			op := Operation{Method: strings.ToUpper(method), OperationID: o.OperationId, Summary: o.Summary, Description: o.Description, Tags: o.Tags, Pos: position(n.spec.Source, o.GoLow().OperationId.KeyNode)}
			if op.Pos.Line == 0 {
				op.Pos = position(n.spec.Source, o.GoLow().Responses.KeyNode)
			}
			for _, v := range o.Parameters {
				op.Parameters = append(op.Parameters, n.parameter2(v))
			}
			merged := MergeParameters(out.Parameters, op.Parameters)
			body := &RequestBody{}
			form := &Schema{Types: []string{"object"}}
			fileForm := false
			for _, param := range merged {
				switch param.In {
				case "body":
					body.Required = param.Required
					body.Description = param.Description
					body.Pos = param.Pos
					body.Content = content2(consumes, "application/json", param.Schema)
				case "formData":
					form.Properties = append(form.Properties, Property{Name: param.Name, Schema: param.Schema})
					if param.Required {
						form.Required = append(form.Required, param.Name)
						body.Required = true
					}
					if slices.Contains(param.Schema.Types, "file") {
						fileForm = true
					}
				}
			}
			if len(form.Properties) > 0 {
				media := []string{}
				for _, c := range consumes {
					if c == "multipart/form-data" || c == "application/x-www-form-urlencoded" {
						media = append(media, c)
					}
				}
				fallback := "application/x-www-form-urlencoded"
				if fileForm {
					fallback = "multipart/form-data"
				}
				body.Content = content2(media, fallback, form)
			}
			if len(body.Content) > 0 {
				op.RequestBody = body
			}
			op.Parameters = slices.DeleteFunc(op.Parameters, func(p Parameter) bool { return p.In == "body" || p.In == "formData" })
			if o.Responses != nil {
				for status, r := range o.Responses.Codes.FromOldest() {
					op.Responses = append(op.Responses, n.response2(status, r, produces))
				}
				if r := o.Responses.Default; r != nil {
					op.Responses = append(op.Responses, n.response2("default", r, produces))
				}
			}
			out.Operations = append(out.Operations, op)
		}
		out.Parameters = slices.DeleteFunc(out.Parameters, func(p Parameter) bool { return p.In == "body" || p.In == "formData" })
		n.spec.Paths = append(n.spec.Paths, out)
	}
}
func (n *normalizer) parameter2(p *v2.Parameter) Parameter {
	s := n.schema(p.Schema)
	if s == nil {
		s = &Schema{Types: []string{p.Type}, Format: p.Format, Description: p.Description, Items: items2(p.Items)}
		if p.Extensions != nil {
			if ext := p.Extensions.GetOrZero("x-nullable"); ext != nil {
				s.Nullable = ext.Value == "true"
			}
		}
		for _, v := range p.Enum {
			var value any
			if err := v.Decode(&value); err == nil {
				s.Enum = append(s.Enum, value)
			}
		}
		for _, v := range []struct {
			name  string
			value *int
		}{{"minimum", p.Minimum}, {"maximum", p.Maximum}, {"minLength", p.MinLength}, {"maxLength", p.MaxLength}} {
			if v.value != nil {
				s.Constraints = append(s.Constraints, fmt.Sprintf("%s: %d", v.name, *v.value))
			}
		}
		if p.Format != "" {
			s.Constraints = append(s.Constraints, "format: "+p.Format)
		}
		if p.Pattern != "" {
			s.Constraints = append(s.Constraints, "pattern: "+p.Pattern)
		}
	}
	style := ""
	var explode *bool
	if p.CollectionFormat != "" || p.Type == "array" {
		switch p.CollectionFormat {
		case "multi":
			style = "form"
			explode = new(true)
		case "ssv":
			style = "spaceDelimited"
			explode = new(false)
		case "pipes":
			style = "pipeDelimited"
			explode = new(false)
		case "tsv":
			style = "tabDelimited"
			explode = new(false)
		default:
			style = "form"
			explode = new(false)
		}
		if (p.In == "path" || p.In == "header") && (p.CollectionFormat == "csv" || p.CollectionFormat == "") {
			style = "simple"
		}
	}
	return Parameter{Name: p.Name, In: p.In, Description: p.Description, Required: p.Required != nil && *p.Required, Schema: s, Style: style, Explode: explode, CollectionFormat: p.CollectionFormat, Pos: position(n.spec.Source, p.GoLow().Name.KeyNode)}
}
func items2(i *v2.Items) *Schema {
	if i == nil {
		return nil
	}
	return &Schema{Types: []string{i.Type}, Format: i.Format, Items: items2(i.Items)}
}
func content2(types []string, fallback string, s *Schema) []MediaType {
	if s == nil {
		return nil
	}
	if len(types) == 0 {
		types = []string{fallback}
	}
	out := []MediaType{}
	for _, t := range types {
		out = append(out, MediaType{Name: t, Schema: s})
	}
	return out
}
func (n *normalizer) response2(status string, r *v2.Response, produces []string) Response {
	return Response{Status: status, Description: r.Description, Content: content2(produces, "application/json", n.schema(r.Schema)), Pos: position(n.spec.Source, r.GoLow().Description.KeyNode)}
}

// MergeParameters preserves path order, overriding by the (name,in) identity.
func MergeParameters(path, operation []Parameter) []Parameter {
	out := slices.Clone(path)
	for _, p := range operation {
		i := slices.IndexFunc(out, func(v Parameter) bool { return v.Name == p.Name && v.In == p.In })
		if i < 0 {
			out = append(out, p)
		} else {
			out[i] = p
		}
	}
	return out
}
