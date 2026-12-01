package loader

import (
	"github.com/pb33f/libopenapi/datamodel/high/v3"
	"github.com/pb33f/libopenapi/orderedmap"
	"strings"
)

func (n *normalizer) v3(doc *v3.Document) {
	n.spec.HasWebhooks = orderedmap.Len(doc.Webhooks) > 0
	if doc.Components != nil {
		n.components(doc.Components.Schemas, "#/components/schemas/")
	}
	if doc.Paths == nil {
		return
	}
	for path, p := range doc.Paths.PathItems.FromOldest() {
		out := Path{Path: path, Pos: n.sourcePosition(p.GoLow().RootNode, p.GoLow().GetIndex())}
		for _, v := range p.Parameters {
			out.Parameters = append(out.Parameters, n.parameter3(v))
		}
		for method, o := range p.GetOperations().FromOldest() {
			op := Operation{Method: strings.ToUpper(method), OperationID: o.OperationId, Summary: o.Summary, Description: o.Description, Tags: o.Tags, Pos: n.sourcePosition(o.GoLow().RootNode, o.GoLow().GetIndex())}
			for _, v := range o.Parameters {
				op.Parameters = append(op.Parameters, n.parameter3(v))
			}
			if b := o.RequestBody; b != nil {
				op.RequestBody = &RequestBody{Required: b.Required != nil && *b.Required, Description: b.Description, Content: n.content3(b.Content), Pos: n.sourcePosition(b.GoLow().RootNode, b.GoLow().GetIndex())}
			}
			if o.Responses != nil {
				for status, r := range o.Responses.Codes.FromOldest() {
					op.Responses = append(op.Responses, n.response3(status, r))
				}
				if r := o.Responses.Default; r != nil {
					op.Responses = append(op.Responses, n.response3("default", r))
				}
			}
			out.Operations = append(out.Operations, op)
		}
		n.spec.Paths = append(n.spec.Paths, out)
	}
}
func (n *normalizer) parameter3(p *v3.Parameter) Parameter {
	return Parameter{Name: p.Name, In: p.In, Description: p.Description, Required: p.Required != nil && *p.Required, Style: p.Style, Explode: p.Explode, Schema: n.schema(p.Schema), Content: n.content3(p.Content), Pos: n.sourcePosition(p.GoLow().RootNode, p.GoLow().GetIndex())}
}
func (n *normalizer) response3(status string, r *v3.Response) Response {
	return Response{Status: status, Description: r.Description, Content: n.content3(r.Content), Pos: n.sourcePosition(r.GoLow().RootNode, r.GoLow().GetIndex())}
}
func (n *normalizer) content3(m *orderedmap.Map[string, *v3.MediaType]) []MediaType {
	out := []MediaType{}
	for name, v := range m.FromOldest() {
		out = append(out, MediaType{Name: name, Schema: n.schema(v.Schema), ItemSchema: n.schema(v.ItemSchema)})
	}
	return out
}
