package ir

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
	"github.com/ecospec/defgo/cmd/defgo/internal/params"
)

// Lower runs operations first, then otherwise unreferenced components. Input
// specs are never mutated and may be lowered repeatedly with different options.
func Lower(spec *loader.Spec, options LoweringOptions) (*Bundle, []diag.Diagnostic) {
	l := &lowering{options: options, bundle: &Bundle{}, schemas: map[*loader.Schema]*SchemaDecl{}, components: map[*loader.Schema]bool{}, names: map[string]bool{}}
	if spec == nil {
		return nil, []diag.Diagnostic{{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: "nil specification"}}
	}
	if options.ErrorStrategy != "" && options.ErrorStrategy != ErrorStrategyNone && options.ErrorStrategy != ErrorStrategyUnion || options.Mixed2xxStrategy != "" && options.Mixed2xxStrategy != Mixed2xxOmit && options.Mixed2xxStrategy != Mixed2xxSplit {
		return nil, []diag.Diagnostic{{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: "invalid lowering strategy"}}
	}
	for _, s := range spec.Schemas {
		l.components[s] = true
	}
	if spec.HasWebhooks {
		l.warn(diag.CLI_UNSUPPORTED_WEBHOOKS, "webhooks are not emitted", "webhooks", diag.SourcePos{File: spec.Source})
	}
	for _, path := range spec.Paths {
		for _, op := range path.Operations {
			selector := op.Method + " " + path.Path
			matches := func(list []string) bool {
				return slices.Contains(list, selector) || (op.OperationID != "" && slices.Contains(list, op.OperationID))
			}
			if len(options.Include) > 0 && !matches(options.Include) || matches(options.Exclude) {
				continue
			}
			l.operation(path, op)
		}
	}
	for _, s := range spec.Schemas {
		if l.schemas[s] == nil {
			l.schema(s, s.ComponentName, "shared")
		}
	}
	l.analyze()
	return l.bundle, l.diagnostics
}
func (l *lowering) warn(code diag.Code, message, location string, pos diag.SourcePos) {
	l.diagnostics = append(l.diagnostics, diag.Diagnostic{Code: code, Severity: diag.SeverityWarning, Message: message, Location: location, Pos: pos})
}
func (l *lowering) operationName(base, group string, pos diag.SourcePos) string {
	name := params.GoName(base)
	if l.names[name] {
		l.warn(diag.CLI_DUPLICATE_OPERATION_NAME, "duplicate operation name "+name, group, pos)
		for i := 2; ; i++ {
			candidate := fmt.Sprintf("%s%d", name, i)
			if !l.names[candidate] {
				name = candidate
				break
			}
		}
	}
	l.names[name] = true
	return name
}
func (l *lowering) operation(path loader.Path, source loader.Operation) {
	group := "default"
	if len(source.Tags) > 0 {
		group = params.KebabName(source.Tags[0], "default")
	}
	base := source.OperationID
	if base == "" {
		base = source.Method + " " + path.Path
	}
	name := l.operationName(base, group, source.Pos)
	op := &Operation{Name: name, OperationID: source.OperationID, Group: group, Method: source.Method, Path: path.Path, Description: source.Description, Pos: source.Pos}
	merged := loader.MergeParameters(path.Parameters, source.Parameters)
	body := source.RequestBody
	if body != nil && (source.Method == "GET" || source.Method == "HEAD") {
		l.warn(diag.CLI_GET_HEAD_BODY_IGNORED, "request body ignored for "+source.Method, path.Path, source.Pos)
		body = nil
	}
	inputs := []params.Parameter{}
	for _, p := range merged {
		s, media := parameterSchema(p)
		shape := params.Scalar
		nullable := false
		if s != nil {
			s = s.Resolved()
			nullable = s.Nullable
			shape = parameterShape(s, map[*loader.Schema]bool{})
		}
		inputs = append(inputs, params.Parameter{Name: p.Name, In: p.In, Style: p.Style, MediaType: media, Description: p.Description, Required: p.Required, Nullable: nullable, Explode: p.Explode, Shape: shape, Pos: p.Pos})
	}
	converted, plan, ds := params.Plan(path.Path, inputs, body != nil, source.Pos)
	l.diagnostics = append(l.diagnostics, ds...)
	if converted == "" && path.Path != "" {
		return
	}
	op.PathTemplate, op.BuilderPlan = converted, plan
	usedMerged := make([]bool, len(merged))
	takeParam := func(in, wireName string) (loader.Parameter, bool) {
		for i, lp := range merged {
			if !usedMerged[i] && lp.In == in && lp.Name == wireName {
				usedMerged[i] = true
				return lp, true
			}
		}
		return loader.Parameter{}, false
	}
	inputFields := []ObjectField{}
	for _, p := range plan.PathParams {
		lp, has := takeParam("path", p.RawName)
		var s *loader.Schema
		if !p.FallbackString && has {
			s, _ = parameterSchema(lp)
		}
		if s == nil {
			s = &loader.Schema{Types: []string{"string"}}
		}
		r := l.schema(s, name+p.PropName, group)
		if gt := r.GoType(); gt == "jsontext.Value" || gt == "[]byte" {
			l.warn(diag.CLI_UNSUPPORTED_PARAM_STYLE, "unsupported path parameter schema type "+gt+" mapped to string", lp.In+" "+lp.Name, lp.Pos)
			r = l.schema(&loader.Schema{Types: []string{"string"}}, name+p.PropName, group)
		}
		op.Parameters = append(op.Parameters, Parameter{Name: p.RawName, In: "path", PropName: p.PropName, Schema: r, Required: true})
		inputFields = append(inputFields, ObjectField{
			GoName:      p.PropName,
			WireName:    p.RawName,
			BindingTag:  wireBindingTag("path", p.TemplateName, true),
			Schema:      r,
			Required:    true,
			Nullability: FieldRequiredValue,
			Description: lp.Description,
		})
	}
	addWireParam := func(loc, prop, wireName string, required bool) {
		lp, _ := takeParam(loc, wireName)
		s, _ := parameterSchema(lp)
		r := l.schema(s, name+prop, group)
		if gt := r.GoType(); gt == "jsontext.Value" || gt == "[]byte" {
			l.warn(diag.CLI_UNSUPPORTED_PARAM_STYLE, "unsupported "+loc+" parameter type "+gt+" omitted", lp.In+" "+lp.Name, lp.Pos)
			return
		}
		op.Parameters = append(op.Parameters, Parameter{Name: wireName, In: loc, PropName: prop, Schema: r, Required: required})
		inputFields = append(inputFields, ObjectField{
			GoName:      prop,
			WireName:    wireName,
			BindingTag:  wireBindingTag(loc, wireName, required),
			Schema:      r,
			Required:    required,
			Nullable:    r.Nullable,
			Nullability: FieldNullability(required, r.Nullable),
			Description: lp.Description,
		})
	}
	for _, p := range plan.QueryFields {
		addWireParam("query", p.PropName, p.WireName, p.Required)
	}
	for _, p := range plan.Headers {
		addWireParam("header", p.PropName, p.WireName, p.Required)
	}
	if body != nil {
		s, media := preferredSchema(body.Content)
		op.BodyMediaType = media
		r := l.schema(s, name+"Body", group)
		op.BodySchema = &r
		inputFields = append(inputFields, ObjectField{
			GoName:      "Body",
			WireName:    "Body",
			BindingTag:  wireBindingTag("body", bodyBindingMode(media), body.Required),
			Schema:      r,
			Required:    body.Required,
			Nullable:    r.Nullable,
			Nullability: FieldNullability(body.Required, r.Nullable),
			Description: body.Description,
		})
	}
	if len(inputFields) > 0 {
		decl := &SchemaDecl{
			Name:    l.unique(name + "Input"),
			FileKey: group,
			Kind:    KindObject,
			Object:  &ObjectSchema{Fields: inputFields},
		}
		l.bundle.Schemas = append(l.bundle.Schemas, decl)
		ref := SchemaRef{Decl: decl}
		op.InputSchema = &ref
	}
	success, errorsSchemas := []*loader.Schema{}, []*loader.Schema{}
	bodyStatuses, emptyStatuses := []string{}, []string{}
	for _, response := range source.Responses {
		if strings.HasPrefix(response.Status, "2") {
			hasBody := len(response.Content) > 0
			if hasBody {
				bodyStatuses = append(bodyStatuses, response.Status)
			} else {
				emptyStatuses = append(emptyStatuses, response.Status)
			}
			for _, m := range response.Content {
				if m.Name == "text/event-stream" {
					s := m.ItemSchema
					if s == nil {
						s = m.Schema
					}
					op.SSE = l.sse(s, name, group)
					continue
				}
				if jsonMedia(m.Name) && m.Schema != nil {
					success = appendUniqueSchema(success, m.Schema)
				}
			}
		} else if response.Status == "default" || strings.HasPrefix(response.Status, "4") || strings.HasPrefix(response.Status, "5") {
			if l.options.ErrorStrategy == ErrorStrategyUnion {
				for _, m := range response.Content {
					if jsonMedia(m.Name) && m.Schema != nil {
						errorsSchemas = appendUniqueSchema(errorsSchemas, m.Schema)
					}
				}
			}
		}
	}
	if len(success) > 0 {
		r := l.schema(unionOf(success), name+"Output", group)
		op.OutputSchema = &r
	}
	if len(errorsSchemas) > 0 {
		r := l.schema(unionOf(errorsSchemas), name+"Error", group)
		op.ErrorSchema = &r
	}
	op.SuccessStatuses = append(slices.Clone(bodyStatuses), emptyStatuses...)
	l.bundle.Operations = append(l.bundle.Operations, op)
	if len(bodyStatuses) > 0 && len(emptyStatuses) > 0 {
		op.Mixed2xxNote = "body responses " + strings.Join(bodyStatuses, ", ") + " coexist with empty responses " + strings.Join(emptyStatuses, ", ")
		l.warn(diag.CLI_MIXED_2XX_RESPONSE, op.Mixed2xxNote, path.Path, source.Pos)
		if l.options.Mixed2xxStrategy == Mixed2xxSplit {
			empty := *op
			empty.Name = l.operationName(name+"NoContent", group, source.Pos)
			empty.OutputSchema = nil
			empty.SSE = nil
			empty.SuccessStatuses = emptyStatuses
			op.SuccessStatuses = bodyStatuses
			l.bundle.Operations = append(l.bundle.Operations, &empty)
		} else {
			op.OutputSchema = nil
		}
	}
}
func parameterSchema(p loader.Parameter) (*loader.Schema, string) {
	if len(p.Content) > 0 {
		return p.Content[0].Schema, p.Content[0].Name
	}
	return p.Schema, ""
}
func preferredSchema(content []loader.MediaType) (*loader.Schema, string) {
	for _, m := range content {
		if jsonMedia(m.Name) {
			return m.Schema, m.Name
		}
	}
	if len(content) > 0 {
		return content[0].Schema, content[0].Name
	}
	return nil, ""
}
func appendUniqueSchema(list []*loader.Schema, s *loader.Schema) []*loader.Schema {
	for _, v := range list {
		if v == s || (v.Ref != "" && v.Ref == s.Ref) {
			return list
		}
	}
	return append(list, s)
}
func unionOf(s []*loader.Schema) *loader.Schema {
	if len(s) == 1 {
		return s[0]
	}
	return &loader.Schema{OneOf: s}
}
func (l *lowering) sse(s *loader.Schema, name, file string) *SSEOperation {
	out := &SSEOperation{}
	if s != nil {
		s = s.Resolved()
	}
	if s != nil && len(s.OneOf) > 0 {
		for i, v := range s.OneOf {
			events := []string{}
			if s.Discriminator != nil {
				for _, m := range s.Discriminator.Mapping {
					if loader.CanonicalRef(m.Ref) == loader.CanonicalRef(v.Ref) || m.Ref == v.ComponentName {
						events = append(events, m.Value)
					}
				}
			}
			if len(events) == 0 && s.Discriminator != nil {
				resolved := v.Resolved()
				for _, p := range resolved.Properties {
					if p.Name == s.Discriminator.PropertyName && p.Schema != nil {
						if tag := p.Schema.Resolved(); tag.HasConst {
							events = append(events, fmt.Sprint(tag.Const))
						}
					}
				}
			}
			if len(events) == 0 {
				event := v.ComponentName
				if event == "" {
					event = fmt.Sprintf("message%d", i+1)
				}
				events = []string{event}
			}
			r := l.schema(v, name+params.GoName(events[0])+"Event", file)
			for _, event := range events {
				out.Events = append(out.Events, SSEEvent{Name: event, Schema: r})
			}
		}
	} else {
		out.Events = []SSEEvent{{Name: "message", Schema: l.schema(s, name+"MessageEvent", file)}}
	}
	return out
}
func wireBindingTag(kind, name string, required bool) string {
	options := ""
	if kind != "path" && !required {
		options = ",omitzero"
	}
	return kind + ":" + strconv.Quote(name+options)
}

func bodyBindingMode(mediaType string) string {
	media, _, _ := strings.Cut(mediaType, ";")
	switch strings.TrimSpace(strings.ToLower(media)) {
	case "application/x-www-form-urlencoded":
		return "form"
	case "multipart/form-data":
		return "multipart"
	case "text/plain", "application/octet-stream":
		return "raw"
	default:
		return "json"
	}
}

// Non-scalar, complex, or ambiguous parameter schemas are flagged so Plan can
// fall back path params to string or omit unsupported query/header params.
func parameterShape(s *loader.Schema, seen map[*loader.Schema]bool) params.Shape {
	if s == nil {
		return params.Object
	}
	s = s.Resolved()
	if seen[s] {
		return params.Object
	}
	seen[s] = true
	if slices.Contains(s.Types, "object") || len(s.Properties) > 0 || s.AdditionalProperties != nil || len(s.AllOf) > 0 || s.Format == "binary" || s.Format == "byte" {
		return params.Object
	}
	types := []string{}
	for _, t := range s.Types {
		if t != "null" {
			types = append(types, t)
		}
	}
	if len(types) > 1 {
		return params.Object
	}
	for _, members := range [][]*loader.Schema{s.OneOf, s.AnyOf} {
		if len(members) > 0 {
			var nonnull []*loader.Schema
			for _, m := range members {
				if !nullOnly(m) {
					nonnull = append(nonnull, m)
				}
			}
			if len(nonnull) > 1 {
				return params.Object
			}
			if len(nonnull) == 1 {
				return parameterShape(nonnull[0], seen)
			}
		}
	}
	if slices.Contains(types, "array") {
		if s.Items == nil || parameterShape(s.Items, seen) != params.Scalar {
			return params.Object
		}
		return params.Array
	}
	if len(types) == 0 && len(s.Enum) == 0 && !s.HasConst {
		return params.Object
	}
	return params.Scalar
}
