package ir

import (
	"fmt"
	"slices"
	"strings"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"github.com/defjs/defgo/cmd/defgo/internal/loader"
	"github.com/defjs/defgo/cmd/defgo/internal/params"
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
	plans := []*params.BuilderPlan{}
	for _, op := range l.bundle.Operations {
		plans = append(plans, op.BuilderPlan)
	}
	helpers := params.CollectBundleHelpers(plans)
	for _, op := range l.bundle.Operations {
		if op.BuilderPlan.QueryString != nil || op.BodyMediaType == "application/x-www-form-urlencoded" {
			helpers = append(helpers, params.HelperAppendFormQuery)
		}
	}
	l.bundle.UtilClosure = params.ResolveHelperClosure(helpers)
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
	converted, plan, ds := params.Plan(path.Path, inputs, body != nil, body != nil && body.Required, source.Pos)
	l.diagnostics = append(l.diagnostics, ds...)
	if converted == "" && path.Path != "" {
		return
	}
	op.PathTemplate, op.BuilderPlan = converted, plan
	for _, p := range plan.PathParams {
		if !slices.ContainsFunc(merged, func(v loader.Parameter) bool { return v.In == "path" && v.Name == p.RawName }) {
			merged = append(merged, loader.Parameter{Name: p.RawName, In: "path", Style: "simple", Required: true, Schema: &loader.Schema{Types: []string{"string"}}, Pos: source.Pos})
		}
	}
	input := &loader.Schema{Types: []string{"object"}}
	pathInput, queryInput, headerInput := &loader.Schema{Types: []string{"object"}}, &loader.Schema{Types: []string{"object"}}, &loader.Schema{Types: []string{"object"}}
	for _, p := range merged {
		prop := ""
		switch p.In {
		case "path":
			for _, v := range plan.PathParams {
				if v.RawName == p.Name {
					prop = v.PropName
				}
			}
		case "query":
			for _, v := range plan.QueryFields {
				if v.WireName == p.Name {
					prop = v.PropName
				}
			}
		case "header":
			for _, v := range plan.Headers {
				if v.WireName == p.Name {
					prop = v.PropName
				}
			}
		case "querystring":
			if plan.QueryString != nil && plan.QueryString.PropName == params.GoName(p.Name) {
				prop = plan.QueryString.PropName
			}
		}
		if prop == "" {
			continue
		}
		s, _ := parameterSchema(p)
		r := l.schema(s, name+prop, group)
		op.Parameters = append(op.Parameters, Parameter{Name: p.Name, In: p.In, PropName: prop, Schema: r, Required: p.Required})
		switch p.In {
		case "path":
			addProperty(pathInput, prop, s, true)
		case "query":
			addProperty(queryInput, prop, s, p.Required)
		case "header":
			addProperty(headerInput, prop, s, p.Required)
		case "querystring":
			addProperty(input, "Query", s, p.Required)
		}
	}
	if len(pathInput.Properties) > 0 {
		if plan.PathWrapperProp != "" {
			addProperty(input, "Path", pathInput, true)
		} else {
			input.Properties = append(input.Properties, pathInput.Properties...)
			input.Required = append(input.Required, pathInput.Required...)
		}
	}
	if len(queryInput.Properties) > 0 {
		addProperty(input, "Query", queryInput, plan.QueryRequired)
	}
	if len(headerInput.Properties) > 0 {
		addProperty(input, "Headers", headerInput, plan.HeadersRequired)
	}
	if body != nil {
		s, media := preferredSchema(body.Content)
		op.BodyMediaType = media
		r := l.schema(s, name+"Body", group)
		op.BodySchema = &r
		addProperty(input, "Body", s, body.Required)
	}
	if len(input.Properties) > 0 {
		r := l.schema(input, name+"Input", group)
		op.InputSchema = &r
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
func addProperty(object *loader.Schema, name string, s *loader.Schema, required bool) {
	object.Properties = append(object.Properties, loader.Property{Name: name, Schema: s})
	if required {
		object.Required = append(object.Required, name)
	}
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

// A nullable or polymorphic parameter still needs its aggregate serializer.
func parameterShape(s *loader.Schema, seen map[*loader.Schema]bool) params.Shape {
	if s == nil {
		return params.Scalar
	}
	s = s.Resolved()
	if seen[s] {
		return params.Object
	}
	seen[s] = true
	if slices.Contains(s.Types, "object") || len(s.Properties) > 0 || s.AdditionalProperties != nil || len(s.AllOf) > 0 {
		return params.Object
	}
	shape := params.Scalar
	if slices.Contains(s.Types, "array") {
		shape = params.Array
	}
	for _, members := range [][]*loader.Schema{s.OneOf, s.AnyOf} {
		for _, member := range members {
			child := parameterShape(member, seen)
			if child == params.Object {
				return child
			}
			if child == params.Array {
				shape = child
			}
		}
	}
	return shape
}
