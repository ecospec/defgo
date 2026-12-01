package emitter

import (
	"fmt"
	"slices"
	"strings"

	"github.com/defjs/defgo/cmd/defgo/internal/ir"
	"github.com/defjs/defgo/cmd/defgo/internal/params"
)

func refType(r *ir.SchemaRef) string {
	if r == nil {
		return "defgo.NoBody"
	}
	return r.GoType()
}
func field(r *ir.SchemaRef, name string) *ir.ObjectField {
	if r == nil || r.Decl == nil {
		return nil
	}
	d := r.Decl
	for d.Kind == ir.KindAlias && d.Alias != nil {
		d = d.Alias.Decl
	}
	if d.Object != nil {
		for _, f := range d.Object.Fields {
			if f.GoName == name {
				return &f
			}
		}
	}
	return nil
}
func guarded(b *strings.Builder, f *ir.ObjectField, value string, write func(string)) {
	if f != nil {
		switch f.Nullability {
		case ir.FieldOptionalOmit, ir.FieldRequiredNullable:
			b.WriteString("if " + value + "!=nil {\n")
			write("*" + value)
			b.WriteString("}\n")
			return
		case ir.FieldOptionalPatch:
			b.WriteString("if " + value + ".IsSet() {\n")
			write(value)
			b.WriteString("}\n")
			return
		}
	}
	write(value)
}
func (e *emission) operation(s *source, op *ir.Operation) ([]params.HelperID, error) {
	var b strings.Builder
	helpers := []params.HelperID{}
	in, out, errType := refType(op.InputSchema), refType(op.OutputSchema), refType(op.ErrorSchema)
	zero := op.InputSchema == nil
	placement := "defgo.BodyPlacement"
	fn, spec := "defgo."+op.Method, "defgo.BodySpec"
	custom := false
	switch op.Method {
	case "GET", "HEAD":
		spec = "defgo.QuerySpec"
		placement = "defgo.QueryPlacement"
	case "POST", "PUT", "PATCH", "DELETE":
	default:
		custom = true
	}
	eventMux := ""
	if op.SSE != nil {
		out = e.unique(op.Name + "Event")
		if err := s.add(fmt.Sprintf("type %s interface{is%s()}", out, out)); err != nil {
			return nil, err
		}
		eventMux = "sse.NewEventMux[" + out + "]()"
		for i, event := range op.SSE.Events {
			typ := e.unique(fmt.Sprintf("%sEvent%d", op.Name, i+1))
			payload := event.Schema.GoType()
			if err := s.add(fmt.Sprintf("type %s struct { Value %s };func (%s) is%s(){}", typ, payload, typ, out)); err != nil {
				return nil, err
			}
			if payload == "string" {
				eventMux += fmt.Sprintf(".OnText(%q,func(v string)%s{return %s{Value:v}})", event.Name, out, typ)
			} else {
				eventMux += fmt.Sprintf(".OnJSON(%q,func(v %s)%s{return %s{Value:v}})", event.Name, payload, out, typ)
			}
		}
		fn = "sse.DefineEventStream"
		spec = "sse.Spec"
		placement = "defgo.BodyPlacement"
		custom = false
	}
	args := in + "," + out + "," + errType
	builderArgs := "in " + in
	if zero && !custom {
		fn += "0"
		spec += "0"
		args = out + "," + errType
		builderArgs = ""
	}
	if op.Description != "" {
		for line := range strings.SplitSeq(op.Description, "\n") {
			fmt.Fprintln(&b, "// "+line)
		}
	}
	if op.Mixed2xxNote != "" {
		fmt.Fprintln(&b, "// "+op.Mixed2xxNote)
	}
	if custom {
		fmt.Fprintf(&b, "var %s = defgo.DefineRequest[%s](%q,%q,%q,", op.Name, args, op.Name, op.Method, op.PathTemplate)
	} else {
		fmt.Fprintf(&b, "var %s = %s[%s](%q,%s[%s]{Path:%q,", op.Name, fn, args, op.Name, spec, args, op.PathTemplate)
		if op.SSE != nil {
			fmt.Fprintf(&b, "Method:%q,Events:%s,", op.Method, eventMux)
		}
		b.WriteString("Builder:")
	}
	fmt.Fprintf(&b, "func(%s)(%s,error){\np:=%s{}\n", builderArgs, placement, placement)
	plan := op.BuilderPlan
	fail := "return " + placement + "{},err"
	if plan != nil && !zero {
		serialize := func(value, style, name string, explode, jsonContent, needsSerializer bool) string {
			if !needsSerializer {
				return scalarParam(value)
			}
			if jsonContent {
				return "func()(string,error){raw,err:=jsonv2.Marshal(" + value + ");return string(raw),err}()"
			}
			id := params.HelperSerializeSimpleParam
			if style == "label" {
				id = params.HelperSerializeLabelParam
			}
			if style == "matrix" {
				id = params.HelperSerializeMatrixParam
			}
			helpers = append(helpers, id)
			if style == "matrix" {
				return fmt.Sprintf("%s(%q,%s,%t)", id, name, value, explode)
			}
			return fmt.Sprintf("%s(%s,%t)", id, value, explode)
		}
		if len(plan.PathParams) > 0 {
			b.WriteString("p.Path=map[string]string{}\n")
		}
		for _, p := range plan.PathParams {
			v := "in." + p.PropName
			if plan.PathWrapperProp != "" {
				v = "in." + plan.PathWrapperProp + "." + p.PropName
			}
			fmt.Fprintf(&b, "{value,err:=%s;if err!=nil{%s};p.Path[%q]=value}\n", serialize(v, p.Style, p.RawName, p.Explode, p.IsJSONContent, p.NeedsSerializer), fail, p.TemplateName)
		}
		if plan.HasQuery {
			b.WriteString("p.Query=make(url.Values)\n")
			qf := field(op.InputSchema, "Query")
			if qf == nil {
				return nil, fmt.Errorf("%s: missing Query field", op.Name)
			}
			guarded(&b, qf, "in.Query", func(_ string) {
				if plan.QueryString != nil {
					helpers = append(helpers, params.HelperAppendFormQuery)
					b.WriteString("raw,err:=jsonv2.Marshal(in.Query);if err!=nil{" + fail + "};var values map[string]jsontext.Value;if err:=jsonv2.Unmarshal(raw,&values);err!=nil{" + fail + "};for name,value:=range values{if err:=appendFormQuery(p.Query,name,value,true);err!=nil{" + fail + "}}\n")
				} else {
					for _, p := range plan.QueryFields {
						guarded(&b, field(&qf.Schema, p.PropName), "in.Query."+p.PropName, func(v string) {
							if !p.NeedsSerializer {
								qfield := field(&qf.Schema, p.PropName)
								array := qfield != nil && schemaKind(qfield.Schema.Decl) == ir.KindArray
								value := v
								patchArray := array && qfield.Nullability == ir.FieldOptionalPatch
								if patchArray {
									fmt.Fprintf(&b, "if items,ok:=%s.Value();ok{\n", v)
									v = "items"
								}
								if array {
									fmt.Fprintf(&b, "for _,item:=range (%s){\n", v)
									value = "item"
								}
								fmt.Fprintf(&b, "{text,err:=%s;if err!=nil{%s};p.Query.Add(%q,text)}\n", scalarParam(value), fail, p.WireName)
								if array {
									b.WriteString("}\n")
								}
								if patchArray {
									b.WriteString("}\n")
								}
								return
							}
							id := params.HelperAppendFormQuery
							extra := fmt.Sprintf(",%t", p.Explode)
							switch p.Style {
							case "spaceDelimited":
								id = params.HelperAppendSpaceDelimitedQuery
								extra = ""
							case "pipeDelimited":
								id = params.HelperAppendPipeDelimitedQuery
								extra = ""
							case "deepObject":
								id = params.HelperAppendDeepObjectQuery
								extra = ""
							case "json":
								id = params.HelperAppendJSONQuery
								extra = ""
							case "tabDelimited":
								id = params.HelperAppendDelimited
								extra = "," + quote("\t")
							}
							helpers = append(helpers, id)
							fmt.Fprintf(&b, "if err:=%s(p.Query,%q,%s%s);err!=nil{%s}\n", id, p.WireName, v, extra, fail)
						})
					}
				}
			})
		}
		if len(plan.Headers) > 0 {
			b.WriteString("p.Headers=make(http.Header)\n")
			hf := field(op.InputSchema, "Headers")
			if hf == nil {
				return nil, fmt.Errorf("%s: missing Headers field", op.Name)
			}
			guarded(&b, hf, "in.Headers", func(_ string) {
				for _, p := range plan.Headers {
					guarded(&b, field(&hf.Schema, p.PropName), "in.Headers."+p.PropName, func(v string) {
						fmt.Fprintf(&b, "{value,err:=%s;if err!=nil{%s};p.Headers.Set(%q,value)}\n", serialize(v, "simple", p.WireName, p.Explode, p.IsJSONContent, p.NeedsSerializer), fail, p.WireName)
					})
				}
			})
		}
		if plan.HasBody && placement == "defgo.BodyPlacement" {
			bf := field(op.InputSchema, "Body")
			guarded(&b, bf, "in.Body", func(v string) {
				media, _, _ := strings.Cut(op.BodyMediaType, ";")
				if bf != nil && bf.Nullability == ir.FieldOptionalPatch && (media == "text/plain" || media == "application/octet-stream" || media == "multipart/form-data") {
					fmt.Fprintf(&b, "bodyValue,ok:=in.Body.Value();if !ok{return p,fmt.Errorf(%q)}\n", "null is not a valid "+media+" body")
					v = "bodyValue"
				}
				switch media {
				case "text/plain":
					fmt.Fprintf(&b, "p.Body=defgo.Text(%s)\n", v)
				case "application/octet-stream":
					fmt.Fprintf(&b, "p.Body=defgo.Bytes(%s)\n", v)
				case "application/x-www-form-urlencoded":
					helpers = append(helpers, params.HelperAppendFormQuery)
					b.WriteString("raw,err:=jsonv2.Marshal(in.Body);if err!=nil{" + fail + "};var values map[string]jsontext.Value;if err:=jsonv2.Unmarshal(raw,&values);err!=nil{" + fail + "};form:=make(url.Values);for name,value:=range values{if err:=appendFormQuery(form,name,value,true);err!=nil{" + fail + "}};p.Body=form\n")
				case "multipart/form-data":
					fmt.Fprintf(&b, "raw,err:=jsonv2.Marshal(%s);if err!=nil{%s};if jsontext.Value(raw).Kind()!=jsontext.KindBeginObject{return p,fmt.Errorf(\"multipart body must be an object\")};var fields map[string]jsontext.Value;if err:=jsonv2.Unmarshal(raw,&fields);err!=nil{%s}\n", v, fail, fail)
					b.WriteString("p.Body=defgo.MultipartBody{Build:func(w *multipart.Writer)error{for name,value:=range fields{\n")
					fields := map[string]bool{}
					binaryFallback := multipartFields(op.BodySchema.Decl, fields, map[*ir.SchemaDecl]bool{})
					binaryKeys, plainKeys := []string{}, []string{}
					for name, binary := range fields {
						if binary {
							binaryKeys = append(binaryKeys, quote(name))
						} else {
							plainKeys = append(plainKeys, quote(name))
						}
					}
					slices.Sort(binaryKeys)
					slices.Sort(plainKeys)
					if binaryFallback || len(binaryKeys) > 0 {
						fmt.Fprintf(&b, "binary:=%t\n", binaryFallback)
						if len(binaryKeys) > 0 || len(plainKeys) > 0 {
							b.WriteString("switch name{\n")
							if len(binaryKeys) > 0 {
								b.WriteString("case " + strings.Join(binaryKeys, ",") + ":binary=true\n")
							}
							if len(plainKeys) > 0 {
								b.WriteString("case " + strings.Join(plainKeys, ",") + ":binary=false\n")
							}
							b.WriteString("}\n")
						}
						b.WriteString("if binary{if value.Kind()==jsontext.KindNull{return fmt.Errorf(\"null multipart file: %s\",name)};var data []byte;if err:=jsonv2.Unmarshal(value,&data);err!=nil{return err};part,err:=w.CreateFormFile(name,name);if err!=nil{return err};if _,err:=part.Write(data);err!=nil{return err};continue}\n")
					}
					fmt.Fprintf(&b, "text,err:=%s;if err!=nil{return err};if err:=w.WriteField(name,text);err!=nil{return err}\n", scalarParam("value"))
					b.WriteString("};return nil}}\n")

				default:
					fmt.Fprintf(&b, "p.Body=%s\n", v)
				}
			})
		}
	}
	b.WriteString("return p,nil\n}")
	if custom {
		b.WriteString(")\n")
	} else {
		b.WriteString("})\n")
	}
	return helpers, s.add(b.String())
}

func scalarParam(value string) string {
	return "func()(string,error){raw,err:=jsonv2.Marshal(" + value + ");if err!=nil{return \"\",err};if len(raw)>0&&raw[0]=='\"'{var text string;err=jsonv2.Unmarshal(raw,&text);return text,err};return string(raw),nil}()"
}
func schemaKind(d *ir.SchemaDecl) ir.Kind {
	seen := map[*ir.SchemaDecl]bool{}
	for d != nil && !seen[d] {
		seen[d] = true
		if d.Kind != ir.KindAlias || d.Alias == nil {
			return d.Kind
		}
		d = d.Alias.Decl
	}
	return ir.KindUnknown
}

func isBinary(d *ir.SchemaDecl) bool {
	seen := map[*ir.SchemaDecl]bool{}
	for d != nil && !seen[d] {
		seen[d] = true
		if d.Kind != ir.KindAlias || d.Alias == nil {
			return d.GoTypeHint == "[]byte"
		}
		d = d.Alias.Decl
	}
	return false
}
func multipartFields(d *ir.SchemaDecl, fields map[string]bool, seen map[*ir.SchemaDecl]bool) bool {
	if d == nil || seen[d] {
		return false
	}
	seen[d] = true
	switch d.Kind {
	case ir.KindAlias:
		if d.Alias != nil {
			return multipartFields(d.Alias.Decl, fields, seen)
		}
	case ir.KindMap:
		return d.Element != nil && isBinary(d.Element.Decl)
	case ir.KindObject:
		for _, f := range d.Object.Fields {
			fields[f.WireName] = isBinary(f.Schema.Decl)
		}
		return d.Object.AdditionalProperties != nil && isBinary(d.Object.AdditionalProperties.Decl)
	case ir.KindIntersection:
		binary := false
		for _, m := range d.Intersection.Members {
			binary = multipartFields(m.Schema.Decl, fields, seen) || binary
		}
		return binary
	}
	return false
}
