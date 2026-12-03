package main

import (
	"bytes"
	"fmt"
	"go/format"
	"go/token"
	"maps"
	"slices"
	"strconv"
	"strings"
)

type (
	generatedFile struct {
		Name    string
		Content []byte
	}
	source struct {
		buf  bytes.Buffer
		need map[string]bool
	}
)

var stdImports = map[string]string{
	"bytes": "bytes", "fmt": "fmt", "strings": "strings", "time": "time",
	"jsonv2": "encoding/json/v2", "jsontext": "encoding/json/jsontext",
	"defgo": "github.com/ecospec/defgo", "sse": "github.com/ecospec/defgo/sse",
}

func (s *source) pf(f string, a ...any) { fmt.Fprintf(&s.buf, f, a...) }
func (s *source) mark(t string) {
	for _, k := range []string{"time", "jsontext"} {
		if strings.Contains(t, k+".") {
			s.need[k] = true
		}
	}
}
func (s *source) doc(desc string, cs []string) {
	if len(cs) > 0 {
		desc += "\nRemarks: OpenAPI constraints: " + strings.Join(cs, "; ")
	}
	for l := range strings.SplitSeq(desc, "\n") {
		if l != "" {
			s.pf("// %s\n", l)
		}
	}
}
func (s *source) format(pkg string) ([]byte, error) {
	var out bytes.Buffer
	fmt.Fprintf(&out, "package %s\n", pkg)
	if len(s.need) > 0 {
		out.WriteString("import (\n")
		for _, k := range slices.Sorted(maps.Keys(s.need)) {
			if k == "jsonv2" {
				out.WriteString("jsonv2 ")
			}
			fmt.Fprintf(&out, "%q\n", stdImports[k])
		}
		out.WriteString(")\n")
	}
	out.Write(s.buf.Bytes())
	b, err := format.Source(out.Bytes())
	if err != nil {
		return nil, fmt.Errorf("emitter: %w\n%s", err, out.String())
	}
	return b, nil
}

func emit(b *irBundle, pkg string) ([]generatedFile, error) {
	if b == nil {
		return nil, fmt.Errorf("nil bundle")
	}
	if !token.IsIdentifier(pkg) || pkg == "_" {
		return nil, fmt.Errorf("invalid package name %q", pkg)
	}
	used, files := map[string]bool{}, map[string]*source{}
	for _, d := range b.Schemas {
		if used[d.Name] {
			return nil, fmt.Errorf("duplicate declaration %s", d.Name)
		}
		used[d.Name] = true
	}
	for _, op := range b.Operations {
		if used[op.Name] {
			return nil, fmt.Errorf("duplicate declaration %s", op.Name)
		}
		used[op.Name] = true
	}
	src := func(name string) *source {
		if files[name] == nil {
			files[name] = &source{need: map[string]bool{}}
		}
		return files[name]
	}
	for _, d := range b.Schemas {
		emitSchema(src("schema_"+kebabName(d.FileKey, "shared")+"_gen.go"), d, used)
	}
	for _, op := range b.Operations {
		emitOp(src("request_"+kebabName(op.Group, "default")+"_gen.go"), op, used)
	}
	names := slices.Sorted(maps.Keys(files))
	out := make([]generatedFile, len(names))
	for i, name := range names {
		data, err := files[name].format(pkg)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		out[i] = generatedFile{Name: name, Content: data}
	}
	return out, nil
}

func emitOp(s *source, op *operationDef, used map[string]bool) {
	in, out := "struct{}", "struct{}"
	if op.InputSchema != nil {
		in = op.InputSchema.goType()
	}
	if op.OutputSchema != nil {
		out = op.OutputSchema.goType()
	}
	s.mark(in)
	s.mark(out)
	pkg, custom := "defgo", !slices.Contains([]string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}, op.Method)
	if len(op.SSEEvents) > 0 {
		pkg, custom = "sse", op.Method != "GET" && op.Method != "POST"
	}
	fn := pkg + "." + op.Method
	if custom {
		fn = pkg + ".Define"
	}
	var mux strings.Builder
	if len(op.SSEEvents) > 0 {
		out = uniqueName(used, op.Name+"Event")
		s.pf("type %s interface{is%s()}\n", out, out)
		fmt.Fprintf(&mux, "sse.NewEventMux[%s]()", out)
		for i, ev := range op.SSEEvents {
			typ, payload, on := uniqueName(used, fmt.Sprintf("%sEvent%d", op.Name, i+1)), ev.Schema.goType(), "OnJSON"
			if payload == "string" {
				on = "OnText"
			}
			s.mark(payload)
			s.pf("type %s struct{Value %s}\nfunc (%s) is%s(){}\n", typ, payload, typ, out)
			fmt.Fprintf(&mux, ".%s(%q,func(v %s)%s{return %s{Value:v}})", on, ev.Name, payload, out, typ)
		}
	}
	s.need[pkg] = true
	s.doc(op.Description, nil)
	s.doc(op.Mixed2xxNote, nil)
	if op.ErrorSchema != nil {
		s.pf("// Errors decode into %s via (*defgo.HTTPError).DecodeJSON.\n", op.ErrorSchema.goType())
	}
	s.pf("var %s = %s[%s,%s](", op.Name, fn, in, out)
	if custom {
		s.pf("%q,", op.Method)
	}
	s.pf("%q,", op.PathTemplate)
	if len(op.SSEEvents) > 0 {
		s.pf("sse.WithEvents(%s),", mux.String())
	}
	s.pf("%s.WithMeta(map[string]any{\"name\":%q}))\n", pkg, op.Name)
}

func emitSchema(s *source, d *schemaDecl, used map[string]bool) {
	s.doc(d.Description, d.Constraints)
	switch d.Kind {
	case kindObject:
		s.pf("type %s struct {\n", d.Name)
		for _, f := range d.Fields {
			s.doc(f.Description, f.Constraints)
			ft, tag := f.goType(), f.structTag()
			if strings.ContainsRune(tag, '`') {
				tag = strconv.Quote(tag)
			} else {
				tag = "`" + tag + "`"
			}
			s.mark(ft)
			s.pf("%s %s %s\n", f.GoName, ft, tag)
		}
		if d.Additional != nil {
			rt := "map[string]" + d.Additional.goType()
			s.mark(rt)
			s.pf("AdditionalProperties %s `json:\",embed\"`\n", rt)
		}
		s.buf.WriteString("}\n")
		if d.StrictRequired && len(d.RequiredKeys) > 0 {
			emitStrictObject(s, d)
		}
	case kindIntersection:
		s.pf("type %s struct {\n", d.Name)
		for _, m := range d.Members {
			t := m.Schema.goType()
			if m.PointerPromoted {
				t = "*" + t
			}
			s.mark(t)
			s.pf("%s\n", t)
		}
		s.buf.WriteString("}\n")
		if hasJSONMethods(d, map[*schemaDecl]bool{}) {
			emitIntersection(s, d)
		}
	case kindUnion, kindDiscriminatedUnion:
		emitUnion(s, d, used)
	case kindEnum:
		typ := d.GoTypeHint
		if typ == "" || typ == "jsontext.Value" {
			typ = "string"
			if len(d.EnumValues) > 0 && d.EnumValues[0].Num {
				typ = "int64"
			}
		}
		s.pf("type %s %s\n", d.Name, typ)
		for _, v := range d.EnumValues {
			if string(v.Raw) != "null" {
				s.pf("const %s %s = %s\n", uniqueName(used, v.GoName), d.Name, v.Raw)
			}
		}
	default:
		typ := d.GoTypeHint
		if d.Kind == kindAlias {
			typ = d.Alias.goType()
		} else if d.Kind == kindArray {
			typ = "[]" + d.Element.goType()
		} else if d.Kind == kindMap {
			typ = "map[string]" + d.Element.goType()
		}
		if typ == "" {
			typ = "jsontext.Value"
		}
		s.mark(typ)
		s.pf("type %s = %s\n", d.Name, typ)
	}
}

func emitStrictObject(s *source, d *schemaDecl) {
	s.need["jsontext"], s.need["jsonv2"], s.need["fmt"], s.need["strings"] = true, true, true, true
	n, seenDecl := len(d.RequiredKeys), "var seen uint64"
	if n > 64 {
		seenDecl = fmt.Sprintf("var seen [%d]uint64", (n+63)/64)
	}
	mask := func(i int) string {
		if n <= 64 {
			return "seen"
		}
		return fmt.Sprintf("seen[%d]", i/64)
	}
	unknown := "if err:=dec.SkipValue();err!=nil{return err}\n"
	if d.Additional != nil {
		t := d.Additional.goType()
		unknown = fmt.Sprintf("var value %s;if err:=jsonv2.UnmarshalDecode(dec,&value);err!=nil{return err};if v.AdditionalProperties==nil{v.AdditionalProperties=make(map[string]%s)};v.AdditionalProperties[key]=value\n", t, t)
	}
	s.pf("func (v *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error {\ntok,err:=dec.ReadToken();if err!=nil{return err};if tok.Kind()!=jsontext.KindBeginObject{return fmt.Errorf(%q)}\n%s\nfor dec.PeekKind()!=jsontext.KindEndObject{keyToken,err:=dec.ReadToken();if err!=nil{return err};key:=keyToken.String();switch key{\n",
		d.Name, d.Name+": expected object", seenDecl)
	for _, f := range d.Fields {
		s.pf("case %q:if err:=jsonv2.UnmarshalDecode(dec,&v.%s);err!=nil{return err}\n", f.WireName, f.GoName)
		if i := slices.Index(d.RequiredKeys, f.WireName); i >= 0 {
			s.pf("%s|=uint64(1)<<%d\n", mask(i), i%64)
		}
	}
	for i, key := range d.RequiredKeys {
		if !slices.ContainsFunc(d.Fields, func(f objectField) bool { return f.WireName == key }) {
			s.pf("case %q:%s|=uint64(1)<<%d\n%s", key, mask(i), i%64, unknown)
		}
	}
	s.pf("default:\n%s}}\nif _,err:=dec.ReadToken();err!=nil{return err}\nvar missing []string\n", unknown)
	for i, key := range d.RequiredKeys {
		s.pf("if %s&(uint64(1)<<%d)==0{missing=append(missing,%q)}\n", mask(i), i%64, key)
	}
	s.pf("if len(missing)>0{return fmt.Errorf(%q,strings.Join(missing,\", \"))};return nil\n}\n", d.Name+": missing required fields: %s")
}

func emitIntersection(s *source, d *schemaDecl) {
	s.need["jsontext"], s.need["jsonv2"], s.need["fmt"], s.need["bytes"] = true, true, true, true
	s.pf("func (v *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error {raw,err:=dec.ReadValue();if err!=nil{return err};if raw.Kind()!=jsontext.KindBeginObject{return fmt.Errorf(%q)}\n", d.Name, d.Name+": expected object")
	for _, m := range d.Members {
		name := m.Schema.goType()
		if m.PointerPromoted {
			s.pf("if v.%s==nil{v.%s=new(%s)}\n", name, name, name)
		}
		s.pf("if err:=jsonv2.Unmarshal(raw,&v.%s);err!=nil{return err}\n", name)
	}
	s.pf("return nil}\nfunc (v %s) MarshalJSONTo(enc *jsontext.Encoder) error {\nfields:=map[string]jsontext.Value{}\n", d.Name)
	for _, m := range d.Members {
		name, cond := m.Schema.goType(), ""
		if m.PointerPromoted {
			cond = fmt.Sprintf("if v.%s!=nil", name)
		}
		s.pf("%s{\nraw,err:=jsonv2.Marshal(v.%s,jsonv2.Deterministic(true));if err!=nil{return err};dec:=jsontext.NewDecoder(bytes.NewReader(raw));tok,err:=dec.ReadToken();if err!=nil{return err};if tok.Kind()!=jsontext.KindBeginObject{return fmt.Errorf(%q)}\n"+
			"for dec.PeekKind()!=jsontext.KindEndObject{keyToken,err:=dec.ReadToken();if err!=nil{return err};key:=keyToken.String();value,err:=dec.ReadValue();if err!=nil{return err};if prior,ok:=fields[key];ok&&!bytes.Equal(prior,value){return fmt.Errorf(\"conflicting intersection key %%q\",key)};fields[key]=bytes.Clone(value)};if _,err:=dec.ReadToken();err!=nil{return err}\n}\n",
			cond, name, d.Name+": intersection member must encode an object")
	}
	s.buf.WriteString("return jsonv2.MarshalEncode(enc,fields,jsonv2.Deterministic(true))}\n")
}

func emitUnion(s *source, d *schemaDecl, used map[string]bool) {
	s.need["jsontext"], s.need["jsonv2"], s.need["fmt"] = true, true, true
	iface := uniqueName(used, d.Name+"Variant")
	s.pf("type %s interface{is%s()}\ntype %s struct{Value %s}\n", iface, iface, d.Name, iface)
	var names []string
	for i, v := range d.Variants {
		name := v.Schema.goType()
		if v.Schema == nil || !slices.Contains([]schemaKind{kindObject, kindIntersection, kindUnion, kindDiscriminatedUnion, kindEnum}, v.Schema.Kind) {
			s.mark(name)
			wrap := uniqueName(used, fmt.Sprintf("%sCase%d", d.Name, i+1))
			s.pf("type %s struct{Value %s}\nfunc (v %s) MarshalJSONTo(enc *jsontext.Encoder) error{return jsonv2.MarshalEncode(enc,v.Value)}\nfunc (v *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error{return jsonv2.UnmarshalDecode(dec,&v.Value)}\n", wrap, name, wrap, wrap)
			name = wrap
		}
		if !slices.Contains(names, name) {
			s.pf("func (%s) is%s(){}\n", name, iface)
		}
		names = append(names, name)
	}
	s.pf("func (u %s) MarshalJSONTo(enc *jsontext.Encoder) error{return jsonv2.MarshalEncode(enc,u.Value)}\nfunc (u *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error{raw,err:=dec.ReadValue();if err!=nil{return err}\n", d.Name, d.Name)
	if d.Kind == kindDiscriminatedUnion {
		s.pf("var tag struct{Value string %s};if err:=jsonv2.Unmarshal(raw,&tag);err!=nil{return err};switch tag.Value{\n", strconv.Quote("json:"+strconv.Quote(d.TagWireName)))
		for i, v := range d.Variants {
			if len(v.DiscriminatorValues) > 0 {
				tags := make([]string, len(v.DiscriminatorValues))
				for j, t := range v.DiscriminatorValues {
					tags[j] = strconv.Quote(t)
				}
				s.pf("case %s:var value %s;if err:=jsonv2.Unmarshal(raw,&value);err!=nil{return err};u.Value=value;return nil\n", strings.Join(tags, ","), names[i])
			}
		}
		s.pf("}\nreturn fmt.Errorf(%q,tag.Value)\n}\n", d.Name+": unknown discriminator %q")
		return
	}
	for _, name := range names {
		s.pf("{var value %s;if err:=jsonv2.Unmarshal(raw,&value);err==nil{u.Value=value;return nil}}\n", name)
	}
	s.pf("return fmt.Errorf(%q)\n}\n", d.Name+": no union variant matched")
}

func hasJSONMethods(d *schemaDecl, seen map[*schemaDecl]bool) bool {
	if d == nil {
		return false
	}
	if seen[d] {
		return true
	}
	seen[d] = true
	switch d.Kind {
	case kindObject:
		return d.StrictRequired && len(d.RequiredKeys) > 0
	case kindUnion, kindDiscriminatedUnion:
		return true
	case kindAlias:
		return d.Alias != nil && hasJSONMethods(d.Alias, seen)
	case kindIntersection:
		return len(d.Members) > 1 || slices.ContainsFunc(d.Members, func(m intersectionMember) bool { return hasJSONMethods(m.Schema, seen) })
	}
	return false
}
