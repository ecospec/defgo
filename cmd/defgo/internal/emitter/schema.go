package emitter

import (
	"fmt"
	"go/ast"
	"go/token"
	"slices"
	"strings"

	"github.com/ecospec/defgo/cmd/defgo/internal/ir"
)

func (e *emission) schema(s *source, d *ir.SchemaDecl) error {
	switch d.Kind {
	case ir.KindObject:
		fields := []*ast.Field{}
		for _, f := range d.Object.Fields {
			fields = append(fields, &ast.Field{Names: []*ast.Ident{ast.NewIdent(f.GoName)}, Type: expr(f.GoType()), Tag: &ast.BasicLit{Kind: token.STRING, Value: tagLiteral(f.StructTag())}, Doc: doc(f.Description, f.Constraints)})
		}
		if r := d.Object.AdditionalProperties; r != nil {
			fields = append(fields, &ast.Field{Names: []*ast.Ident{ast.NewIdent("AdditionalProperties")}, Type: expr("map[string]" + r.GoType()), Tag: &ast.BasicLit{Kind: token.STRING, Value: tagLiteral(`json:",embed"`)}})
		}
		s.typeDecl(d.Name, &ast.StructType{Fields: &ast.FieldList{List: fields}}, d.Description, d.Constraints, false)
		if d.Object.StrictRequired && len(d.Object.RequiredWireKeys) > 0 {
			return strictObject(s, d)
		}
	case ir.KindIntersection:
		fields := []*ast.Field{}
		for _, m := range d.Intersection.Members {
			t := m.Schema.GoType()
			if m.PointerPromoted {
				t = "*" + t
			}
			fields = append(fields, &ast.Field{Type: expr(t)})
		}
		s.typeDecl(d.Name, &ast.StructType{Fields: &ast.FieldList{List: fields}}, d.Description, d.Constraints, false)
		if hasJSONMethods(d, map[*ir.SchemaDecl]bool{}) {
			return intersection(s, d)
		}
	case ir.KindUnion, ir.KindDiscriminatedUnion:
		return e.union(s, d)
	case ir.KindEnum:
		typ := d.GoTypeHint
		if typ == "" || typ == "jsontext.Value" {
			typ = "string"
			if len(d.Enum.Values) > 0 && d.Enum.Values[0].Type == "number" {
				typ = "int64"
			}
		}
		s.typeDecl(d.Name, expr(typ), d.Description, d.Constraints, false)
		for _, v := range d.Enum.Values {
			if string(v.Raw) == "null" {
				continue
			}
			name := e.unique(v.GoName)
			if err := s.add(fmt.Sprintf("const %s %s = %s", name, d.Name, v.Raw)); err != nil {
				return err
			}
		}
	case ir.KindAlias:
		s.typeDecl(d.Name, expr(d.Alias.GoType()), d.Description, d.Constraints, true)
	default:
		typ := d.GoTypeHint
		switch d.Kind {
		case ir.KindArray:
			typ = "[]jsontext.Value"
			if d.Element != nil {
				typ = "[]" + d.Element.GoType()
			}
		case ir.KindMap:
			typ = "map[string]jsontext.Value"
			if d.Element != nil {
				typ = "map[string]" + d.Element.GoType()
			}
		}
		if typ == "" {
			typ = "jsontext.Value"
		}
		// Aliases preserve standard codecs (notably time.Time) and scalar assignability.
		s.typeDecl(d.Name, expr(typ), d.Description, d.Constraints, true)
	}
	return nil
}
func strictObject(s *source, d *ir.SchemaDecl) error {
	var b strings.Builder
	fmt.Fprintf(&b, "func (v *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error {\n tok,err:=dec.ReadToken();if err!=nil{return err};if tok.Kind()!=jsontext.KindBeginObject{return fmt.Errorf(%q)}\n", d.Name, d.Name+": expected object")
	n := len(d.Object.RequiredWireKeys)
	mask := func(i int) string {
		if n <= 64 {
			return "seen"
		}
		return fmt.Sprintf("seen[%d]", i/64)
	}
	if n <= 64 {
		b.WriteString("var seen uint64\n")
	} else {
		fmt.Fprintf(&b, "var seen [%d]uint64\n", (n+63)/64)
	}
	b.WriteString("for dec.PeekKind()!=jsontext.KindEndObject { keyToken,err:=dec.ReadToken();if err!=nil{return err};key:=keyToken.String();switch key{\n")
	for _, f := range d.Object.Fields {
		fmt.Fprintf(&b, "case %q: if err:=jsonv2.UnmarshalDecode(dec,&v.%s);err!=nil{return err}\n", f.WireName, f.GoName)
		if i := slices.Index(d.Object.RequiredWireKeys, f.WireName); i >= 0 {
			fmt.Fprintf(&b, "%s |= uint64(1)<<%d\n", mask(i), i%64)
		}
	}
	// JSON Schema permits required names that are not declared properties.
	for i, key := range d.Object.RequiredWireKeys {
		if !slices.ContainsFunc(d.Object.Fields, func(f ir.ObjectField) bool { return f.WireName == key }) {
			fmt.Fprintf(&b, "case %q: %s |= uint64(1)<<%d\n", key, mask(i), i%64)
			writeUnknown(&b, d)
		}
	}
	b.WriteString("default:\n")
	writeUnknown(&b, d)
	b.WriteString("}}\nif _,err:=dec.ReadToken();err!=nil{return err}\nvar missing []string\n")
	for i, key := range d.Object.RequiredWireKeys {
		fmt.Fprintf(&b, "if %s & (uint64(1)<<%d)==0 {missing=append(missing,%q)}\n", mask(i), i%64, key)
	}
	fmt.Fprintf(&b, "if len(missing)>0{return fmt.Errorf(%q,strings.Join(missing,\", \"))};return nil\n}\n", d.Name+": missing required fields: %s")
	return s.add(b.String())
}
func writeUnknown(b *strings.Builder, d *ir.SchemaDecl) {
	if r := d.Object.AdditionalProperties; r != nil {
		fmt.Fprintf(b, "var value %s; if err:=jsonv2.UnmarshalDecode(dec,&value);err!=nil{return err};if v.AdditionalProperties==nil{v.AdditionalProperties=make(map[string]%s)};v.AdditionalProperties[key]=value\n", r.GoType(), r.GoType())
	} else {
		b.WriteString("if err:=dec.SkipValue();err!=nil{return err}\n")
	}
}
func intersection(s *source, d *ir.SchemaDecl) error {
	var b strings.Builder
	fmt.Fprintf(&b, "func (v *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error {raw,err:=dec.ReadValue();if err!=nil{return err};if raw.Kind()!=jsontext.KindBeginObject{return fmt.Errorf(%q)}\n", d.Name, d.Name+": expected object")
	for _, m := range d.Intersection.Members {
		name := m.Schema.GoType()
		if m.PointerPromoted {
			fmt.Fprintf(&b, "if v.%s==nil{v.%s=new(%s)}\n", name, name, name)
		}
		fmt.Fprintf(&b, "if err:=jsonv2.Unmarshal(raw,&v.%s);err!=nil{return err}\n", name)
	}
	b.WriteString("return nil}\n")
	fmt.Fprintf(&b, "func (v %s) MarshalJSONTo(enc *jsontext.Encoder) error {\n fields:=map[string]jsontext.Value{}\n", d.Name)
	for _, m := range d.Intersection.Members {
		name := m.Schema.GoType()
		if m.PointerPromoted {
			fmt.Fprintf(&b, "if v.%s!=nil {\n", name)
		} else {
			b.WriteString("{\n")
		}
		fmt.Fprintf(&b, "raw,err:=jsonv2.Marshal(v.%s,jsonv2.Deterministic(true));if err!=nil{return err};dec:=jsontext.NewDecoder(bytes.NewReader(raw));tok,err:=dec.ReadToken();if err!=nil{return err};if tok.Kind()!=jsontext.KindBeginObject{return fmt.Errorf(%q)}\n", name, d.Name+": intersection member must encode an object")
		b.WriteString("for dec.PeekKind()!=jsontext.KindEndObject {keyToken,err:=dec.ReadToken();if err!=nil{return err};key:=keyToken.String();value,err:=dec.ReadValue();if err!=nil{return err};if prior,ok:=fields[key];ok&&!bytes.Equal(prior,value){return fmt.Errorf(\"conflicting intersection key %q\",key)};fields[key]=bytes.Clone(value)};if _,err:=dec.ReadToken();err!=nil{return err}\n}\n")
	}
	b.WriteString("return jsonv2.MarshalEncode(enc,fields,jsonv2.Deterministic(true))}\n")
	return s.add(b.String())
}
func (e *emission) union(s *source, d *ir.SchemaDecl) error {
	variants := []ir.UnionVariant{}
	if d.DiscriminatedUnion != nil {
		variants = d.DiscriminatedUnion.Variants
	} else {
		for _, r := range d.Union.Members {
			variants = append(variants, ir.UnionVariant{Schema: r})
		}
	}
	iface := e.unique(d.Name + "Variant")
	if err := s.add(fmt.Sprintf("type %s interface { is%s() }", iface, iface)); err != nil {
		return err
	}
	s.typeDecl(d.Name, &ast.StructType{Fields: &ast.FieldList{List: []*ast.Field{{Names: []*ast.Ident{ast.NewIdent("Value")}, Type: ast.NewIdent(iface)}}}}, d.Description, d.Constraints, false)
	names := []string{}
	for i, v := range variants {
		name := v.Schema.GoType()
		decl := v.Schema.Decl
		if decl == nil || decl.Kind != ir.KindObject && decl.Kind != ir.KindIntersection && decl.Kind != ir.KindUnion && decl.Kind != ir.KindDiscriminatedUnion && decl.Kind != ir.KindEnum {
			name = e.unique(fmt.Sprintf("%sCase%d", d.Name, i+1))
			// A field wrapper preserves codecs and works for arrays, maps, aliases and scalars.
			if err := s.add(fmt.Sprintf(`type %s struct { Value %s }
func (v %s) MarshalJSONTo(enc *jsontext.Encoder) error {return jsonv2.MarshalEncode(enc,v.Value)}
func (v *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error {return jsonv2.UnmarshalDecode(dec,&v.Value)}`, name, v.Schema.GoType(), name, name)); err != nil {
				return err
			}
		}
		if !slices.Contains(names, name) {
			if err := s.add(fmt.Sprintf("func (%s) is%s() {}", name, iface)); err != nil {
				return err
			}
		}
		names = append(names, name)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "func (u %s) MarshalJSONTo(enc *jsontext.Encoder) error {return jsonv2.MarshalEncode(enc,u.Value)}\nfunc (u *%s) UnmarshalJSONFrom(dec *jsontext.Decoder) error {raw,err:=dec.ReadValue();if err!=nil{return err}\n", d.Name, d.Name)
	if disc := d.DiscriminatedUnion; disc != nil {
		fmt.Fprintf(&b, "var tag struct{Value string %s};if err:=jsonv2.Unmarshal(raw,&tag);err!=nil{return err};switch tag.Value {\n", quote("json:"+quote(disc.TagWireName)))
		for i, v := range variants {
			if len(v.DiscriminatorValues) == 0 {
				continue
			}
			tags := []string{}
			for _, tag := range v.DiscriminatorValues {
				tags = append(tags, quote(tag))
			}
			fmt.Fprintf(&b, "case %s: var value %s;if err:=jsonv2.Unmarshal(raw,&value);err!=nil{return err};u.Value=value;return nil\n", strings.Join(tags, ","), names[i])
		}
		fmt.Fprintf(&b, "};return fmt.Errorf(%q,tag.Value)\n}", d.Name+": unknown discriminator %q")
	} else {
		for _, name := range names {
			fmt.Fprintf(&b, "{var value %s;if err:=jsonv2.Unmarshal(raw,&value);err==nil{u.Value=value;return nil}}\n", name)
		}
		fmt.Fprintf(&b, "return fmt.Errorf(%q)\n}", d.Name+": no union variant matched")
	}
	return s.add(b.String())
}

func tagLiteral(tag string) string {
	if strings.ContainsRune(tag, '`') {
		return quote(tag)
	}
	return "`" + tag + "`"
}

func hasJSONMethods(d *ir.SchemaDecl, seen map[*ir.SchemaDecl]bool) bool {
	if d == nil {
		return false
	}
	if seen[d] {
		return true
	}
	seen[d] = true
	switch d.Kind {
	case ir.KindObject:
		return d.Object.StrictRequired && len(d.Object.RequiredWireKeys) > 0
	case ir.KindUnion, ir.KindDiscriminatedUnion:
		return true
	case ir.KindAlias:
		return d.Alias != nil && hasJSONMethods(d.Alias.Decl, seen)
	case ir.KindIntersection:
		if len(d.Intersection.Members) > 1 {
			return true
		}
		for _, m := range d.Intersection.Members {
			if hasJSONMethods(m.Schema.Decl, seen) {
				return true
			}
		}
	}
	return false
}
