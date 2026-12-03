package wire

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

type paramLocation string

const (
	paramPath   paramLocation = "path"
	paramQuery  paramLocation = "query"
	paramHeader paramLocation = "header"
	paramCookie paramLocation = "cookie"
)

type bodyKind string

const (
	bodyJSON      bodyKind = "json"
	bodyForm      bodyKind = "form"
	bodyRaw       bodyKind = "raw"
	bodyStream    bodyKind = "stream"
	bodyMultipart bodyKind = "multipart"
)

// BodyTypes identifies defgo's stream and multipart body types without creating
// a package dependency cycle back to defgo.
type BodyTypes struct {
	Stream        reflect.Type
	Multipart     reflect.Type
	MakeMultipart func(func(*multipart.Writer) error) any
}

// Compile validates and compiles struct-tag bindings for In against path and method.
func Compile[In any](path, method string, bt BodyTypes) (func(In) (Placement, error), error) {
	build, err := compileType(reflect.TypeFor[In](), path, method, bt)
	if err != nil {
		return nil, err
	}
	return func(in In) (Placement, error) {
		return build(reflect.ValueOf(&in).Elem())
	}, nil
}

type boundField struct {
	field     reflect.StructField
	index     []int
	tag, name string
	omit      bool
}

var bindingTags = [...]string{"path", "query", "header", "cookie", "body", "json"}

func compileType(typ reflect.Type, path, method string, bt BodyTypes) (func(reflect.Value) (Placement, error), error) {
	pt, err := CompilePathTemplate(path)
	if err != nil {
		return nil, err
	}
	if typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == nil || typ.Kind() != reflect.Struct {
		return nil, fmt.Errorf("defgo: input must be a struct or pointer to struct")
	}
	fields, err := collectFields(typ, nil, make(map[reflect.Type]bool))
	if err != nil {
		return nil, err
	}
	steps := make([]func(reflect.Value, *Placement) error, 0, len(fields))
	seen := make(map[string]bool)
	var projected []reflect.StructField
	var projectionPaths [][]int
	var pathParams []string
	hasBody := false
	nilRequired := false
	for _, f := range fields {
		nilRequired = nilRequired || !f.omit
		key := f.tag + ":" + f.name
		if seen[key] {
			return nil, fmt.Errorf("defgo: duplicate %s binding %q", f.tag, f.name)
		}
		seen[key] = true
		switch f.tag {
		case "body", "json":
			if method == http.MethodGet || method == http.MethodHead || method == "WS" {
				return nil, fmt.Errorf("defgo: %s cannot have a body", method)
			}
			if f.tag == "json" {
				if hasBody {
					return nil, fmt.Errorf("defgo: body and json projection cannot coexist")
				}
				if err := validateJSON(f.field.Type, bt, make(map[reflect.Type]bool)); err != nil {
					return nil, err
				}
				for _, prev := range projected {
					if prev.Name == f.field.Name {
						return nil, fmt.Errorf("defgo: duplicate projected field %s", f.field.Name)
					}
				}
				projected = append(projected, reflect.StructField{
					Name: f.field.Name,
					Type: f.field.Type,
					Tag:  reflect.StructTag("json:" + strconv.Quote(f.field.Tag.Get("json"))),
				})
				projectionPaths = append(projectionPaths, f.index)
				continue
			}
			if hasBody || len(projected) != 0 {
				return nil, fmt.Errorf("defgo: at most one body, without json projection")
			}
			body, err := compileBody(f.field.Type, bodyKind(f.name), bt, make(map[reflect.Type]bool))
			if err != nil {
				return nil, err
			}
			hasBody = true
			steps = append(steps, func(root reflect.Value, p *Placement) error {
				v := fieldValue(root, f.index)
				if !v.IsValid() || (f.omit && v.IsZero()) {
					return nil
				}
				var err error
				p.Body, err = body(v)
				return err
			})
		default:
			location := paramLocation(f.tag)
			encode, err := compileParam(f.field.Type, location == paramQuery || location == paramHeader, make(map[reflect.Type]bool))
			if err != nil {
				return nil, fmt.Errorf("defgo: %s: %w", f.field.Name, err)
			}
			if location == paramPath {
				pathParams = append(pathParams, f.name)
			}
			steps = append(steps, func(root reflect.Value, p *Placement) error {
				v := fieldValue(root, f.index)
				var values []string
				if v.IsValid() && !(f.omit && (v.IsZero() || (v.Kind() == reflect.Slice && v.Len() == 0))) {
					var err error
					values, err = encode(v)
					if err != nil {
						return fmt.Errorf("defgo: %s: %w", f.field.Name, err)
					}
				}
				if location == paramPath && len(values) == 0 {
					return fmt.Errorf("defgo: missing required path parameter %s (nil or omitted field)", f.name)
				}
				for _, value := range values {
					switch location {
					case paramPath:
						p.Path[f.name] = value
					case paramQuery:
						p.Query.Add(f.name, value)
					case paramHeader:
						p.Headers.Add(f.name, value)
					case paramCookie:
						if strings.ContainsFunc(value, unicode.IsControl) {
							return fmt.Errorf("defgo: control character in cookie %s", f.name)
						}
						(&http.Request{Header: p.Headers}).AddCookie(&http.Cookie{Name: f.name, Value: value})
					}
				}
				return nil
			})
		}
	}
	templateParams := pt.Params()
	for _, name := range templateParams {
		if !seen["path:"+name] {
			return nil, fmt.Errorf("defgo: missing path binding %q", name)
		}
	}
	for _, name := range pathParams {
		if !slices.Contains(templateParams, name) {
			return nil, fmt.Errorf("defgo: orphan path binding %q", name)
		}
	}
	if len(projected) > 0 {
		projType := reflect.StructOf(projected)
		steps = append(steps, func(root reflect.Value, p *Placement) error {
			v := reflect.New(projType).Elem()
			for i, index := range projectionPaths {
				if src := fieldValue(root, index); src.IsValid() {
					v.Field(i).Set(src)
				}
			}
			p.Body = v.Interface()
			return nil
		})
	}
	return func(root reflect.Value) (Placement, error) {
		p := Placement{
			Path:    make(map[string]string),
			Query:   make(url.Values),
			Headers: make(http.Header),
		}
		if root.Kind() == reflect.Pointer && root.IsNil() {
			if nilRequired {
				return p, fmt.Errorf("defgo: nil input with non-optional fields")
			}
			return p, nil
		}
		for _, step := range steps {
			if err := step(root, &p); err != nil {
				return p, err
			}
		}
		return p, nil
	}, nil
}

func fieldValue(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Value{}
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v
}

func collectFields(typ reflect.Type, prefix []int, visiting map[reflect.Type]bool) ([]boundField, error) {
	if visiting[typ] {
		return nil, fmt.Errorf("defgo: recursive embedded struct %s", typ)
	}
	visiting[typ] = true
	defer delete(visiting, typ)
	var fields []boundField
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Tag.Get("defgo") == "-" {
			continue
		}
		var tags []string
		for _, tag := range bindingTags {
			if _, ok := f.Tag.Lookup(tag); ok {
				tags = append(tags, tag)
			}
		}
		embedded := f.Type
		if embedded.Kind() == reflect.Pointer {
			embedded = embedded.Elem()
		}
		if !f.IsExported() {
			if len(tags) > 0 || (f.Anonymous && containsBinding(embedded, make(map[reflect.Type]bool))) {
				return nil, fmt.Errorf("defgo: unexported bound field %s", f.Name)
			}
			continue
		}
		if f.Tag.Get("json") == "-" {
			tags = slices.DeleteFunc(tags, func(s string) bool { return s == "json" })
			if len(tags) == 0 {
				continue
			}
		}
		index := append(slices.Clone(prefix), i)
		if f.Anonymous && len(tags) == 0 && embedded.Kind() == reflect.Struct {
			children, err := collectFields(embedded, index, visiting)
			if err != nil {
				return nil, err
			}
			fields = append(fields, children...)
			continue
		}
		if len(tags) == 0 {
			return nil, fmt.Errorf("defgo: unbound exported field %s", f.Name)
		}
		if len(tags) != 1 {
			return nil, fmt.Errorf("defgo: conflicting binding tags on %s", f.Name)
		}
		tag := tags[0]
		name, option, hasOption := strings.Cut(f.Tag.Get(tag), ",")
		omit := hasOption && option == "omitzero"
		if tag == "json" {
			if hasJSONFormatOption(f.Tag.Get(tag)) {
				return nil, fmt.Errorf("defgo: invalid json tag options on %s", f.Name)
			}
			opts := strings.Split(option, ",")
			omit = slices.Contains(opts, "omitzero") || slices.Contains(opts, "omitempty")
		} else if hasOption && (option != "omitzero" || tag == "path") {
			return nil, fmt.Errorf("defgo: invalid %s tag options on %s", tag, f.Name)
		}
		if name == "" && tag == "json" {
			name = f.Name
		}
		if name == "" {
			return nil, fmt.Errorf("defgo: empty %s name on %s", tag, f.Name)
		}
		if tag == "header" || tag == "cookie" {
			if !ValidToken(name) {
				return nil, fmt.Errorf("defgo: invalid %s name %q", tag, name)
			}
			if tag == "header" {
				name = http.CanonicalHeaderKey(name)
			}
		}
		fields = append(fields, boundField{field: f, index: index, tag: tag, name: name, omit: omit})
	}
	return fields, nil
}

func containsBinding(typ reflect.Type, seen map[reflect.Type]bool) bool {
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ.Kind() != reflect.Struct || seen[typ] {
		return false
	}
	seen[typ] = true
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Tag.Get("defgo") == "-" {
			continue
		}
		for _, tag := range bindingTags {
			if _, ok := f.Tag.Lookup(tag); ok {
				return true
			}
		}
		if f.Anonymous && containsBinding(f.Type, seen) {
			return true
		}
	}
	return false
}

// ValidToken reports whether s is a valid RFC 9110 HTTP token (which also covers
// the stricter HTTP cookie-name rules).
func ValidToken(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r <= 0x20 || r >= 0x7f || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r) {
			return false
		}
	}
	return true
}

type paramEncoder func(reflect.Value) ([]string, error)

func compileParam(t reflect.Type, repeated bool, seen map[reflect.Type]bool) (paramEncoder, error) {
	if seen[t] {
		return nil, fmt.Errorf("unsupported recursive parameter type %s", t)
	}
	seen[t] = true
	if t.Kind() == reflect.Pointer {
		inner, err := compileParam(t.Elem(), repeated, seen)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) ([]string, error) {
			if v.IsNil() {
				return nil, nil
			}
			return inner(v.Elem())
		}, nil
	}
	text := reflect.TypeFor[encoding.TextMarshaler]()
	if t.Implements(text) || reflect.PointerTo(t).Implements(text) {
		pointer := !t.Implements(text)
		return func(v reflect.Value) ([]string, error) {
			if pointer {
				cp := reflect.New(t)
				cp.Elem().Set(v)
				v = cp
			}
			b, err := v.Interface().(encoding.TextMarshaler).MarshalText()
			return []string{string(b)}, err
		}, nil
	}
	if t.Kind() == reflect.Slice && repeated {
		inner, err := compileParam(t.Elem(), false, seen)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) ([]string, error) {
			var values []string
			for i := range v.Len() {
				items, err := inner(v.Index(i))
				if err != nil {
					return nil, err
				}
				values = append(values, items...)
			}
			return values, nil
		}, nil
	}
	var scalar func(reflect.Value) string
	switch t.Kind() {
	case reflect.String:
		scalar = func(v reflect.Value) string { return v.String() }
	case reflect.Bool:
		scalar = func(v reflect.Value) string { return strconv.FormatBool(v.Bool()) }
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		scalar = func(v reflect.Value) string { return strconv.FormatInt(v.Int(), 10) }
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		scalar = func(v reflect.Value) string { return strconv.FormatUint(v.Uint(), 10) }
	case reflect.Float32, reflect.Float64:
		scalar = func(v reflect.Value) string { return strconv.FormatFloat(v.Float(), 'g', -1, t.Bits()) }
	default:
		return nil, fmt.Errorf("unsupported parameter type %s", t)
	}
	return func(v reflect.Value) ([]string, error) { return []string{scalar(v)}, nil }, nil
}

func rawType(t reflect.Type) bool {
	return t == reflect.TypeFor[string]() || t == reflect.TypeFor[[]byte]() || t == reflect.TypeFor[url.Values]()
}

func compileBody(t reflect.Type, kind bodyKind, bt BodyTypes, seen map[reflect.Type]bool) (func(reflect.Value) (any, error), error) {
	if seen[t] {
		return nil, fmt.Errorf("defgo: unsupported recursive body pointer %s", t)
	}
	seen[t] = true
	if t.Kind() == reflect.Pointer {
		inner, err := compileBody(t.Elem(), kind, bt, seen)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) (any, error) {
			if v.IsNil() {
				return nil, nil
			}
			if kind == bodyJSON && !rawType(t.Elem()) {
				return v.Interface(), nil
			}
			return inner(v.Elem())
		}, nil
	}
	switch kind {
	case bodyJSON:
		if err := validateJSON(t, bt, make(map[reflect.Type]bool)); err != nil {
			return nil, err
		}
	case bodyForm:
		return compileFormBody(t)
	case bodyRaw:
		if !rawType(t) {
			return nil, fmt.Errorf("defgo: unsupported raw body %s", t)
		}
	case bodyStream:
		if bt.Stream == nil || t != bt.Stream {
			return nil, fmt.Errorf("defgo: invalid stream body type %s", t)
		}
	case bodyMultipart:
		return compileMultipartBody(t, bt)
	default:
		return nil, fmt.Errorf("defgo: invalid body mode %q", kind)
	}
	return func(v reflect.Value) (any, error) {
		if kind == bodyJSON && rawType(t) {
			data, err := jsonv2.Marshal(v.Interface())
			if err != nil {
				return nil, err
			}
			return jsontext.Value(data), nil
		}
		return v.Interface(), nil
	}, nil
}

func hasJSONFormatOption(tagValue string) bool {
	_, option, hasOption := strings.Cut(tagValue, ",")
	if !hasOption {
		return false
	}
	return slices.ContainsFunc(strings.Split(option, ","), func(opt string) bool {
		return strings.HasPrefix(opt, "format:")
	})
}

func validateJSON(t reflect.Type, bt BodyTypes, seen map[reflect.Type]bool) error {
	if seen[t] {
		return nil
	}
	seen[t] = true
	if (bt.Stream != nil && t == bt.Stream) || (bt.Multipart != nil && t == bt.Multipart) {
		return fmt.Errorf("defgo: invalid JSON body type %s", t)
	}
	switch t.Kind() {
	case reflect.Chan, reflect.Func, reflect.UnsafePointer, reflect.Complex64, reflect.Complex128:
		return fmt.Errorf("defgo: unsupported JSON type %s", t)
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return validateJSON(t.Elem(), bt, seen)
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if !f.IsExported() || f.Tag.Get("json") == "-" {
				continue
			}
			if hasJSONFormatOption(f.Tag.Get("json")) {
				return fmt.Errorf("defgo: forbidden JSON format tag on %s", f.Name)
			}
			if err := validateJSON(f.Type, bt, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

type formFieldSpec struct {
	fieldName string
	index     []int
	name      string
	omit      bool
	inline    bool
	typ       reflect.Type
}

type mapEntry struct {
	key string
	val reflect.Value
}

type multipartVal struct {
	binary bool
	bytes  []byte
	text   string
}

type multipartPart struct {
	name   string
	binary bool
	bytes  []byte
	text   string
}

func isEmptyFormValue(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	if v.Kind() == reflect.Slice || v.Kind() == reflect.Map {
		return v.Len() == 0
	}
	return v.IsZero()
}

func sortedMapEntries(mv reflect.Value) []mapEntry {
	entries := make([]mapEntry, 0, mv.Len())
	iter := mv.MapRange()
	for iter.Next() {
		entries = append(entries, mapEntry{key: iter.Key().String(), val: iter.Value()})
	}
	slices.SortFunc(entries, func(a, b mapEntry) int {
		return cmp.Compare(a.key, b.key)
	})
	return entries
}

func collectFormFields(typ reflect.Type, prefix []int, visiting map[reflect.Type]bool) ([]formFieldSpec, error) {
	if visiting[typ] {
		return nil, fmt.Errorf("defgo: recursive embedded struct %s", typ)
	}
	visiting[typ] = true
	defer delete(visiting, typ)

	var out []formFieldSpec
	for i := range typ.NumField() {
		f := typ.Field(i)
		if !f.IsExported() || f.Tag.Get("defgo") == "-" {
			continue
		}
		tagVal, hasForm := f.Tag.Lookup("form")
		if !hasForm {
			tagVal, _ = f.Tag.Lookup("json")
		}
		if tagVal == "-" {
			continue
		}
		index := append(slices.Clone(prefix), i)
		embedded := f.Type
		if embedded.Kind() == reflect.Pointer {
			embedded = embedded.Elem()
		}
		if f.Anonymous && tagVal == "" && embedded.Kind() == reflect.Struct {
			children, err := collectFormFields(embedded, index, visiting)
			if err != nil {
				return nil, err
			}
			out = append(out, children...)
			continue
		}
		name, rest, _ := strings.Cut(tagVal, ",")
		opts := strings.Split(rest, ",")
		omit := slices.Contains(opts, "omitzero") || slices.Contains(opts, "omitempty")
		inline := slices.Contains(opts, "inline") || slices.Contains(opts, "embed")
		if inline {
			if f.Type.Kind() != reflect.Map || f.Type.Key().Kind() != reflect.String {
				return nil, fmt.Errorf("defgo: inline field %s must be a string-keyed map", f.Name)
			}
		} else if name == "" {
			name = f.Name
		}
		out = append(out, formFieldSpec{
			fieldName: f.Name,
			index:     index,
			name:      name,
			omit:      omit,
			inline:    inline,
			typ:       f.Type,
		})
	}
	return out, nil
}

func compileKVStruct[Sink, V any](
	t reflect.Type,
	label string,
	compileVal func(reflect.Type) (func(reflect.Value) ([]V, error), error),
	emit func(Sink, string, []V),
) ([]func(reflect.Value, Sink) error, error) {
	specs, err := collectFormFields(t, nil, make(map[reflect.Type]bool))
	if err != nil {
		return nil, err
	}
	explicit := make(map[string]bool)
	steps := make([]func(reflect.Value, Sink) error, 0, len(specs))
	for _, s := range specs {
		if s.inline {
			enc, err := compileVal(s.typ.Elem())
			if err != nil {
				return nil, fmt.Errorf("defgo: %s: %w", s.fieldName, err)
			}
			steps = append(steps, func(root reflect.Value, sink Sink) error {
				mv := fieldValue(root, s.index)
				if isEmptyFormValue(mv) {
					return nil
				}
				for _, entry := range sortedMapEntries(mv) {
					if explicit[entry.key] {
						return fmt.Errorf("defgo: conflicting %s field %q", label, entry.key)
					}
					vals, err := enc(entry.val)
					if err != nil {
						return fmt.Errorf("defgo: %s[%q]: %w", s.fieldName, entry.key, err)
					}
					emit(sink, entry.key, vals)
				}
				return nil
			})
			continue
		}
		if explicit[s.name] {
			return nil, fmt.Errorf("defgo: duplicate %s field %q", label, s.name)
		}
		explicit[s.name] = true
		enc, err := compileVal(s.typ)
		if err != nil {
			return nil, fmt.Errorf("defgo: %s: %w", s.fieldName, err)
		}
		steps = append(steps, func(root reflect.Value, sink Sink) error {
			fv := fieldValue(root, s.index)
			if !fv.IsValid() || (s.omit && isEmptyFormValue(fv)) {
				return nil
			}
			vals, err := enc(fv)
			if err != nil {
				return fmt.Errorf("defgo: %s: %w", s.fieldName, err)
			}
			emit(sink, s.name, vals)
			return nil
		})
	}
	return steps, nil
}

func compileFormBody(t reflect.Type) (func(reflect.Value) (any, error), error) {
	if t == reflect.TypeFor[url.Values]() {
		return func(v reflect.Value) (any, error) {
			return v.Interface(), nil
		}, nil
	}
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("defgo: unsupported form body %s", t)
	}
	steps, err := compileKVStruct(t, "form", func(ft reflect.Type) (func(reflect.Value) ([]string, error), error) {
		return compileParam(ft, true, make(map[reflect.Type]bool))
	}, func(form url.Values, name string, vals []string) {
		for _, val := range vals {
			form.Add(name, val)
		}
	})
	if err != nil {
		return nil, err
	}
	return func(v reflect.Value) (any, error) {
		form := make(url.Values)
		for _, step := range steps {
			if err := step(v, form); err != nil {
				return nil, err
			}
		}
		return form, nil
	}, nil
}

func compileMultipartValue(t reflect.Type, seen map[reflect.Type]bool) (func(reflect.Value) ([]multipartVal, error), error) {
	if seen[t] {
		return nil, fmt.Errorf("defgo: unsupported recursive multipart type %s", t)
	}
	seen[t] = true
	if t.Kind() == reflect.Pointer {
		inner, err := compileMultipartValue(t.Elem(), seen)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) ([]multipartVal, error) {
			if v.IsNil() {
				return nil, nil
			}
			return inner(v.Elem())
		}, nil
	}
	if t == reflect.TypeFor[[]byte]() {
		return func(v reflect.Value) ([]multipartVal, error) {
			return []multipartVal{{binary: true, bytes: bytes.Clone(v.Bytes())}}, nil
		}, nil
	}
	enc, err := compileParam(t, true, make(map[reflect.Type]bool))
	if err != nil {
		return nil, err
	}
	return func(v reflect.Value) ([]multipartVal, error) {
		vals, err := enc(v)
		if err != nil {
			return nil, err
		}
		out := make([]multipartVal, len(vals))
		for i, s := range vals {
			out[i] = multipartVal{text: s}
		}
		return out, nil
	}, nil
}

func appendMultipartParts(dst *[]multipartPart, name string, vals []multipartVal) {
	for _, mv := range vals {
		*dst = append(*dst, multipartPart{name: name, binary: mv.binary, bytes: mv.bytes, text: mv.text})
	}
}

func writeMultipartParts(parts []multipartPart) func(*multipart.Writer) error {
	return func(w *multipart.Writer) error {
		for _, part := range parts {
			if part.binary {
				fw, err := w.CreateFormFile(part.name, part.name)
				if err != nil {
					return err
				}
				if _, err := fw.Write(part.bytes); err != nil {
					return err
				}
				continue
			}
			if err := w.WriteField(part.name, part.text); err != nil {
				return err
			}
		}
		return nil
	}
}

func compileMultipartBody(t reflect.Type, bt BodyTypes) (func(reflect.Value) (any, error), error) {
	if bt.Multipart != nil && t == bt.Multipart {
		return func(v reflect.Value) (any, error) {
			return v.Interface(), nil
		}, nil
	}
	if bt.MakeMultipart == nil {
		return nil, fmt.Errorf("defgo: invalid multipart body type %s", t)
	}
	switch {
	case t.Kind() == reflect.Map && t.Key().Kind() == reflect.String:
		enc, err := compileMultipartValue(t.Elem(), make(map[reflect.Type]bool))
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) (any, error) {
			var parts []multipartPart
			for _, entry := range sortedMapEntries(v) {
				vals, err := enc(entry.val)
				if err != nil {
					return nil, fmt.Errorf("defgo: %s: %w", entry.key, err)
				}
				appendMultipartParts(&parts, entry.key, vals)
			}
			return bt.MakeMultipart(writeMultipartParts(parts)), nil
		}, nil
	case t.Kind() == reflect.Struct:
		steps, err := compileKVStruct(t, "multipart", func(ft reflect.Type) (func(reflect.Value) ([]multipartVal, error), error) {
			return compileMultipartValue(ft, make(map[reflect.Type]bool))
		}, appendMultipartParts)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) (any, error) {
			var parts []multipartPart
			for _, step := range steps {
				if err := step(v, &parts); err != nil {
					return nil, err
				}
			}
			return bt.MakeMultipart(writeMultipartParts(parts)), nil
		}, nil
	default:
		return nil, fmt.Errorf("defgo: invalid multipart body type %s", t)
	}
}
