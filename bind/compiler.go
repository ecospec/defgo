// Package bind compiles struct tags into typed HTTP, SSE and WebSocket request builders.
package bind

import (
	"encoding"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/defjs/defgo"
)

type ParamLocation string

const (
	ParamPath   ParamLocation = "path"
	ParamQuery  ParamLocation = "query"
	ParamHeader ParamLocation = "header"
	ParamCookie ParamLocation = "cookie"
)

// ParamMeta describes a wire parameter. Required is true for path parameters.
type ParamMeta struct {
	Location           ParamLocation
	Name, FieldName    string
	FieldPath          []int
	Type               reflect.Type
	OmitZero, Required bool
}
type BodyKind string

const (
	BodyNone      BodyKind = ""
	BodyJSON      BodyKind = "json"
	BodyRaw       BodyKind = "raw"
	BodyStream    BodyKind = "stream"
	BodyMultipart BodyKind = "multipart"
)

// BodyMeta describes an explicit body field or the synthesized JSON projection.
type BodyMeta struct {
	Kind                BodyKind
	Type                reflect.Type
	FieldName           string
	OmitZero, Projected bool
}

// EndpointMeta is a method-independent description of an input contract.
type EndpointMeta struct {
	Path      string
	InputType reflect.Type
	Params    []ParamMeta
	Body      BodyMeta
}

// Describe validates the same contract as constructors, without restricting its method.
// Each call owns its metadata slices, including the nested FieldPath slices.
func Describe[In any](path string) (EndpointMeta, error) {
	c, err := compileContract[In](path, "")
	return c.meta, err
}

type contract[In any] struct {
	meta  EndpointMeta
	build func(In) (defgo.BodyPlacement, error)
}
type boundField struct {
	field     reflect.StructField
	index     []int
	tag, name string
	omit      bool
}

var bindingTags = [...]string{"path", "query", "header", "cookie", "body", "json"}

func compileContract[In any](path, method string) (contract[In], error) {
	c, err := compileType(reflect.TypeFor[In](), path, method)
	if err != nil {
		return contract[In]{meta: c.meta}, err
	}
	return contract[In]{meta: c.meta, build: func(in In) (defgo.BodyPlacement, error) {
		return c.build(reflect.ValueOf(&in).Elem())
	}}, nil
}

type compiledContract struct {
	meta  EndpointMeta
	build func(reflect.Value) (defgo.BodyPlacement, error)
}

func compileType(inputType reflect.Type, path, method string) (compiledContract, error) {
	c := compiledContract{meta: EndpointMeta{Path: path, InputType: inputType}}
	pt, err := defgo.CompilePathTemplate(path)
	if err != nil {
		return c, err
	}
	typ := c.meta.InputType
	if typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == nil || typ.Kind() != reflect.Struct {
		return c, fmt.Errorf("bind: input must be a struct or pointer to struct")
	}
	fields, err := collectFields(typ, nil, make(map[reflect.Type]bool))
	if err != nil {
		return c, err
	}
	steps := make([]func(reflect.Value, *defgo.BodyPlacement) error, 0, len(fields))
	seen := make(map[string]bool)
	var projected []reflect.StructField
	var projectionPaths [][]int
	nilRequired := false
	for _, f := range fields {
		nilRequired = nilRequired || !f.omit
		key := f.tag + ":" + f.name
		if seen[key] {
			return c, fmt.Errorf("bind: duplicate %s binding %q", f.tag, f.name)
		}
		seen[key] = true
		switch f.tag {
		case "body", "json":
			if method == "GET" || method == "HEAD" || method == "WS" {
				return c, fmt.Errorf("bind: %s cannot have a body", method)
			}
			if f.tag == "json" {
				if c.meta.Body.Kind != BodyNone {
					return c, fmt.Errorf("bind: body and json projection cannot coexist")
				}
				if err := validateJSON(f.field.Type, make(map[reflect.Type]bool)); err != nil {
					return c, err
				}
				for _, prev := range projected {
					if prev.Name == f.field.Name {
						return c, fmt.Errorf("bind: duplicate projected field %s", f.field.Name)
					}
				}
				projected = append(projected, reflect.StructField{Name: f.field.Name, Type: f.field.Type, Tag: reflect.StructTag("json:" + strconv.Quote(f.field.Tag.Get("json")))})
				projectionPaths = append(projectionPaths, f.index)
				continue
			}
			if c.meta.Body.Kind != BodyNone || len(projected) != 0 {
				return c, fmt.Errorf("bind: at most one body, without json projection")
			}
			body, err := compileBody(f.field.Type, BodyKind(f.name), make(map[reflect.Type]bool))
			if err != nil {
				return c, err
			}
			c.meta.Body = BodyMeta{Kind: BodyKind(f.name), Type: f.field.Type, FieldName: f.field.Name, OmitZero: f.omit}
			steps = append(steps, func(root reflect.Value, p *defgo.BodyPlacement) error {
				v := fieldValue(root, f.index)
				if !v.IsValid() || (f.omit && v.IsZero()) {
					return nil
				}
				var err error
				p.Body, err = body(v)
				return err
			})
		default:
			location := ParamLocation(f.tag)
			encode, err := compileParam(f.field.Type, location == ParamQuery || location == ParamHeader, make(map[reflect.Type]bool))
			if err != nil {
				return c, fmt.Errorf("bind: %s: %w", f.field.Name, err)
			}
			required := location == ParamPath
			c.meta.Params = append(c.meta.Params, ParamMeta{Location: location, Name: f.name, FieldName: f.field.Name, FieldPath: slices.Clone(f.index), Type: f.field.Type, OmitZero: f.omit, Required: required})
			steps = append(steps, func(root reflect.Value, p *defgo.BodyPlacement) error {
				v := fieldValue(root, f.index)
				var values []string
				if v.IsValid() && !(f.omit && (v.IsZero() || (v.Kind() == reflect.Slice && v.Len() == 0))) {
					var err error
					values, err = encode(v)
					if err != nil {
						return fmt.Errorf("bind: %s: %w", f.field.Name, err)
					}
				}
				if required && len(values) == 0 {
					return fmt.Errorf("bind: missing required path parameter %s (nil or omitted field)", f.name)
				}
				for _, value := range values {
					switch location {
					case ParamPath:
						p.Path[f.name] = value
					case ParamQuery:
						p.Query.Add(f.name, value)
					case ParamHeader:
						p.Headers.Add(f.name, value)
					case ParamCookie:
						if strings.ContainsFunc(value, unicode.IsControl) {
							return fmt.Errorf("bind: control character in cookie %s", f.name)
						}
						(&http.Request{Header: p.Headers}).AddCookie(&http.Cookie{Name: f.name, Value: value})
					}
				}
				return nil
			})
		}
	}
	for _, name := range pt.Params() {
		if !seen["path:"+name] {
			return c, fmt.Errorf("bind: missing path binding %q", name)
		}
	}
	for _, param := range c.meta.Params {
		if param.Location == ParamPath && !slices.Contains(pt.Params(), param.Name) {
			return c, fmt.Errorf("bind: orphan path binding %q", param.Name)
		}
	}
	if len(projected) > 0 {
		typ := reflect.StructOf(projected)
		c.meta.Body = BodyMeta{Kind: BodyJSON, Type: typ, Projected: true}
		steps = append(steps, func(root reflect.Value, p *defgo.BodyPlacement) error {
			v := reflect.New(typ).Elem()
			for i, index := range projectionPaths {
				if src := fieldValue(root, index); src.IsValid() {
					v.Field(i).Set(src)
				}
			}
			p.Body = v.Interface()
			return nil
		})
	}
	c.build = func(root reflect.Value) (defgo.BodyPlacement, error) {
		p := defgo.BodyPlacement{Path: make(map[string]string), Query: make(url.Values), Headers: make(http.Header)}
		if root.Kind() == reflect.Pointer && root.IsNil() {
			if nilRequired {
				return p, fmt.Errorf("bind: nil input with non-optional fields")
			}
			return p, nil
		}
		for _, step := range steps {
			if err := step(root, &p); err != nil {
				return p, err
			}
		}
		return p, nil
	}
	return c, nil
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
		return nil, fmt.Errorf("bind: recursive embedded struct %s", typ)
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
				return nil, fmt.Errorf("bind: unexported bound field %s", f.Name)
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
			return nil, fmt.Errorf("bind: unbound exported field %s", f.Name)
		}
		if len(tags) != 1 {
			return nil, fmt.Errorf("bind: conflicting binding tags on %s", f.Name)
		}
		tag := tags[0]
		name, option, hasOption := strings.Cut(f.Tag.Get(tag), ",")
		omit := hasOption && option == "omitzero"
		if tag == "json" {
			if hasJSONFormatOption(f.Tag.Get(tag)) {
				return nil, fmt.Errorf("bind: invalid json tag options on %s", f.Name)
			}
			opts := strings.Split(option, ",")
			omit = slices.Contains(opts, "omitzero") || slices.Contains(opts, "omitempty")
		} else if hasOption && (option != "omitzero" || tag == "path") {
			return nil, fmt.Errorf("bind: invalid %s tag options on %s", tag, f.Name)
		}
		if name == "" && tag == "json" {
			name = f.Name
		}
		if name == "" {
			return nil, fmt.Errorf("bind: empty %s name on %s", tag, f.Name)
		}
		if tag == "header" || tag == "cookie" {
			if !validToken(name) {
				return nil, fmt.Errorf("bind: invalid %s name %q", tag, name)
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

// HTTP tokens also cover the stricter cookie-name delimiters.
func validToken(s string) bool {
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
type patchState interface {
	IsSet() bool
	IsNull() bool
}

func isPatch(t reflect.Type) bool {
	return t.PkgPath() == reflect.TypeFor[defgo.NoBody]().PkgPath() && strings.HasPrefix(t.Name(), "Patch[")
}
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
	if isPatch(t) {
		method, _ := t.MethodByName("Value")
		inner, err := compileParam(method.Type.Out(0), repeated, seen)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) ([]string, error) {
			p := v.Interface().(patchState)
			if !p.IsSet() {
				return nil, nil
			}
			if p.IsNull() {
				return nil, fmt.Errorf("null Patch is not a parameter value")
			}
			return inner(method.Func.Call([]reflect.Value{v})[0])
		}, nil
	}
	text := reflect.TypeFor[encoding.TextMarshaler]()
	if t.Implements(text) || reflect.PointerTo(t).Implements(text) {
		pointer := !t.Implements(text)
		return func(v reflect.Value) ([]string, error) {
			if pointer {
				copy := reflect.New(t)
				copy.Elem().Set(v)
				v = copy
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
	return t == reflect.TypeFor[string]() || t == reflect.TypeFor[defgo.Text]() || t == reflect.TypeFor[[]byte]() || t == reflect.TypeFor[defgo.Bytes]() || t == reflect.TypeFor[url.Values]()
}
func compileBody(t reflect.Type, kind BodyKind, seen map[reflect.Type]bool) (func(reflect.Value) (any, error), error) {
	if seen[t] {
		return nil, fmt.Errorf("bind: unsupported recursive body pointer %s", t)
	}
	seen[t] = true
	if t.Kind() == reflect.Pointer {
		inner, err := compileBody(t.Elem(), kind, seen)
		if err != nil {
			return nil, err
		}
		return func(v reflect.Value) (any, error) {
			if v.IsNil() {
				return nil, nil
			}
			// Keep JSON pointer receivers available to the client's encoder/validator.
			if kind == BodyJSON && !rawType(t.Elem()) {
				return v.Interface(), nil
			}
			return inner(v.Elem())
		}, nil
	}
	switch kind {
	case BodyJSON:
		if err := validateJSON(t, make(map[reflect.Type]bool)); err != nil {
			return nil, err
		}
	case BodyRaw:
		if !rawType(t) {
			return nil, fmt.Errorf("bind: unsupported raw body %s", t)
		}
	case BodyStream, BodyMultipart:
		if (kind == BodyStream && t != reflect.TypeFor[defgo.StreamBody]()) || (kind == BodyMultipart && t != reflect.TypeFor[defgo.MultipartBody]()) {
			return nil, fmt.Errorf("bind: invalid %s body type %s", kind, t)
		}
	default:
		return nil, fmt.Errorf("bind: invalid body mode %q", kind)
	}
	return func(v reflect.Value) (any, error) {
		if kind == BodyJSON && rawType(t) {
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
	return slices.ContainsFunc(strings.Split(option, ","), func(opt string) bool { return strings.HasPrefix(opt, "format:") })
}

func validateJSON(t reflect.Type, seen map[reflect.Type]bool) error {
	if seen[t] {
		return nil
	}
	seen[t] = true
	if t == reflect.TypeFor[defgo.StreamBody]() || t == reflect.TypeFor[defgo.MultipartBody]() {
		return fmt.Errorf("bind: invalid JSON body type %s", t)
	}
	if isPatch(t) {
		method, _ := t.MethodByName("Value")
		return validateJSON(method.Type.Out(0), seen)
	}
	switch t.Kind() {
	case reflect.Chan, reflect.Func, reflect.UnsafePointer, reflect.Complex64, reflect.Complex128:
		return fmt.Errorf("bind: unsupported JSON type %s", t)
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return validateJSON(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if !f.IsExported() || f.Tag.Get("json") == "-" {
				continue
			}
			if hasJSONFormatOption(f.Tag.Get("json")) {
				return fmt.Errorf("bind: forbidden JSON format tag on %s", f.Name)
			}
			if err := validateJSON(f.Type, seen); err != nil {
				return err
			}
		}
	}
	return nil
}
