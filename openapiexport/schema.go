package openapiexport

import (
	"encoding"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/defjs/defgo"
)

type schema map[string]any

type schemas struct {
	components map[string]schema
	registered map[reflect.Type]string
	active     map[reflect.Type]bool
}

func newSchemas() *schemas {
	return &schemas{components: map[string]schema{}, registered: map[reflect.Type]string{}, active: map[reflect.Type]bool{}}
}

func (s *schemas) clone() *schemas {
	return &schemas{components: maps.Clone(s.components), registered: maps.Clone(s.registered), active: map[reflect.Type]bool{}}
}

func indirect(t reflect.Type) (reflect.Type, error) {
	seen := map[reflect.Type]bool{}
	for t.Kind() == reflect.Pointer {
		if seen[t] {
			return nil, fmt.Errorf("openapiexport: recursive pointer %s", t)
		}
		seen[t] = true
		t = t.Elem()
	}
	return t, nil
}

func patchType(t reflect.Type) (reflect.Type, bool) {
	if t.PkgPath() == reflect.TypeFor[defgo.NoBody]().PkgPath() && strings.HasPrefix(t.Name(), "Patch[") {
		method, _ := t.MethodByName("Value")
		return method.Type.Out(0), true
	}
	return t, false
}

func textType(t reflect.Type) bool {
	for _, iface := range []reflect.Type{reflect.TypeFor[encoding.TextMarshaler](), reflect.TypeFor[encoding.TextAppender]()} {
		if t.Implements(iface) || reflect.PointerTo(t).Implements(iface) {
			return true
		}
	}
	return false
}

func nullable(v schema) schema {
	if typ, ok := v["type"].(string); ok {
		v = maps.Clone(v)
		v["type"] = []string{typ, "null"}
		return v
	}
	if types, ok := v["type"].([]string); ok && slices.Contains(types, "null") {
		return v
	}
	if len(v) == 0 {
		return v
	}
	return schema{"anyOf": []schema{v, {"type": "null"}}}
}

func componentName(name string) string {
	name = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-", r) {
			return r
		}
		return '_'
	}, name)
	name = strings.Trim(name, "_")
	if name == "" {
		return "Schema"
	}
	return name
}

func goName(name string) string {
	var b strings.Builder
	for part := range strings.FieldsFuncSeq(name, func(r rune) bool { return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') }) {
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	if b.Len() == 0 {
		return "Operation"
	}
	return b.String()
}

func (s *schemas) uniqueName(base string) string {
	base = componentName(base)
	name := base
	for i := 2; s.components[name] != nil; i++ {
		name = base + strconv.Itoa(i)
	}
	return name
}

func reference(name string) schema { return schema{"$ref": "#/components/schemas/" + name} }

func (s *schemas) objectRef(t reflect.Type, name string) (schema, error) {
	if name, ok := s.registered[t]; ok {
		return reference(name), nil
	}
	name = s.uniqueName(name)
	// Reserve before descending so recursive fields refer to this same component.
	s.registered[t] = name
	s.components[name] = schema{}
	v, err := s.object(t)
	if err != nil {
		return nil, err
	}
	s.components[name] = v
	return reference(name), nil
}

func (s *schemas) schema(t reflect.Type) (schema, error) {
	var err error
	t, err = indirect(t)
	if err != nil {
		return nil, err
	}
	if inner, ok := patchType(t); ok {
		v, err := s.schema(inner)
		if err != nil {
			return nil, err
		}
		return nullable(v), nil
	}
	switch t {
	case reflect.TypeFor[time.Time]():
		return schema{"type": "string", "format": "date-time"}, nil
	case reflect.TypeFor[uuid.UUID]():
		return schema{"type": "string", "format": "uuid"}, nil
	case reflect.TypeFor[jsontext.Value]():
		return schema{}, nil
	}
	switch t.Kind() {
	case reflect.Bool:
		return schema{"type": "boolean"}, nil
	case reflect.String:
		return schema{"type": "string"}, nil
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return schema{"type": "integer", "format": "int32"}, nil
	case reflect.Int, reflect.Int64:
		return schema{"type": "integer", "format": "int64"}, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return schema{"type": "integer", "format": "int64", "minimum": 0}, nil
	case reflect.Float32:
		return schema{"type": "number", "format": "float"}, nil
	case reflect.Float64:
		return schema{"type": "number", "format": "double"}, nil
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return schema{"type": "string", "format": "byte"}, nil
		}
	}
	if textType(t) {
		return schema{"type": "string"}, nil
	}
	if t.Kind() == reflect.Struct && t.Name() != "" && t.PkgPath() != "" {
		return s.objectRef(t, t.Name())
	}
	if s.active[t] {
		return nil, fmt.Errorf("openapiexport: recursive container %s", t)
	}
	s.active[t] = true
	defer delete(s.active, t)
	switch t.Kind() {
	case reflect.Struct:
		return s.object(t)
	case reflect.Interface:
		return schema{}, nil
	case reflect.Slice, reflect.Array:
		items, err := s.schema(t.Elem())
		if err != nil {
			return nil, err
		}
		v := schema{"type": "array", "items": items}
		if t.Kind() == reflect.Array {
			v["minItems"], v["maxItems"] = t.Len(), t.Len()
		}
		return v, nil
	case reflect.Map:
		key := t.Key()
		if key.Kind() != reflect.String && !(key.Kind() >= reflect.Int && key.Kind() <= reflect.Uintptr) && !textType(key) {
			return nil, fmt.Errorf("openapiexport: unsupported map key %s", key)
		}
		value, err := s.schema(t.Elem())
		if err != nil {
			return nil, err
		}
		return schema{"type": "object", "additionalProperties": value}, nil
	default:
		return nil, fmt.Errorf("openapiexport: unsupported type %s", t)
	}
}

type jsonField struct {
	field                     reflect.StructField
	name                      string
	depth                     int
	explicit, omit, stringify bool
}

type embeddedType struct {
	typ       reflect.Type
	depth     int
	ancestors map[reflect.Type]bool
}

// fields resolves visibility before mapping types, so hidden fields cannot add schemas.
func fields(t reflect.Type) ([]jsonField, reflect.Type, error) {
	queue := []embeddedType{{typ: t, ancestors: map[reflect.Type]bool{t: true}}}
	var candidates []jsonField
	var fallback reflect.Type
	fallbackDepth := -1
	for len(queue) > 0 {
		entry := queue[0]
		queue = queue[1:]
		hasFallback := false
		for i := range entry.typ.NumField() {
			f := entry.typ.Field(i)
			tag := f.Tag.Get("json")
			if tag == "-" || !f.IsExported() && !f.Anonymous {
				continue
			}
			base, err := indirect(f.Type)
			if err != nil {
				return nil, nil, err
			}
			if !f.IsExported() && !(f.Anonymous && base.Kind() == reflect.Struct) {
				continue
			}
			parts := strings.Split(tag, ",")
			for _, option := range parts[1:] {
				if strings.HasPrefix(option, "format:") {
					return nil, nil, fmt.Errorf("openapiexport: forbidden JSON format option on %s", f.Name)
				}
			}
			explicit := parts[0] != ""
			embed := slices.Contains(parts[1:], "embed") || (f.Anonymous && !explicit && base.Kind() == reflect.Struct)
			if embed {
				if explicit || slices.Contains(parts[1:], "omitzero") || slices.Contains(parts[1:], "omitempty") || slices.Contains(parts[1:], "string") {
					return nil, nil, fmt.Errorf("openapiexport: incompatible embed options on %s", f.Name)
				}
				if base.Kind() == reflect.Struct {
					if textType(base) {
						return nil, nil, fmt.Errorf("openapiexport: embedded text marshaler %s", base)
					}
					if entry.ancestors[base] {
						// Go types cannot contain a direct value cycle; this path crossed a pointer.
						continue
					}
					ancestors := maps.Clone(entry.ancestors)
					ancestors[base] = true
					queue = append(queue, embeddedType{base, entry.depth + 1, ancestors})
					continue
				}
				if base != reflect.TypeFor[jsontext.Value]() && (base.Kind() != reflect.Map || base.Key().Kind() != reflect.String || textType(base.Key())) {
					return nil, nil, fmt.Errorf("openapiexport: invalid embedded type %s", base)
				}
				if hasFallback {
					return nil, nil, fmt.Errorf("openapiexport: ambiguous embedded additional properties")
				}
				hasFallback = true
				if fallbackDepth == -1 {
					fallback, fallbackDepth = base, entry.depth
				} else if fallbackDepth == entry.depth {
					fallback = nil
				}
				continue
			}
			name := parts[0]
			if name == "" {
				name = f.Name
			}
			candidates = append(candidates, jsonField{f, name, entry.depth, explicit, slices.Contains(parts[1:], "omitzero") || slices.Contains(parts[1:], "omitempty"), slices.Contains(parts[1:], "string")})
		}
	}
	// Breadth-first candidates keep the shallowest depth; one explicitly named field wins ties.
	var result []jsonField
	for _, f := range candidates {
		winner, count := f, 0
		for _, other := range candidates {
			if other.name != f.name {
				continue
			}
			if other.depth < winner.depth || other.depth == winner.depth && other.explicit && !winner.explicit {
				winner = other
			}
		}
		for _, other := range candidates {
			if other.name == f.name && other.depth == winner.depth && other.explicit == winner.explicit {
				count++
			}
		}
		if count == 1 && f.depth == winner.depth && f.explicit == winner.explicit {
			result = append(result, f)
		}
	}
	return result, fallback, nil
}

func (s *schemas) fieldSchema(f jsonField) (schema, bool, error) {
	t, err := indirect(f.field.Type)
	if err != nil {
		return nil, false, err
	}
	inner, patch := patchType(t)
	numeric, err := indirect(inner)
	if err != nil {
		return nil, false, err
	}
	var v schema
	if f.stringify && numeric.Kind() >= reflect.Int && numeric.Kind() <= reflect.Float64 {
		v = schema{"type": "string"}
	} else {
		v, err = s.schema(inner)
		if err != nil {
			return nil, false, err
		}
	}
	if patch || f.field.Type.Kind() == reflect.Pointer && !f.omit {
		v = nullable(v)
	}
	return v, !patch && !f.omit, nil
}

func (s *schemas) object(t reflect.Type) (schema, error) {
	members, fallback, err := fields(t)
	if err != nil {
		return nil, err
	}
	properties := map[string]schema{}
	var required []string
	for _, f := range members {
		value, req, err := s.fieldSchema(f)
		if err != nil {
			return nil, fmt.Errorf("openapiexport: %s.%s: %w", t, f.field.Name, err)
		}
		properties[f.name] = value
		if req {
			required = append(required, f.name)
		}
	}
	v := schema{"type": "object", "properties": properties}
	if len(required) > 0 {
		v["required"] = required
	}
	if fallback != nil {
		if fallback == reflect.TypeFor[jsontext.Value]() {
			v["additionalProperties"] = true
		} else {
			value, err := s.schema(fallback.Elem())
			if err != nil {
				return nil, err
			}
			v["additionalProperties"] = value
		}
	}
	return v, nil
}
