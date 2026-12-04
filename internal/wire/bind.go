package wire

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unsafe"
)

const (
	kindScalar uint8 = iota
	kindSlice
	kindText
	kindPtrText
	kindBinary
)

const (
	bodyNone uint8 = iota
	bodyCopy
	bodyJSONPtr
	bodyCustom
)

type (
	BodyTypes struct {
		Stream, Multipart reflect.Type
		MakeMultipart     func(func(*multipart.Writer) error) any
	}
	fieldLoc struct {
		ptrOffs []uintptr
		offset  uintptr
	}
	paramDesc struct {
		base        reflect.Type
		depth, kind uint8
		elem        *paramDesc
	}
	fieldStep struct {
		loc                   fieldLoc
		typ                   reflect.Type
		tag, name, field, qEq string
		omit, inline          bool
		bodyMode, scalarKind  uint8
		param                 *paramDesc
		evalBody              func(unsafe.Pointer) (any, error)
		projIdx               int
		pathSlots             []int
	}
	compiledPlan struct {
		pt                           *PathTemplate
		steps, querySteps, projSteps []fieldStep
		projType                     reflect.Type
		headerCount                  int
		nilRequired, fastPaths       bool
		fastScalar                   bool
	}
	multipartPart struct {
		name, text string
		binary     bool
		bytes      []byte
	}
)

var (
	bindingTags = [...]string{"path", "query", "header", "cookie", "body", "json"}
	textType    = reflect.TypeFor[encoding.TextMarshaler]()
	valType     = reflect.TypeFor[interface{ Validate() error }]()
	bytesType   = reflect.TypeFor[[]byte]()
	valuesType  = reflect.TypeFor[url.Values]()
	stringType  = reflect.TypeFor[string]()
)

func (l fieldLoc) resolve(base unsafe.Pointer) unsafe.Pointer {
	for _, off := range l.ptrOffs {
		if base = *(*unsafe.Pointer)(unsafe.Add(base, off)); base == nil {
			return nil
		}
	}
	return unsafe.Add(base, l.offset)
}

func ValidateValue(value any) error {
	if v, ok := value.(interface{ Validate() error }); ok && v != nil {
		if rv := reflect.ValueOf(value); rv.Kind() != reflect.Pointer || !rv.IsNil() {
			if err := v.Validate(); err != nil {
				return fmt.Errorf("defgo: validation failed: %w", err)
			}
		}
	}
	return nil
}

func ValidToken(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x20 || r >= 0x7f || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r)
	})
}

func Compile[In any](path, method string, bt BodyTypes) (func(In) (Placement, error), bool, error) {
	typ := reflect.TypeFor[In]()
	isPtr := typ != nil && typ.Kind() == reflect.Pointer
	plan, noop, err := compilePlan(typ, path, method, bt)
	if err != nil || noop {
		return func(In) (Placement, error) { return Placement{}, nil }, noop, err
	}
	if plan.fastScalar {
		return func(in In) (Placement, error) {
			base := unsafe.Pointer(&in)
			if isPtr {
				base = *(*unsafe.Pointer)(base)
			}
			p, err := plan.evalFastScalar(base)
			runtime.KeepAlive(in)
			return p, err
		}, false, nil
	}
	return func(in In) (Placement, error) {
		base := unsafe.Pointer(&in)
		if isPtr {
			base = *(*unsafe.Pointer)(base)
		}
		p, err := plan.eval(base)
		runtime.KeepAlive(in)
		return p, err
	}, false, nil
}

func compileType(typ reflect.Type, path, method string, bt BodyTypes) (func(reflect.Value) (Placement, error), error) {
	plan, noop, err := compilePlan(typ, path, method, bt)
	if err != nil || noop {
		if err != nil {
			return nil, err
		}
		return func(reflect.Value) (Placement, error) { return Placement{}, nil }, nil
	}
	return func(root reflect.Value) (Placement, error) {
		var ptr unsafe.Pointer
		if root.Kind() == reflect.Pointer {
			if !root.IsNil() {
				ptr = root.Elem().Addr().UnsafePointer()
			}
		} else {
			if !root.CanAddr() {
				cp := reflect.New(root.Type())
				cp.Elem().Set(root)
				root = cp.Elem()
			}
			ptr = root.Addr().UnsafePointer()
		}
		return plan.eval(ptr)
	}, nil
}

func walkStruct(typ reflect.Type, ptrOffs []uintptr, off uintptr, visiting map[reflect.Type]bool, visit func(reflect.StructField, fieldLoc, reflect.Type) (bool, error)) error {
	if visiting[typ] {
		return fmt.Errorf("defgo: recursive embedded struct %s", typ)
	}
	visiting[typ] = true
	defer delete(visiting, typ)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Tag.Get("defgo") == "-" {
			continue
		}
		fo, emb := off+f.Offset, f.Type
		if emb.Kind() == reflect.Pointer {
			emb = emb.Elem()
		}
		recurse, err := visit(f, fieldLoc{ptrOffs, fo}, emb)
		if err != nil {
			return err
		}
		if recurse {
			po, childOff := ptrOffs, fo
			if f.Type.Kind() == reflect.Pointer {
				po, childOff = append(slices.Clone(ptrOffs), fo), 0
			}
			if err := walkStruct(emb, po, childOff, visiting, visit); err != nil {
				return err
			}
		}
	}
	return nil
}

func containsBinding(typ reflect.Type) bool {
	found := errors.New("found")
	return typ.Kind() == reflect.Struct && errors.Is(walkStruct(typ, nil, 0, map[reflect.Type]bool{}, func(f reflect.StructField, _ fieldLoc, emb reflect.Type) (bool, error) {
		if slices.ContainsFunc(bindingTags[:], func(k string) bool { _, ok := f.Tag.Lookup(k); return ok }) {
			return false, found
		}
		return f.Anonymous && emb.Kind() == reflect.Struct, nil
	}), found)
}

func hasCSVOpt(s, key string) bool {
	for opt := range strings.SplitSeq(s, ",") {
		if opt == key || (strings.HasSuffix(key, ":") && strings.HasPrefix(opt, key)) {
			return true
		}
	}
	return false
}

func fastScalarKind(ps *paramDesc, ptrOffs []uintptr) uint8 {
	if len(ptrOffs) != 0 || ps.depth != 0 || ps.kind != kindScalar {
		return 0
	}
	switch ps.base.Kind() {
	case reflect.String:
		return 1
	case reflect.Int:
		return 2
	case reflect.Int64:
		return 3
	case reflect.Bool:
		return 4
	}
	return 0
}

func compilePlan(typ reflect.Type, path, method string, bt BodyTypes) (*compiledPlan, bool, error) {
	pt, err := CompilePathTemplate(path)
	if err != nil {
		return nil, false, err
	}
	if typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == nil || typ.Kind() != reflect.Struct {
		return nil, false, errors.New("defgo: input must be a struct or pointer to struct")
	}
	plan, seen := &compiledPlan{pt: pt, fastPaths: pt.fastSegs, fastScalar: true}, map[string]bool{}
	var projected []reflect.StructField
	var pathParams []string
	hasBody := false
	err = walkStruct(typ, nil, 0, map[reflect.Type]bool{}, func(f reflect.StructField, loc fieldLoc, emb reflect.Type) (bool, error) {
		var tag, rawVal string
		var anyTag, conflict bool
		for _, k := range bindingTags {
			if v, ok := f.Tag.Lookup(k); ok {
				anyTag = true
				if k != "json" || v != "-" {
					conflict, tag, rawVal = conflict || tag != "", k, v
				}
			}
		}
		if !f.IsExported() {
			if anyTag || (f.Anonymous && containsBinding(emb)) {
				return false, fmt.Errorf("defgo: unexported bound field %s", f.Name)
			}
			return false, nil
		}
		if anyTag && tag == "" {
			return false, nil
		}
		if f.Anonymous && tag == "" && emb.Kind() == reflect.Struct {
			return true, nil
		}
		if tag == "" {
			return false, fmt.Errorf("defgo: unbound exported field %s", f.Name)
		}
		if conflict {
			return false, fmt.Errorf("defgo: conflicting binding tags on %s", f.Name)
		}
		name, opt, hasOpt := strings.Cut(rawVal, ",")
		omit := hasOpt && opt == "omitzero"
		if tag == "json" {
			if hasCSVOpt(opt, "format:") {
				return false, fmt.Errorf("defgo: invalid json tag options on %s", f.Name)
			}
			omit, name = hasCSVOpt(opt, "omitzero") || hasCSVOpt(opt, "omitempty"), cmp.Or(name, f.Name)
		} else if hasOpt && (opt != "omitzero" || tag == "path") {
			return false, fmt.Errorf("defgo: invalid %s tag options on %s", tag, f.Name)
		}
		if name == "" {
			return false, fmt.Errorf("defgo: empty %s name on %s", tag, f.Name)
		}
		if (tag == "header" || tag == "cookie") && !ValidToken(name) {
			return false, fmt.Errorf("defgo: invalid %s name %q", tag, name)
		}
		if tag == "header" {
			name = http.CanonicalHeaderKey(name)
		}
		plan.nilRequired = plan.nilRequired || !omit
		if seen[tag+":"+name] {
			return false, fmt.Errorf("defgo: duplicate %s binding %q", tag, name)
		}
		seen[tag+":"+name] = true
		if tag == "body" || tag == "json" {
			if method == http.MethodGet || method == http.MethodHead || method == "WS" {
				return false, fmt.Errorf("defgo: %s cannot have a body", method)
			}
			plan.fastScalar = false
			if tag == "json" {
				if hasBody {
					return false, errors.New("defgo: body and json projection cannot coexist")
				}
				if err := validateJSON(f.Type, bt, map[reflect.Type]bool{}); err != nil {
					return false, err
				}
				if slices.ContainsFunc(projected, func(p reflect.StructField) bool { return p.Name == f.Name }) {
					return false, fmt.Errorf("defgo: duplicate projected field %s", f.Name)
				}
				projected = append(projected, reflect.StructField{Name: f.Name, Type: f.Type, Tag: reflect.StructTag("json:" + strconv.Quote(rawVal))})
				plan.projSteps = append(plan.projSteps, fieldStep{loc: loc, typ: f.Type, projIdx: len(projected) - 1})
				return false, nil
			}
			if hasBody || len(projected) != 0 {
				return false, errors.New("defgo: at most one body, without json projection")
			}
			mode, evalFn, err := compileBody(f.Type, name, bt)
			if err != nil {
				return false, err
			}
			hasBody = true
			plan.steps = append(plan.steps, fieldStep{loc: loc, typ: f.Type, tag: "body", omit: omit, bodyMode: mode, evalBody: evalFn})
			return false, nil
		}
		ps, err := compileParam(f.Type, tag == "query" || tag == "header", false, map[reflect.Type]bool{})
		if err != nil {
			return false, fmt.Errorf("defgo: %s: %w", f.Name, err)
		}
		sk := fastScalarKind(ps, loc.ptrOffs)
		plan.fastScalar = plan.fastScalar && sk != 0 && tag != "cookie"
		st := fieldStep{loc: loc, tag: tag, name: name, field: f.Name, omit: omit, scalarKind: sk, param: ps}
		if tag == "query" {
			st.qEq = url.QueryEscape(name) + "="
			plan.querySteps = append(plan.querySteps, st)
			return false, nil
		}
		if tag == "header" || tag == "cookie" {
			plan.headerCount++
		} else {
			pathParams = append(pathParams, name)
			for si, seg := range pt.segments {
				if seg.param && seg.text == name {
					st.pathSlots = append(st.pathSlots, si)
				}
			}
		}
		plan.steps = append(plan.steps, st)
		return false, nil
	})
	if err != nil {
		return nil, false, err
	}
	tp := pt.Params()
	for _, n := range tp {
		if !seen["path:"+n] {
			return nil, false, fmt.Errorf("defgo: missing path binding %q", n)
		}
	}
	for _, n := range pathParams {
		if !slices.Contains(tp, n) {
			return nil, false, fmt.Errorf("defgo: orphan path binding %q", n)
		}
	}
	if len(plan.steps) == 0 && len(plan.querySteps) == 0 && len(plan.projSteps) == 0 {
		return nil, true, nil
	}
	if len(projected) > 0 {
		plan.projType = reflect.StructOf(projected)
	}
	slices.SortStableFunc(plan.querySteps, func(a, b fieldStep) int { return cmp.Compare(a.name, b.name) })
	return plan, false, nil
}

func appendQueryVal(qb *strings.Builder, val string) {
	for i := range len(val) {
		if c := val[i]; !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~') {
			qb.WriteString(url.QueryEscape(val))
			return
		}
	}
	qb.WriteString(val)
}

func applyStep(s *fieldStep, val string, slots []string, hdrOut *http.Header, hdrCap int) error {
	if s.tag == "path" {
		for _, idx := range s.pathSlots {
			slots[idx] = val
		}
		return nil
	}
	if s.tag == "cookie" && strings.ContainsFunc(val, unicode.IsControl) {
		return fmt.Errorf("defgo: control character in cookie %s", s.name)
	}
	if s.tag == "header" && strings.ContainsFunc(val, func(r rune) bool { return (r < ' ' && r != '\t') || r == 0x7f }) {
		return fmt.Errorf("defgo: control character in header %s", s.name)
	}
	if *hdrOut == nil {
		*hdrOut = make(http.Header, max(1, hdrCap))
	}
	if s.tag == "cookie" {
		(&http.Request{Header: *hdrOut}).AddCookie(&http.Cookie{Name: s.name, Value: val})
	} else {
		(*hdrOut)[s.name] = append((*hdrOut)[s.name], val)
	}
	return nil
}

func emitQuery(s *fieldStep, val string, qb *strings.Builder) {
	if qb.Len() > 0 {
		qb.WriteByte('&')
	}
	qb.WriteString(s.qEq)
	appendQueryVal(qb, val)
}

func readFastScalar(kind uint8, ptr unsafe.Pointer, omit bool) (string, bool) {
	switch kind {
	case 1:
		s := *(*string)(ptr)
		return s, !omit || s != ""
	case 2:
		v := *(*int)(ptr)
		return strconv.FormatInt(int64(v), 10), !omit || v != 0
	case 3:
		v := *(*int64)(ptr)
		return strconv.FormatInt(v, 10), !omit || v != 0
	default:
		b := *(*bool)(ptr)
		return strconv.FormatBool(b), !omit || b
	}
}

func allocSlots(pt *PathTemplate, buf *[8]string) ([]string, bool) {
	if len(pt.params) == 0 {
		return buf[:0], false
	}
	if n := len(pt.segments); n <= len(*buf) {
		return buf[:n], true
	} else {
		return make([]string, n), true
	}
}

func (plan *compiledPlan) finishPath(slots []string, hasPath bool) (string, bool, error) {
	if !hasPath {
		return plan.pt.raw, plan.pt.fastStatic, nil
	}
	rawPath := plan.fastPaths
	var pb strings.Builder
	pb.Grow(len(plan.pt.raw) + 16)
	for i, seg := range plan.pt.segments {
		if i > 0 {
			pb.WriteByte('/')
		}
		if !seg.param {
			pb.WriteString(seg.text)
			continue
		}
		val := slots[i]
		if val == "" || val == "." || val == ".." || hasControl(val) {
			return "", false, errors.New("defgo: invalid or missing path parameter: " + seg.text)
		}
		esc := url.PathEscape(val)
		if rawPath && strings.IndexByte(esc, '%') >= 0 && (strings.Contains(esc, "%2e") || strings.Contains(esc, "%2E") || strings.Contains(esc, "%2f") || strings.Contains(esc, "%2F")) {
			rawPath = false
		}
		pb.WriteString(esc)
	}
	return pb.String(), rawPath, nil
}

func (plan *compiledPlan) evalFastScalar(base unsafe.Pointer) (p Placement, err error) {
	if base == nil {
		if plan.nilRequired {
			return p, errors.New("defgo: nil input with non-optional fields")
		}
		p.Path, p.RawPath = plan.pt.raw, plan.pt.fastStatic
		return p, nil
	}
	var slotBuf [8]string
	slots, hasPath := allocSlots(plan.pt, &slotBuf)
	for i := range plan.steps {
		s := &plan.steps[i]
		if val, ok := readFastScalar(s.scalarKind, unsafe.Add(base, s.loc.offset), s.omit); ok {
			if err = applyStep(s, val, slots, &p.Headers, plan.headerCount); err != nil {
				return p, err
			}
		}
	}
	if len(plan.querySteps) > 0 {
		var qb strings.Builder
		qb.Grow(24 * len(plan.querySteps))
		for i := range plan.querySteps {
			s := &plan.querySteps[i]
			if val, ok := readFastScalar(s.scalarKind, unsafe.Add(base, s.loc.offset), s.omit); ok {
				emitQuery(s, val, &qb)
			}
		}
		p.Query = qb.String()
	}
	p.Path, p.RawPath, err = plan.finishPath(slots, hasPath)
	return p, err
}

func (plan *compiledPlan) eval(base unsafe.Pointer) (p Placement, err error) {
	if base == nil {
		if plan.nilRequired {
			return p, errors.New("defgo: nil input with non-optional fields")
		}
		p.Path, p.RawPath = plan.pt.raw, plan.pt.fastStatic
		return p, nil
	}
	var slotBuf [8]string
	slots, hasPath := allocSlots(plan.pt, &slotBuf)
	for i := range plan.steps {
		s := &plan.steps[i]
		ptr := s.loc.resolve(base)
		if s.bodyMode != bodyNone {
			if ptr != nil && (!s.omit || !reflect.NewAt(s.typ, ptr).Elem().IsZero()) {
				switch s.bodyMode {
				case bodyCustom:
					if p.Body, err = s.evalBody(ptr); err != nil {
						return p, err
					}
				case bodyJSONPtr:
					p.Body = reflect.NewAt(s.typ, ptr).Interface()
				default:
					p.Body = reflect.NewAt(s.typ, ptr).Elem().Interface()
				}
			}
			continue
		}
		var emitted bool
		if ptr != nil && s.param.depth == 0 && s.param.kind == kindScalar {
			if val, ok := encodeScalar(s.param.base, ptr, s.omit); ok {
				if err = applyStep(s, val, slots, &p.Headers, plan.headerCount); err != nil {
					return p, err
				}
				emitted = true
			}
		} else if emitted, err = encodeParam(s.param, ptr, s.field, s.omit, func(val string, _ []byte, _ bool) error {
			return applyStep(s, val, slots, &p.Headers, plan.headerCount)
		}); err != nil {
			return p, err
		}
		if !emitted && s.tag == "path" {
			return p, fmt.Errorf("defgo: missing required path parameter %s (nil or omitted field)", s.name)
		}
	}
	if len(plan.querySteps) > 0 {
		var qb strings.Builder
		qb.Grow(24 * len(plan.querySteps))
		for i := range plan.querySteps {
			s := &plan.querySteps[i]
			ptr := s.loc.resolve(base)
			if ptr != nil && s.param.depth == 0 && s.param.kind == kindScalar {
				if val, ok := encodeScalar(s.param.base, ptr, s.omit); ok {
					emitQuery(s, val, &qb)
				}
				continue
			}
			if _, err = encodeParam(s.param, ptr, s.field, s.omit, func(val string, _ []byte, _ bool) error {
				emitQuery(s, val, &qb)
				return nil
			}); err != nil {
				return p, err
			}
		}
		p.Query = qb.String()
	}
	if p.Path, p.RawPath, err = plan.finishPath(slots, hasPath); err != nil {
		return p, err
	}
	if plan.projType != nil {
		v := reflect.New(plan.projType).Elem()
		for i := range plan.projSteps {
			if ps := &plan.projSteps[i]; ps.loc.resolve(base) != nil {
				v.Field(ps.projIdx).Set(reflect.NewAt(ps.typ, ps.loc.resolve(base)).Elem())
			}
		}
		p.Body = v.Interface()
	}
	return p, nil
}

func unwrapPtrType(t reflect.Type, seen map[reflect.Type]bool, errMsg string) (reflect.Type, uint8, error) {
	var depth uint8
	for t.Kind() == reflect.Pointer {
		if seen[t] {
			return nil, 0, fmt.Errorf(errMsg, t)
		}
		seen[t], depth, t = true, depth+1, t.Elem()
	}
	return t, depth, nil
}

func encodeScalar(t reflect.Type, ptr unsafe.Pointer, omit bool) (string, bool) {
	switch t.Kind() {
	case reflect.String:
		return readFastScalar(1, ptr, omit)
	case reflect.Int:
		return readFastScalar(2, ptr, omit)
	case reflect.Int64:
		return readFastScalar(3, ptr, omit)
	case reflect.Bool:
		return readFastScalar(4, ptr, omit)
	}
	rv := reflect.NewAt(t, ptr).Elem()
	if omit && rv.IsZero() {
		return "", false
	}
	switch rv.Kind() {
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return strconv.FormatInt(rv.Int(), 10), true
	case reflect.Float32, reflect.Float64:
		return strconv.FormatFloat(rv.Float(), 'g', -1, t.Bits()), true
	default:
		return strconv.FormatUint(rv.Uint(), 10), true
	}
}

func compileParam(t reflect.Type, repeated, allowBinary bool, seen map[reflect.Type]bool) (*paramDesc, error) {
	errMsg := "unsupported recursive parameter type %s"
	if allowBinary {
		errMsg = "defgo: unsupported recursive multipart type %s"
	}
	base, depth, err := unwrapPtrType(t, seen, errMsg)
	if err != nil {
		return nil, err
	}
	ps := &paramDesc{base: base, depth: depth}
	switch {
	case allowBinary && base == bytesType:
		ps.kind = kindBinary
	case base.Implements(textType):
		ps.kind = kindText
	case reflect.PointerTo(base).Implements(textType):
		ps.kind = kindPtrText
	case base.Kind() == reflect.Slice && repeated:
		ps.kind = kindSlice
		if ps.elem, err = compileParam(base.Elem(), false, false, seen); err != nil {
			return nil, err
		}
	default:
		switch base.Kind() {
		case reflect.String, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Float32, reflect.Float64:
		default:
			return nil, fmt.Errorf("unsupported parameter type %s", base)
		}
	}
	return ps, nil
}

func isNilTextMarshaler(rv reflect.Value) bool {
	for rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return true
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan:
		return rv.IsNil()
	}
	return false
}

func encodeParam(ps *paramDesc, ptr unsafe.Pointer, field string, omit bool, emit func(string, []byte, bool) error) (bool, error) {
	if ptr == nil {
		return false, nil
	}
	for range ps.depth {
		if ptr = *(*unsafe.Pointer)(ptr); ptr == nil {
			return false, nil
		}
		omit = false
	}
	var err error
	emitted := false
	switch ps.kind {
	case kindBinary:
		if b := *(*[]byte)(ptr); !omit || len(b) > 0 {
			emitted, err = true, emit("", bytes.Clone(b), true)
		}
	case kindText, kindPtrText:
		rv := reflect.NewAt(ps.base, ptr)
		if !omit || !rv.Elem().IsZero() {
			if ps.kind == kindText {
				rv = rv.Elem()
			}
			if isNilTextMarshaler(rv) {
				err = errors.New("defgo: nil TextMarshaler")
				break
			}
			if b, mErr := rv.Interface().(encoding.TextMarshaler).MarshalText(); mErr != nil {
				err = mErr
			} else {
				emitted, err = true, emit(string(b), nil, false)
			}
		}
	case kindSlice:
		rv := reflect.NewAt(ps.base, ptr).Elem()
		for i := range rv.Len() {
			ok, sErr := encodeParam(ps.elem, rv.Index(i).Addr().UnsafePointer(), "", false, emit)
			emitted = emitted || ok
			if sErr != nil {
				err = sErr
				break
			}
		}
	default:
		if val, ok := encodeScalar(ps.base, ptr, omit); ok {
			emitted, err = true, emit(val, nil, false)
		}
	}
	if err != nil && field != "" && !strings.HasPrefix(err.Error(), "defgo: ") {
		return false, fmt.Errorf("defgo: %s: %w", field, err)
	}
	return emitted, err
}

func compileBody(t reflect.Type, kind string, bt BodyTypes) (uint8, func(unsafe.Pointer) (any, error), error) {
	base, depth, err := unwrapPtrType(t, map[reflect.Type]bool{}, "defgo: unsupported recursive body pointer %s")
	if err != nil {
		return bodyNone, nil, err
	}
	isRaw := base == stringType || base == bytesType || base == valuesType
	var fn func(unsafe.Pointer) (any, error)
	switch kind {
	case "raw":
		if !isRaw {
			return bodyNone, nil, fmt.Errorf("defgo: unsupported raw body %s", base)
		}
	case "stream":
		if bt.Stream == nil || base != bt.Stream {
			return bodyNone, nil, fmt.Errorf("defgo: invalid stream body type %s", base)
		}
	case "json":
		if err := validateJSON(base, bt, map[reflect.Type]bool{}); err != nil {
			return bodyNone, nil, err
		}
		if depth == 0 && !isRaw {
			if base.Kind() == reflect.Struct && (!reflect.PointerTo(base).Implements(valType) || base.Implements(valType)) {
				return bodyJSONPtr, nil, nil
			}
			return bodyCopy, nil, nil
		}
		if depth > 0 && !isRaw {
			return bodyCustom, func(ptr unsafe.Pointer) (any, error) {
				if rv := reflect.NewAt(t, ptr).Elem(); !rv.IsNil() {
					return rv.Interface(), nil
				}
				return nil, nil
			}, nil
		}
		fn = func(p unsafe.Pointer) (any, error) {
			b, err := jsonv2.Marshal(reflect.NewAt(base, p).Elem().Interface())
			return jsontext.Value(b), err
		}
	case "form":
		if base != valuesType {
			if base.Kind() != reflect.Struct {
				return bodyNone, nil, fmt.Errorf("defgo: unsupported form body %s", base)
			}
			steps, explicit, err := compileKVStruct(base, "form", false)
			if err != nil {
				return bodyNone, nil, err
			}
			fn = func(p unsafe.Pointer) (any, error) {
				form := make(url.Values, len(steps))
				return form, evalKV(steps, explicit, "form", p, func(name, text string, _ []byte, _ bool) { form.Add(name, text) })
			}
		}
	case "multipart":
		if bt.Multipart == nil || base != bt.Multipart {
			if bt.MakeMultipart == nil || (base.Kind() != reflect.Map && base.Kind() != reflect.Struct) || (base.Kind() == reflect.Map && base.Key().Kind() != reflect.String) {
				return bodyNone, nil, fmt.Errorf("defgo: invalid multipart body type %s", base)
			}
			var steps []fieldStep
			var explicit map[string]bool
			label := ""
			if base.Kind() == reflect.Map {
				ps, err := compileParam(base.Elem(), true, true, map[reflect.Type]bool{})
				if err != nil {
					return bodyNone, nil, err
				}
				steps = []fieldStep{{typ: base, inline: true, param: ps}}
			} else if steps, explicit, err = compileKVStruct(base, "multipart", true); err != nil {
				return bodyNone, nil, err
			} else {
				label = "multipart"
			}
			fn = func(p unsafe.Pointer) (any, error) {
				var parts []multipartPart
				err := evalKV(steps, explicit, label, p, func(name, text string, raw []byte, bin bool) {
					parts = append(parts, multipartPart{name, text, bin, raw})
				})
				return bt.MakeMultipart(func(w *multipart.Writer) error {
					for _, pt := range parts {
						if !pt.binary {
							if err := w.WriteField(pt.name, pt.text); err != nil {
								return err
							}
						} else if fw, err := w.CreateFormFile(pt.name, pt.name); err != nil {
							return err
						} else if _, err = fw.Write(pt.bytes); err != nil {
							return err
						}
					}
					return nil
				}), err
			}
		}
	default:
		return bodyNone, nil, fmt.Errorf("defgo: invalid body mode %q", kind)
	}
	if fn == nil {
		if depth == 0 {
			return bodyCopy, nil, nil
		}
		fn = func(p unsafe.Pointer) (any, error) { return reflect.NewAt(base, p).Elem().Interface(), nil }
	}
	return bodyCustom, func(ptr unsafe.Pointer) (any, error) {
		for range depth {
			if ptr = *(*unsafe.Pointer)(ptr); ptr == nil {
				return nil, nil
			}
		}
		return fn(ptr)
	}, nil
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
			if f := t.Field(i); f.IsExported() {
				jt := f.Tag.Get("json")
				if jt == "-" {
					continue
				}
				if _, opt, ok := strings.Cut(jt, ","); ok && hasCSVOpt(opt, "format:") {
					return fmt.Errorf("defgo: forbidden JSON format tag on %s", f.Name)
				}
				if err := validateJSON(f.Type, bt, seen); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func compileKVStruct(t reflect.Type, label string, multipart bool) ([]fieldStep, map[string]bool, error) {
	explicit, steps := map[string]bool{}, []fieldStep(nil)
	err := walkStruct(t, nil, 0, map[reflect.Type]bool{}, func(f reflect.StructField, loc fieldLoc, emb reflect.Type) (bool, error) {
		if !f.IsExported() {
			return false, nil
		}
		tagVal, ok := f.Tag.Lookup("form")
		if !ok {
			tagVal, _ = f.Tag.Lookup("json")
		}
		if tagVal == "-" {
			return false, nil
		}
		if f.Anonymous && tagVal == "" && emb.Kind() == reflect.Struct {
			return true, nil
		}
		name, rest, _ := strings.Cut(tagVal, ",")
		omit, inline := hasCSVOpt(rest, "omitzero") || hasCSVOpt(rest, "omitempty"), hasCSVOpt(rest, "inline") || hasCSVOpt(rest, "embed")
		valType := f.Type
		if inline {
			if f.Type.Kind() != reflect.Map || f.Type.Key().Kind() != reflect.String {
				return false, fmt.Errorf("defgo: inline field %s must be a string-keyed map", f.Name)
			}
			valType = f.Type.Elem()
		} else {
			name = cmp.Or(name, f.Name)
			if explicit[name] {
				return false, fmt.Errorf("defgo: duplicate %s field %q", label, name)
			}
			explicit[name] = true
		}
		ps, err := compileParam(valType, true, multipart, map[reflect.Type]bool{})
		if err != nil {
			return false, fmt.Errorf("defgo: %s: %w", f.Name, err)
		}
		steps = append(steps, fieldStep{loc: loc, typ: f.Type, name: name, field: f.Name, omit: omit, inline: inline, param: ps})
		return false, nil
	})
	return steps, explicit, err
}

func evalKV(steps []fieldStep, explicit map[string]bool, label string, base unsafe.Pointer, emit func(string, string, []byte, bool)) error {
	for i := range steps {
		s := &steps[i]
		ptr := s.loc.resolve(base)
		if ptr == nil {
			continue
		}
		if s.inline {
			mv := reflect.NewAt(s.typ, ptr).Elem()
			if mv.Len() == 0 {
				continue
			}
			keys := mv.MapKeys()
			slices.SortFunc(keys, func(a, b reflect.Value) int { return cmp.Compare(a.String(), b.String()) })
			for _, k := range keys {
				ks := k.String()
				if explicit[ks] {
					return fmt.Errorf("defgo: conflicting %s field %q", label, ks)
				}
				cp := reflect.New(mv.Type().Elem())
				cp.Elem().Set(mv.MapIndex(k))
				if _, err := encodeParam(s.param, cp.UnsafePointer(), "", false, func(val string, b []byte, bin bool) error { emit(ks, val, b, bin); return nil }); err != nil {
					if s.field == "" {
						return fmt.Errorf("defgo: %s: %w", ks, err)
					}
					return fmt.Errorf("defgo: %s[%q]: %w", s.field, ks, err)
				}
			}
			continue
		}
		if _, err := encodeParam(s.param, ptr, s.field, s.omit, func(val string, b []byte, bin bool) error { emit(s.name, val, b, bin); return nil }); err != nil {
			return err
		}
	}
	return nil
}
