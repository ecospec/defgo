package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/pb33f/go-yaml"
	"github.com/pb33f/libopenapi"
	"github.com/pb33f/libopenapi/datamodel"
	"github.com/pb33f/libopenapi/datamodel/high/base"
	"github.com/pb33f/libopenapi/datamodel/high/v2"
	"github.com/pb33f/libopenapi/datamodel/high/v3"
	"github.com/pb33f/libopenapi/index"
	"github.com/pb33f/libopenapi/orderedmap"
)

var (
	statFile      = (*os.File).Stat
	newOpenAPIDoc = libopenapi.NewDocumentWithConfiguration
)

const (
	defaultMaxBytes    int64 = 32 << 20
	errorStrategyNone        = "none"
	errorStrategyUnion       = "union"
	mixed2xxOmit             = "omit"
	mixed2xxSplit            = "split"
)

type schemaKind uint8

const (
	kindUnknown schemaKind = iota
	kindScalar
	kindNull
	kindObject
	kindArray
	kindMap
	kindAlias
	kindEnum
	kindLiteral
	kindIntersection
	kindUnion
	kindDiscriminatedUnion
)

type (
	schemaDecl struct {
		Name, FileKey, ComponentName, GoTypeHint, Description, TagWireName string
		Kind                                                               schemaKind
		Nullable, Recursive, StrictRequired                                bool
		Constraints, RequiredKeys                                          []string
		Pos                                                                sourcePos
		Fields                                                             []objectField
		Additional, Element, Alias                                         *schemaDecl
		EnumValues                                                         []enumMember
		Members                                                            []intersectionMember
		Variants                                                           []unionVariant
	}
	objectField struct {
		GoName, WireName, BindingTag, Description string
		Schema                                    *schemaDecl
		Required, Nullable, PointerPromoted       bool
		Constraints                               []string
	}
	enumMember struct {
		GoName string
		Num    bool
		Raw    jsontext.Value
	}
	intersectionMember struct {
		Schema          *schemaDecl
		PointerPromoted bool
	}
	unionVariant struct {
		DiscriminatorValues []string
		Schema              *schemaDecl
	}
	sseEvent struct {
		Name   string
		Schema *schemaDecl
	}
	operationDef struct {
		Name, Group, Method, PathTemplate, Description, Mixed2xxNote string
		InputSchema, OutputSchema, ErrorSchema                       *schemaDecl
		SSEEvents                                                    []sseEvent
	}
	irBundle struct {
		Operations []*operationDef
		Schemas    []*schemaDecl
	}
	rawParam struct {
		name, in, style, media, desc string
		required                     bool
		explode                      *bool
		proxy                        *base.SchemaProxy
		direct                       *schemaDecl
		pos                          sourcePos
	}
	respEntry struct {
		status, media    string
		proxy, itemProxy *base.SchemaProxy
	}
	compEntry struct {
		proxy *base.SchemaProxy
		name  string
	}
	lowerer struct {
		cfg       genConfig
		rootIndex *index.SpecIndex
		bundle    *irBundle
		diags     []diagnostic
		names     map[string]bool
		byID      map[string]*schemaDecl
		byNode    map[*yaml.Node]*schemaDecl
		comps     map[string]compEntry
		compOrder []string
	}
	boundedFS struct {
		root    string
		max     int64
		rolodex *index.Rolodex
		mu      sync.Mutex
		files   map[string]*memoryFile
	}
	memoryFile struct {
		*bytes.Reader
		fs.FileInfo
		data  []byte
		path  string
		node  *yaml.Node
		index *index.SpecIndex
	}
)

func (f objectField) structTag() string {
	if f.BindingTag != "" {
		return f.BindingTag
	}
	if !f.Required {
		return "json:" + strconv.Quote(f.WireName+",omitzero")
	}
	return "json:" + strconv.Quote(f.WireName)
}
func (f objectField) goType() string {
	t := f.Schema.goType()
	if !f.Required || f.Nullable || f.PointerPromoted {
		return "*" + t
	}
	return t
}
func (d *schemaDecl) goType() string { return d.goTypeSeen(map[*schemaDecl]bool{}) }
func (d *schemaDecl) goTypeSeen(seen map[*schemaDecl]bool) string {
	switch {
	case d == nil || d.Kind == kindUnknown:
		return "jsontext.Value"
	case d.ComponentName != "":
		return d.Name
	case d.Kind == kindAlias && d.Alias != nil && !seen[d]:
		seen[d] = true
		return d.Alias.goTypeSeen(seen)
	case d.Kind == kindScalar || d.Kind == kindNull:
		return d.GoTypeHint
	case d.Kind == kindMap:
		return "map[string]" + d.Element.goTypeSeen(seen)
	case d.Kind == kindArray:
		return "[]" + d.Element.goTypeSeen(seen)
	}
	return d.Name
}

func (f *boundedFS) Open(name string) (fs.File, error) {
	rootDir := cmp.Or(f.root, ".")
	rootAbs, _ := filepath.Abs(rootDir)
	nameAbs := name
	if !filepath.IsAbs(nameAbs) {
		nameAbs = filepath.Join(rootAbs, nameAbs)
	}
	nameAbs = filepath.Clean(nameAbs)
	rel, err := filepath.Rel(rootAbs, nameAbs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, fmt.Errorf("reference escapes root: %s", name)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.files[nameAbs]; c != nil {
		cp := *c
		cp.Reader = bytes.NewReader(c.data)
		return &cp, nil
	}
	file, err := os.OpenInRoot(rootAbs, rel)
	if err != nil {
		if linfo, lerr := os.Lstat(nameAbs); lerr == nil && !linfo.Mode().IsRegular() {
			return nil, fmt.Errorf("reference is not a regular file: %s", nameAbs)
		}
		return nil, err
	}
	defer file.Close()
	info, err := statFile(file)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("reference is not a regular file: %s", nameAbs)
	}
	data, err := readBounded(file, f.max, "reference exceeds MaxBytes")
	if err != nil {
		return nil, err
	}
	var node yaml.Node
	if err := yaml.Unmarshal(data, &node); err != nil {
		return nil, err
	}
	cfg := *f.rolodex.GetConfig()
	cfg.SpecAbsolutePath, cfg.SpecInfo, cfg.Rolodex = nameAbs, nil, f.rolodex
	idx := index.NewSchemaIndex(&node, &cfg)
	f.rolodex.AddIndex(idx)
	res := &memoryFile{bytes.NewReader(data), info, data, nameAbs, &node, idx}
	if f.files == nil {
		f.files = map[string]*memoryFile{}
	}
	f.files[nameAbs] = res
	return res, nil
}
func (f *boundedFS) GetFiles() map[string]index.RolodexFile     { return nil }
func (f *boundedFS) SetRolodex(r *index.Rolodex)                { f.rolodex = r; r.GetConfig().AllowFileLookup = true }
func (f *boundedFS) SetLogger(*slog.Logger)                     {}
func (f *memoryFile) Stat() (fs.FileInfo, error)                { return f.FileInfo, nil }
func (f *memoryFile) Close() error                              { return nil }
func (f *memoryFile) GetContent() string                        { return string(f.data) }
func (f *memoryFile) GetFileExtension() index.FileExtension     { return index.ExtractFileType(f.path) }
func (f *memoryFile) GetFullPath() string                       { return f.path }
func (f *memoryFile) GetErrors() []error                        { return nil }
func (f *memoryFile) GetContentAsYAMLNode() (*yaml.Node, error) { return f.node, nil }
func (f *memoryFile) GetIndex() *index.SpecIndex                { return f.index }
func (f *memoryFile) WaitForIndexing()                          {}

func loadAndLower(ctx context.Context, cfg genConfig) (*irBundle, []diagnostic, bool) {
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = defaultMaxBytes
	}
	fail := func(code diagCode, err error, n *yaml.Node, load bool) (*irBundle, []diagnostic, bool) {
		pos := position(cfg.Input, n)
		if e, ok := errors.AsType[*yaml.LoadError](err); ok {
			pos.Line, pos.Column = e.Mark.Line, e.Mark.Column
		} else if e, ok := errors.AsType[*index.ResolvingError](err); ok && e.Node != nil {
			pos = position(cfg.Input, e.Node)
		}
		return nil, []diagnostic{{code, severityError, err.Error(), "", pos}}, load
	}
	if cfg.MaxBytes < 1 || cfg.MaxBytes == math.MaxInt64 {
		return fail(CLI_OPENAPI_LOAD, fmt.Errorf("MaxBytes must be positive"), nil, true)
	}
	if cfg.ErrorStrategy != "" && cfg.ErrorStrategy != errorStrategyNone && cfg.ErrorStrategy != errorStrategyUnion ||
		cfg.Mixed2xxStrategy != "" && cfg.Mixed2xxStrategy != mixed2xxOmit && cfg.Mixed2xxStrategy != mixed2xxSplit {
		return nil, []diagnostic{{Code: CLI_OPENAPI_INVALID, Severity: severityError, Message: "invalid lowering strategy"}}, false
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Transport: cfg.RoundTripper, Timeout: 30 * time.Second}
	}
	fetch := func(addr string) (*http.Response, []byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
		if err != nil {
			return nil, nil, err
		}
		res, err := client.Do(req)
		if err != nil {
			return nil, nil, err
		}
		defer res.Body.Close()
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return nil, nil, fmt.Errorf("GET %s: HTTP %d", addr, res.StatusCode)
		}
		b, err := readBounded(res.Body, cfg.MaxBytes, "input exceeds MaxBytes")
		res.Body = io.NopCloser(bytes.NewReader(b))
		return res, b, err
	}
	remote := strings.HasPrefix(cfg.Input, "https://") || strings.HasPrefix(cfg.Input, "http://")
	data, err := cfg.Inline, error(nil)
	if data == nil && remote {
		_, data, err = fetch(cfg.Input)
	} else if data == nil {
		data, err = readFileBounded(cfg.Input, cfg.MaxBytes, "input exceeds MaxBytes")
	}
	if err != nil {
		return fail(CLI_OPENAPI_LOAD, err, nil, true)
	}
	if int64(len(data)) > cfg.MaxBytes {
		return fail(CLI_OPENAPI_LOAD, fmt.Errorf("input exceeds MaxBytes (%d)", cfg.MaxBytes), nil, true)
	}
	if tr := bytes.TrimSpace(data); strings.HasSuffix(cfg.Input, ".json") || (len(tr) > 1 && tr[0] == '{' && bytes.HasPrefix(bytes.TrimSpace(tr[1:]), []byte{'"'})) {
		var value jsontext.Value
		if err := jsonv2.Unmarshal(data, &value); err != nil {
			off := len(data)
			if e, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
				off = min(int(e.ByteOffset), len(data))
			}
			before := data[:off]
			col := off - max(bytes.LastIndexByte(before, '\n'), -1)
			return nil, []diagnostic{{CLI_OPENAPI_INVALID, severityError, err.Error(), "", sourcePos{cfg.Input, 1 + bytes.Count(before, []byte{'\n'}), col}}}, true
		}
	}
	var root yaml.Node
	if err = yaml.Unmarshal(data, &root); err != nil {
		return fail(CLI_OPENAPI_INVALID, err, nil, true)
	}
	node := unwrap(&root)
	ver := member(node, "openapi")
	if ver == nil {
		ver = member(node, "swagger")
	}
	info, paths := member(node, "info"), member(node, "paths")
	switch {
	case node == nil || node.Kind != yaml.MappingNode:
		return fail(CLI_OPENAPI_INVALID, fmt.Errorf("expected an OpenAPI object"), node, true)
	case ver == nil || !(ver.Value == "2.0" || strings.HasPrefix(ver.Value, "3.0.") || strings.HasPrefix(ver.Value, "3.1.") || strings.HasPrefix(ver.Value, "3.2.")):
		return fail(CLI_OPENAPI_INVALID, fmt.Errorf("expected Swagger 2.0 or OpenAPI 3.0–3.2 version"), ver, true)
	case info == nil || info.Kind != yaml.MappingNode || member(info, "title") == nil || member(info, "version") == nil:
		return fail(CLI_OPENAPI_INVALID, fmt.Errorf("info.title and info.version are required"), node, true)
	case paths != nil && paths.Kind != yaml.MappingNode:
		return fail(CLI_OPENAPI_INVALID, fmt.Errorf("paths must be an object"), paths, true)
	case paths == nil && (ver.Value == "2.0" || strings.HasPrefix(ver.Value, "3.0.") || (member(node, "components") == nil && member(node, "webhooks") == nil)):
		return fail(CLI_OPENAPI_INVALID, fmt.Errorf("missing paths or reusable API structure"), node, true)
	}
	dcfg := datamodel.NewDocumentConfiguration()
	dcfg.AllowRemoteReferences, dcfg.SpecFilePath, dcfg.Logger = cfg.AllowRemoteRefs, cfg.Input, slog.New(slog.NewTextHandler(io.Discard, nil))
	dcfg.RemoteURLHandler = func(u string) (*http.Response, error) { r, _, e := fetch(u); return r, e }
	if remote {
		u, _ := url.Parse(cfg.Input)
		dcfg.BaseURL = u.ResolveReference(&url.URL{Path: "."})
	} else if cfg.Inline == nil || cfg.BaseDir != "" {
		dir := cfg.BaseDir
		if dir == "" {
			dir = filepath.Dir(cfg.Input)
		}
		if dcfg.BasePath, err = absPath(dir); err != nil {
			return fail(CLI_OPENAPI_LOAD, err, nil, true)
		}
		dcfg.AllowFileReferences, dcfg.LocalFS = true, &boundedFS{root: dcfg.BasePath, max: cfg.MaxBytes}
	}
	doc, err := newOpenAPIDoc(data, dcfg)
	if err != nil {
		return fail(CLI_OPENAPI_INVALID, err, node, true)
	}
	defer doc.Release()
	l := &lowerer{cfg: cfg, bundle: &irBundle{}, names: map[string]bool{}, byID: map[string]*schemaDecl{}, byNode: map[*yaml.Node]*schemaDecl{}, comps: map[string]compEntry{}}
	var empty bool
	if doc.GetSpecInfo().Version == "2.0" {
		m, bErr := doc.BuildV2Model()
		if empty, err = m == nil, bErr; !empty && onlyCircular(err) {
			l.rootIndex = m.Index
			l.lowerV2(&m.Model)
		}
	} else {
		m, bErr := doc.BuildV3Model()
		if empty, err = m == nil, bErr; !empty && onlyCircular(err) {
			l.rootIndex = m.Index
			l.lowerV3(&m.Model)
		}
	}
	if empty || !onlyCircular(err) {
		return fail(CLI_OPENAPI_INVALID, cmp.Or(err, fmt.Errorf("empty OpenAPI model")), node, true)
	}
	for _, id := range l.compOrder {
		l.lowerComp(id, "shared")
	}
	if slices.ContainsFunc(l.diags, func(d diagnostic) bool { return d.Severity == severityError }) {
		return nil, l.diags, false
	}
	l.analyzeCycles()
	return l.bundle, l.diags, false
}

func onlyCircular(err error) bool {
	switch e := err.(type) {
	case *index.ResolvingError:
		return e.CircularReference != nil
	case interface{ Unwrap() []error }:
		return !slices.ContainsFunc(e.Unwrap(), func(c error) bool { return !onlyCircular(c) })
	case interface{ Unwrap() error }:
		return onlyCircular(e.Unwrap())
	}
	return err == nil
}
func position(file string, n *yaml.Node) sourcePos {
	if n != nil {
		return sourcePos{file, n.Line, n.Column}
	}
	return sourcePos{File: file}
}
func unwrap(n *yaml.Node) *yaml.Node {
	if n != nil && n.Kind == yaml.DocumentNode && len(n.Content) > 0 {
		return n.Content[0]
	}
	return n
}
func member(n *yaml.Node, key string) *yaml.Node {
	if n = unwrap(n); n != nil && n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == key {
				return n.Content[i+1]
			}
		}
	}
	return nil
}
func canonicalRef(ref string) string {
	return strings.Replace(ref, "#/definitions/", "#/components/schemas/", 1)
}

func uniqueName(used map[string]bool, base string) string {
	name := base
	for i := 2; used[name]; i++ {
		name = fmt.Sprintf("%s%d", base, i)
	}
	used[name] = true
	return name
}
func (l *lowerer) warn(code diagCode, msg, loc string, pos sourcePos) {
	l.diags = append(l.diags, diagnostic{code, severityWarning, msg, loc, pos})
}
func (l *lowerer) sourcePos(node *yaml.Node, idx *index.SpecIndex) sourcePos {
	file := l.cfg.Input
	if idx != nil && idx != l.rootIndex && idx.GetSpecAbsolutePath() != "" {
		file = idx.GetSpecAbsolutePath()
	}
	return position(file, node)
}
func (l *lowerer) opName(base, group string, pos sourcePos) string {
	name := goName(base)
	if l.names[name] {
		l.warn(CLI_DUPLICATE_OPERATION_NAME, "duplicate operation name "+name, group, pos)
		return uniqueName(l.names, name)
	}
	l.names[name] = true
	return name
}
func (l *lowerer) newDecl(name, file, cname string, pos sourcePos) *schemaDecl {
	d := &schemaDecl{Name: uniqueName(l.names, goName(name)), FileKey: file, ComponentName: cname, Pos: pos}
	l.bundle.Schemas = append(l.bundle.Schemas, d)
	return d
}
func (l *lowerer) registerComponents(m *orderedmap.Map[string, *base.SchemaProxy], prefix string) {
	for name, p := range m.FromOldest() {
		id := canonicalRef(prefix + strings.ReplaceAll(strings.ReplaceAll(name, "~", "~0"), "/", "~1"))
		l.comps[id] = compEntry{p, name}
		l.compOrder = append(l.compOrder, id)
	}
}

func (l *lowerer) refID(p *base.SchemaProxy) (ref, id string, nullable bool, pos sourcePos) {
	ref, node, low := p.GetReference(), p.GetValueNode(), p.GoLow()
	if low != nil && low.IsTransformedRefWithSiblings() {
		node = low.TransformedRef
	}
	for _, k := range []string{"nullable", "x-nullable"} {
		if v := member(node, k); v != nil && v.Value == "true" {
			nullable = true
		}
	}
	if v := member(node, "$ref"); nullable && v != nil && v.Value != "" {
		ref = v.Value
	}
	var idx *index.SpecIndex
	if low != nil {
		idx = low.GetIndex()
	}
	pos = l.sourcePos(p.GetValueNode(), idx)
	if ref != "" {
		if id = canonicalRef(ref); !strings.HasPrefix(ref, "#") || (idx != nil && idx != l.rootIndex) {
			src := pos.File
			if src == "" {
				src = l.rootIndex.GetSpecAbsolutePath()
			}
			if !strings.HasPrefix(src, "http://") && !strings.HasPrefix(src, "https://") {
				src, _ = filepath.Abs(src)
				src = filepath.ToSlash(src)
			}
			if u, err := url.Parse(src); err == nil {
				if r, err := url.Parse(ref); err == nil {
					id = canonicalRef(u.ResolveReference(r).String())
				}
			}
		}
	}
	return ref, id, nullable, pos
}

func (l *lowerer) lowerComp(id, file string) *schemaDecl {
	if d := l.byID[id]; d != nil {
		return d
	}
	c := l.comps[id]
	ref, _, nullable, pos := l.refID(c.proxy)
	d := l.newDecl(c.name, file, c.name, pos)
	d.Nullable, l.byID[id] = nullable, d
	if raw := c.proxy.GetValueNode(); ref != "" && raw != nil && len(raw.Content) == 2 {
		if tid := canonicalRef(ref); l.comps[tid].proxy != nil || l.byID[tid] != nil {
			t := l.lowerComp(tid, file)
			d.Kind, d.Alias, d.Nullable = kindAlias, t, t.Nullable
			return d
		}
	}
	l.fillProxy(d, c.proxy, c.name, file)
	return d
}

func (l *lowerer) lowerProxy(p *base.SchemaProxy, name, file string) (*schemaDecl, bool) {
	if p == nil {
		d := l.newDecl(name, file, "", sourcePos{})
		d.Kind, d.GoTypeHint = kindUnknown, "jsontext.Value"
		return d, false
	}
	if ref, id, nullable, pos := l.refID(p); ref != "" {
		d := l.byID[id]
		if d == nil {
			if _, ok := l.comps[id]; ok {
				d = l.lowerComp(id, file)
			} else {
				_, frag, _ := strings.Cut(ref, "#")
				_, cname, _ := strings.CutLast(frag, "/")
				d = l.newDecl(name, file, strings.ReplaceAll(strings.ReplaceAll(cname, "~1", "/"), "~0", "~"), pos)
				l.byID[id] = d
				l.fillProxy(d, p, name, file)
			}
		}
		return d, nullable || d.Nullable
	} else if node := p.GetValueNode(); node != nil && l.byNode[node] != nil {
		return l.byNode[node], nullable || l.byNode[node].Nullable
	} else {
		d := l.newDecl(name, file, "", pos)
		d.Nullable = nullable
		if node != nil {
			l.byNode[node] = d
		}
		l.fillProxy(d, p, name, file)
		return d, d.Nullable
	}
}

var constraintKeys = map[string]bool{
	"format": true, "minimum": true, "maximum": true, "exclusiveMinimum": true, "exclusiveMaximum": true,
	"minLength": true, "maxLength": true, "pattern": true, "multipleOf": true,
	"minItems": true, "maxItems": true, "uniqueItems": true, "minProperties": true, "maxProperties": true,
}

func extractConstraints(raw *yaml.Node) (out []string) {
	for i := 0; raw != nil && i+1 < len(raw.Content); i += 2 {
		if k := raw.Content[i].Value; constraintKeys[k] {
			out = append(out, k+": "+raw.Content[i+1].Value)
		}
	}
	return out
}

func (l *lowerer) addEnums(d *schemaDecl, nodes []*yaml.Node, prefix string, strict bool) {
	used := map[string]bool{}
	for _, v := range nodes {
		var val any
		if err := v.Decode(&val); err != nil {
			if strict {
				l.diags = append(l.diags, diagnostic{CLI_OPENAPI_INVALID, severityError, err.Error(), "", sourcePos{d.Pos.File, v.Line, v.Column}})
			}
			continue
		}
		raw, err := jsonv2.Marshal(val)
		if strict && err != nil {
			l.diags = append(l.diags, diagnostic{CLI_OPENAPI_INVALID, severityError, err.Error(), "", d.Pos})
		}
		num, _ := literalInfo(val)
		gn := goName(fmt.Sprint(val))
		if prefix != "" {
			gn = uniqueName(used, prefix+gn)
		}
		d.EnumValues = append(d.EnumValues, enumMember{gn, num, raw})
	}
}

func (l *lowerer) fillProxy(d *schemaDecl, p *base.SchemaProxy, name, file string) {
	s, err := p.BuildSchema()
	if err != nil || s == nil {
		if err == nil {
			err = fmt.Errorf("unresolved schema %q", p.GetReference())
		}
		l.diags = append(l.diags, diagnostic{CLI_OPENAPI_INVALID, severityError, err.Error(), "", d.Pos})
		return
	}
	if s.GoLow() != nil {
		if d.Pos.Line == 0 {
			d.Pos = position(d.Pos.File, s.GoLow().RootNode)
		}
		d.Constraints = extractConstraints(s.GoLow().RootNode)
	}
	d.Description = s.Description
	d.Nullable = d.Nullable || (s.Nullable != nil && *s.Nullable) || slices.Contains(s.Type, "null") || (s.Extensions != nil && s.Extensions.GetOrZero("x-nullable") != nil && s.Extensions.GetOrZero("x-nullable").Value == "true")
	members, mode := s.OneOf, "oneOf"
	if len(members) == 0 {
		members, mode = s.AnyOf, "anyOf"
	}
	if nonnull := slices.DeleteFunc(slices.Clone(members), isNullProxy); len(members) > 0 && len(nonnull) < len(members) && len(nonnull) == 1 {
		d.Alias, _ = l.lowerProxy(nonnull[0], name+"Value", file)
		d.Kind, d.Nullable = kindAlias, true
		return
	}
	types := slices.DeleteFunc(slices.Clone(s.Type), func(t string) bool { return t == "null" })
	fillKind := func(dst *schemaDecl, ts []string, n string) {
		closedObj := slices.Contains(ts, "object") && s.AdditionalProperties != nil && !s.AdditionalProperties.IsA() && !s.AdditionalProperties.B
		switch {
		case orderedmap.Len(s.Properties) > 0 || closedObj:
			l.fillObject(dst, s, n, file)
		case s.AdditionalProperties != nil && (s.AdditionalProperties.IsA() || s.AdditionalProperties.B):
			var ap *base.SchemaProxy
			if s.AdditionalProperties.IsA() {
				ap = s.AdditionalProperties.A
			}
			dst.Kind = kindMap
			dst.Element, _ = l.lowerProxy(ap, n+"Value", file)
		case slices.Contains(ts, "array") || (s.Items != nil && s.Items.IsA()) || len(s.PrefixItems) > 0:
			var it *base.SchemaProxy
			if s.Items != nil && s.Items.IsA() {
				it = s.Items.A
			}
			dst.Kind = kindArray
			dst.Element, _ = l.lowerProxy(it, n+"Item", file)
		case len(ts) == 0 && slices.Contains(s.Type, "null"):
			dst.Kind, dst.GoTypeHint = kindNull, "jsontext.Value"
		case len(ts) > 0:
			if dst.GoTypeHint, dst.Kind = scalarHint(ts, s.Format), kindScalar; dst.GoTypeHint == "jsontext.Value" {
				dst.Kind = kindUnknown
			}
		default:
			dst.Kind, dst.GoTypeHint = kindUnknown, "jsontext.Value"
		}
	}
	switch {
	case s.Const != nil:
		var val any
		if err := s.Const.Decode(&val); err != nil {
			l.diags = append(l.diags, diagnostic{CLI_OPENAPI_INVALID, severityError, err.Error(), "", sourcePos{d.Pos.File, s.Const.Line, s.Const.Column}})
		} else if _, err := jsonv2.Marshal(val); err != nil {
			l.diags = append(l.diags, diagnostic{CLI_OPENAPI_INVALID, severityError, err.Error(), "", d.Pos})
		}
		if s.Const.Tag == "!!null" {
			d.Nullable = true
		}
		_, d.GoTypeHint = literalInfo(val)
		d.Kind = kindLiteral
	case len(s.Enum) > 0:
		d.Kind, d.GoTypeHint = kindEnum, scalarHint(types, s.Format)
		l.addEnums(d, s.Enum, d.Name, true)
	case len(s.AllOf) > 0:
		d.Kind, d.StrictRequired, d.RequiredKeys = kindIntersection, l.cfg.StrictRequired, slices.Clone(s.Required)
		for i, m := range s.AllOf {
			sub, _ := l.lowerProxy(m, fmt.Sprintf("%sPart%d", name, i+1), file)
			d.Members = append(d.Members, intersectionMember{Schema: sub})
		}
		if orderedmap.Len(s.Properties) > 0 {
			own := l.newDecl(name+"Fields", file, "", d.Pos)
			l.fillObject(own, s, name+"Fields", file)
			d.Members = append(d.Members, intersectionMember{Schema: own})
		} else if s.AdditionalProperties != nil && s.AdditionalProperties.IsA() {
			own := l.newDecl(name+"Additional", file, "", d.Pos)
			own.Kind = kindMap
			own.Element, _ = l.lowerProxy(s.AdditionalProperties.A, name+"AdditionalValue", file)
			d.Members = append(d.Members, intersectionMember{Schema: own})
		}
	case len(members) > 0:
		d.Kind = kindUnion
		if s.Discriminator != nil && mode == "oneOf" {
			d.Kind, d.TagWireName = kindDiscriminatedUnion, s.Discriminator.PropertyName
		}
		for i, m := range members {
			sub, _ := l.lowerProxy(m, fmt.Sprintf("%sVariant%d", name, i+1), file)
			var vals []string
			if d.Kind == kindDiscriminatedUnion {
				if vals = discriminatorTags(s.Discriminator, m, sub.ComponentName); len(vals) == 0 && sub.ComponentName != "" {
					vals = []string{sub.ComponentName}
				}
			}
			d.Variants = append(d.Variants, unionVariant{vals, sub})
		}
	case len(types) > 1:
		d.Kind = kindUnion
		for _, t := range types {
			sub := l.newDecl(name+goName(t), file, "", d.Pos)
			fillKind(sub, []string{t}, name+goName(t))
			d.Variants = append(d.Variants, unionVariant{Schema: sub})
		}
	default:
		fillKind(d, types, name)
	}
}

func (l *lowerer) fillObject(d *schemaDecl, s *base.Schema, name, file string) {
	hasAP := s.AdditionalProperties != nil && s.AdditionalProperties.IsA()
	d.Kind, d.StrictRequired, d.RequiredKeys = kindObject, l.cfg.StrictRequired, slices.Clone(s.Required)
	used := map[string]bool{"AdditionalProperties": hasAP}
	for k, prop := range s.Properties.FromOldest() {
		sub, nullable := l.lowerProxy(prop, name+goName(k), file)
		f := objectField{GoName: uniqueName(used, goName(k)), WireName: k, Schema: sub, Required: slices.Contains(s.Required, k), Nullable: nullable}
		if b, err := prop.BuildSchema(); err == nil && b != nil {
			f.Description = b.Description
			if b.GoLow() != nil {
				f.Constraints = extractConstraints(b.GoLow().RootNode)
			}
		}
		d.Fields = append(d.Fields, f)
	}
	if hasAP {
		d.Additional, _ = l.lowerProxy(s.AdditionalProperties.A, name+"AdditionalValue", file)
	}
}

func discriminatorTags(disc *base.Discriminator, m *base.SchemaProxy, cname string) (vals []string) {
	for k, v := range disc.Mapping.FromOldest() {
		if canonicalRef(v) == canonicalRef(m.GetReference()) || v == cname {
			vals = append(vals, k)
		}
	}
	if len(vals) == 0 && m != nil {
		if s, err := m.BuildSchema(); err == nil && s != nil {
			if p := s.Properties.GetOrZero(disc.PropertyName); p != nil {
				if vs, err := p.BuildSchema(); err == nil && vs != nil && vs.Const != nil {
					var val any
					if vs.Const.Decode(&val) == nil {
						return []string{fmt.Sprint(val)}
					}
				}
			}
		}
	}
	return vals
}

func isNullProxy(p *base.SchemaProxy) bool {
	if p == nil {
		return false
	}
	s, err := p.BuildSchema()
	return err == nil && s != nil && len(s.Type) == 1 && s.Type[0] == "null"
}

var scalarMap = map[string]string{
	"string:date-time": "time.Time", "string:byte": "[]byte", "string:binary": "[]byte",
	"integer:int32": "int32", "number:float": "float32", "number:float32": "float32",
	"string": "string", "integer": "int64", "number": "float64", "boolean": "bool", "file": "[]byte",
}

func scalarHint(types []string, format string) string {
	if len(types) > 0 {
		if t := scalarMap[types[0]+":"+format]; t != "" {
			return t
		}
		if t := scalarMap[types[0]]; t != "" {
			return t
		}
	}
	return "jsontext.Value"
}

func literalInfo(v any) (bool, string) {
	switch v.(type) {
	case string:
		return false, "string"
	case bool:
		return false, "bool"
	case int, int64, uint64, float32, float64:
		return true, "float64"
	}
	return false, "jsontext.Value"
}

func jsonMedia(name string) bool {
	name, _, _ = strings.Cut(name, ";")
	return name == "application/json" || strings.HasSuffix(name, "+json")
}

func (l *lowerer) lowerV2(doc *v2.Swagger) {
	if doc.Definitions != nil {
		l.registerComponents(doc.Definitions.Definitions, "#/definitions/")
	}
	if doc.Paths == nil {
		return
	}
	for path, p := range doc.Paths.PathItems.FromOldest() {
		pathParams := l.v2Params(p.Parameters)
		for method, o := range p.GetOperations().FromOldest() {
			if method = strings.ToUpper(method); !l.selected(method, path, o.OperationId) {
				continue
			}
			consumes, produces := o.Consumes, o.Produces
			if len(consumes) == 0 {
				consumes = doc.Consumes
			}
			if len(produces) == 0 {
				produces = doc.Produces
			}
			if len(produces) == 0 {
				produces = []string{"application/json"}
			}
			pos := position(l.cfg.Input, o.GoLow().OperationId.KeyNode)
			if pos.Line == 0 {
				pos = position(l.cfg.Input, o.GoLow().Responses.KeyNode)
			}
			merged := mergeParams(pathParams, l.v2Params(o.Parameters))
			var bodyProxy *base.SchemaProxy
			var bodyDirect *schemaDecl
			var bodyMedia, bodyDesc string
			var bodyReq, fileForm bool
			var forms []rawParam
			for _, pr := range merged {
				if pr.in == "body" {
					bodyMedia, bodyProxy, bodyDesc, bodyReq = "application/json", pr.proxy, pr.desc, pr.required
					if len(consumes) > 0 {
						bodyMedia = consumes[0]
					}
				} else if pr.in == "formData" {
					forms, fileForm = append(forms, pr), fileForm || (pr.direct != nil && pr.direct.GoTypeHint == "[]byte")
				}
			}
			if len(forms) > 0 {
				bodyMedia = "application/x-www-form-urlencoded"
				if fileForm {
					bodyMedia = "multipart/form-data"
				}
				for _, c := range consumes {
					if c == "multipart/form-data" || c == "application/x-www-form-urlencoded" {
						bodyMedia = c
						break
					}
				}
				bodyDirect = &schemaDecl{Kind: kindObject}
				used := map[string]bool{}
				for _, ff := range forms {
					bodyReq = bodyReq || ff.required
					if ff.required {
						bodyDirect.RequiredKeys = append(bodyDirect.RequiredKeys, ff.name)
					}
					d := ff.direct
					if d == nil {
						d, _ = l.lowerProxy(ff.proxy, ff.name, "shared")
					}
					bodyDirect.Fields = append(bodyDirect.Fields, objectField{GoName: uniqueName(used, goName(ff.name)), WireName: ff.name, Schema: d, Required: ff.required, Nullable: d.Nullable, Description: ff.desc})
				}
			}
			var resps []respEntry
			if o.Responses != nil {
				addR := func(st string, r *v2.Response) {
					if r == nil {
						return
					}
					if r.Schema == nil {
						resps = append(resps, respEntry{status: st})
						return
					}
					for _, t := range produces {
						resps = append(resps, respEntry{status: st, media: t, proxy: r.Schema})
					}
				}
				for st, r := range o.Responses.Codes.FromOldest() {
					addR(st, r)
				}
				addR("default", o.Responses.Default)
			}
			l.lowerOp(path, method, o.OperationId, o.Description, o.Tags, pos, slices.DeleteFunc(merged, func(pr rawParam) bool { return pr.in == "body" || pr.in == "formData" }), bodyMedia, bodyDesc, bodyReq, bodyProxy, bodyDirect, resps)
		}
	}
}

func (l *lowerer) v2Params(ps []*v2.Parameter) []rawParam {
	styles := map[string]struct {
		s string
		e bool
	}{"multi": {"form", true}, "ssv": {"spaceDelimited", false}, "pipes": {"pipeDelimited", false}, "tsv": {"tabDelimited", false}}
	out := make([]rawParam, len(ps))
	for i, p := range ps {
		var d *schemaDecl
		if p.Schema == nil {
			d = &schemaDecl{Kind: kindScalar, Description: p.Description, GoTypeHint: scalarHint([]string{p.Type}, p.Format), Nullable: p.Extensions != nil && p.Extensions.GetOrZero("x-nullable") != nil && p.Extensions.GetOrZero("x-nullable").Value == "true"}
			if p.Type == "array" {
				d.Kind, d.Element = kindArray, items2(p.Items)
			} else if d.GoTypeHint == "jsontext.Value" {
				d.Kind = kindUnknown
			}
			if l.addEnums(d, p.Enum, "", false); len(d.EnumValues) > 0 {
				d.Kind = kindEnum
			}
			for _, c := range []struct {
				k string
				v *int
			}{{"minimum", p.Minimum}, {"maximum", p.Maximum}, {"minLength", p.MinLength}, {"maxLength", p.MaxLength}} {
				if c.v != nil {
					d.Constraints = append(d.Constraints, fmt.Sprintf("%s: %d", c.k, *c.v))
				}
			}
			if p.Format != "" {
				d.Constraints = append(d.Constraints, "format: "+p.Format)
			}
			if p.Pattern != "" {
				d.Constraints = append(d.Constraints, "pattern: "+p.Pattern)
			}
		}
		style, explode := "", (*bool)(nil)
		if p.CollectionFormat != "" || p.Type == "array" {
			m, ok := styles[p.CollectionFormat]
			if !ok {
				m.s = "form"
			}
			style, explode = m.s, new(m.e)
			if (p.In == "path" || p.In == "header") && (p.CollectionFormat == "csv" || p.CollectionFormat == "") {
				style = "simple"
			}
		}
		out[i] = rawParam{p.Name, p.In, style, "", p.Description, p.Required != nil && *p.Required, explode, p.Schema, d, position(l.cfg.Input, p.GoLow().Name.KeyNode)}
	}
	return out
}

func items2(i *v2.Items) *schemaDecl {
	if i == nil {
		return nil
	}
	if i.Type == "array" {
		return &schemaDecl{Kind: kindArray, Element: items2(i.Items)}
	}
	return &schemaDecl{Kind: kindScalar, GoTypeHint: scalarHint([]string{i.Type}, i.Format)}
}

func (l *lowerer) lowerV3(doc *v3.Document) {
	if orderedmap.Len(doc.Webhooks) > 0 {
		l.warn(CLI_UNSUPPORTED_WEBHOOKS, "webhooks are not emitted", "webhooks", sourcePos{File: l.cfg.Input})
	}
	if doc.Components != nil {
		l.registerComponents(doc.Components.Schemas, "#/components/schemas/")
	}
	if doc.Paths == nil {
		return
	}
	for path, p := range doc.Paths.PathItems.FromOldest() {
		pathParams := l.v3Params(p.Parameters)
		for method, o := range p.GetOperations().FromOldest() {
			if method = strings.ToUpper(method); !l.selected(method, path, o.OperationId) {
				continue
			}
			var bodyProxy *base.SchemaProxy
			var bodyMedia, bodyDesc string
			var bodyReq bool
			if b := o.RequestBody; b != nil {
				bodyDesc, bodyReq = b.Description, b.Required != nil && *b.Required
				for name, mt := range b.Content.FromOldest() {
					if bodyMedia == "" || jsonMedia(name) {
						bodyMedia, bodyProxy = name, mt.Schema
						if jsonMedia(name) {
							break
						}
					}
				}
			}
			var resps []respEntry
			if o.Responses != nil {
				addR := func(st string, r *v3.Response) {
					if r == nil {
						return
					}
					if orderedmap.Len(r.Content) == 0 {
						resps = append(resps, respEntry{status: st})
						return
					}
					for name, mt := range r.Content.FromOldest() {
						resps = append(resps, respEntry{st, name, mt.Schema, mt.ItemSchema})
					}
				}
				for st, r := range o.Responses.Codes.FromOldest() {
					addR(st, r)
				}
				addR("default", o.Responses.Default)
			}
			l.lowerOp(path, method, o.OperationId, o.Description, o.Tags, l.sourcePos(o.GoLow().RootNode, o.GoLow().GetIndex()), mergeParams(pathParams, l.v3Params(o.Parameters)), bodyMedia, bodyDesc, bodyReq, bodyProxy, nil, resps)
		}
	}
}

func (l *lowerer) v3Params(ps []*v3.Parameter) []rawParam {
	out := make([]rawParam, len(ps))
	for i, p := range ps {
		px, media := p.Schema, ""
		for name, mt := range p.Content.FromOldest() {
			media, px = name, mt.Schema
			break
		}
		out[i] = rawParam{p.Name, p.In, p.Style, media, p.Description, p.Required != nil && *p.Required, p.Explode, px, nil, l.sourcePos(p.GoLow().RootNode, p.GoLow().GetIndex())}
	}
	return out
}

func mergeParams(path, op []rawParam) []rawParam {
	out := slices.Clone(path)
	for _, p := range op {
		if i := slices.IndexFunc(out, func(v rawParam) bool { return v.name == p.name && v.in == p.in }); i < 0 {
			out = append(out, p)
		} else {
			out[i] = p
		}
	}
	return out
}

func (l *lowerer) selected(method, path, opID string) bool {
	sel := method + " " + path
	match := func(list []string) bool {
		return slices.Contains(list, sel) || (opID != "" && slices.Contains(list, opID))
	}
	return (len(l.cfg.Include) == 0 || match(l.cfg.Include)) && !match(l.cfg.Exclude)
}

func (l *lowerer) lowerOp(path, method, opID, desc string, tags []string, pos sourcePos, params []rawParam, bodyMedia, bodyDesc string, bodyReq bool, bodyProxy *base.SchemaProxy, bodyDirect *schemaDecl, resps []respEntry) {
	group, baseName := "default", opID
	if len(tags) > 0 {
		group = kebabName(tags[0], "default")
	}
	if baseName == "" {
		baseName = method + " " + path
	}
	name := l.opName(baseName, group, pos)
	if (bodyProxy != nil || bodyDirect != nil || bodyMedia != "" || bodyDesc != "" || bodyReq) && (method == "GET" || method == "HEAD") {
		l.warn(CLI_GET_HEAD_BODY_IGNORED, "request body ignored for "+method, path, pos)
		bodyProxy, bodyDirect, bodyMedia = nil, nil, ""
	}
	tmpl, pathDiags := convertPath(path, pos)
	if l.diags = append(l.diags, pathDiags...); tmpl == "" && path != "" {
		return
	}
	if len(pathDiags) == 0 {
		params = slices.Clone(params)
		for seg := range strings.SplitSeq(path, "/") {
			if raw, ok := strings.CutPrefix(seg, "{"); ok {
				raw = strings.TrimSuffix(raw, "}")
				if !slices.ContainsFunc(params, func(p rawParam) bool { return p.in == "path" && p.name == raw }) {
					params = append(params, rawParam{name: raw, in: "path", style: "simple", required: true, direct: &schemaDecl{Kind: kindScalar, GoTypeHint: "string"}, pos: pos})
				}
			}
		}
	}
	op, usedProps := &operationDef{Name: name, Group: group, Method: method, PathTemplate: tmpl, Description: desc}, map[string]bool{}
	if bodyProxy != nil || bodyDirect != nil || bodyMedia != "" {
		usedProps["Body"] = true
	}
	var fields []objectField
	addField := func(goN, wire, loc, tagN, fdesc string, d *schemaDecl, nullable, req bool) {
		opt := ""
		if loc != "path" && !req {
			opt = ",omitzero"
		}
		fields = append(fields, objectField{GoName: goN, WireName: wire, BindingTag: loc + ":" + strconv.Quote(tagN+opt), Schema: d, Required: req, Nullable: loc != "path" && nullable, Description: fdesc})
	}
	for _, p := range params {
		shape, style, fb := shapeOfParam(p), p.style, false
		if style == "" && p.in == "query" {
			style = "form"
		} else if style == "" {
			style = "simple"
		}
		explode := style == "form"
		if p.explode != nil {
			explode = *p.explode
		}
		switch p.in {
		case "cookie":
			l.warn(CLI_UNSUPPORTED_COOKIE_PARAM, "cookie parameter omitted", p.in+" "+p.name, p.pos)
			continue
		case "querystring":
			l.warn(CLI_UNSUPPORTED_QUERYSTRING_PARAM, "querystring parameter omitted; use standard query parameters", p.in+" "+p.name, p.pos)
			continue
		case "header", "path", "query":
			if p.in == "header" && !validHeaderToken(p.name) {
				l.warn(CLI_OPENAPI_INVALID, "invalid header name: "+p.name, p.in+" "+p.name, p.pos)
				continue
			}
			if p.media != "" || shape == 2 || (p.in == "query" && (style != "form" || (shape == 1 && !explode))) || (p.in != "query" && style != "simple") || (p.in == "path" && shape != 0) {
				l.warn(CLI_UNSUPPORTED_PARAM_STYLE, "unsupported "+p.in+" style, content, or schema", p.in+" "+p.name, p.pos)
				if p.in != "path" {
					continue
				}
				fb = true
			}
		default:
			l.warn(CLI_OPENAPI_INVALID, "unsupported parameter location: "+p.in, p.in+" "+p.name, p.pos)
			continue
		}
		prop := uniqueName(usedProps, goName(p.name))
		var d *schemaDecl
		var nullable bool
		if !fb && p.direct != nil {
			d, nullable = p.direct, p.direct.Nullable
			d.Name, d.FileKey = uniqueName(l.names, goName(name+prop)), group
			if d.Kind == kindArray && d.Element != nil {
				d.Element.Name, d.Element.FileKey = uniqueName(l.names, goName(name+prop+"Item")), group
				l.bundle.Schemas = append(l.bundle.Schemas, d.Element)
			}
			l.bundle.Schemas = append(l.bundle.Schemas, d)
		} else if !fb {
			d, nullable = l.lowerProxy(p.proxy, name+prop, group)
		}
		if gt := d.goType(); d == nil || gt == "jsontext.Value" || gt == "[]byte" {
			if d != nil {
				l.warn(CLI_UNSUPPORTED_PARAM_STYLE, "unsupported "+p.in+" parameter type "+gt, p.in+" "+p.name, p.pos)
			}
			if p.in != "path" {
				continue
			}
			d = l.newDecl(name+prop, group, "", sourcePos{})
			d.Kind, d.GoTypeHint, nullable = kindScalar, "string", false
		}
		req, tagN := p.required, p.name
		if p.in == "path" {
			req, tagN = true, templateName(p.name)
		}
		addField(prop, p.name, p.in, tagN, p.desc, d, nullable, req)
	}
	if bodyProxy != nil || bodyDirect != nil || bodyMedia != "" {
		d, nullable := bodyDirect, false
		if d != nil {
			d.Name, d.FileKey = uniqueName(l.names, goName(name+"Body")), group
			l.bundle.Schemas = append(l.bundle.Schemas, d)
		} else {
			d, nullable = l.lowerProxy(bodyProxy, name+"Body", group)
		}
		media, _, _ := strings.Cut(bodyMedia, ";")
		mode := map[string]string{"application/x-www-form-urlencoded": "form", "multipart/form-data": "multipart", "text/plain": "raw", "application/octet-stream": "raw"}[strings.TrimSpace(strings.ToLower(media))]
		if mode == "" {
			mode = "json"
		}
		addField("Body", "Body", "body", mode, bodyDesc, d, nullable, bodyReq)
	}
	if len(fields) > 0 {
		decl := l.newDecl(name+"Input", group, "", sourcePos{})
		decl.Kind, decl.Fields = kindObject, fields
		op.InputSchema = decl
	}
	var okProxies, errProxies []*base.SchemaProxy
	var hasPlainText, hasOctetStream bool
	var bodySt, emptySt []string
	seenSt := map[string]bool{}
	addU := func(dst *[]*base.SchemaProxy, p *base.SchemaProxy) {
		if p != nil && !slices.ContainsFunc(*dst, func(v *base.SchemaProxy) bool {
			return v == p || (v.GetReference() != "" && v.GetReference() == p.GetReference())
		}) {
			*dst = append(*dst, p)
		}
	}
	for _, r := range resps {
		if strings.HasPrefix(r.status, "2") {
			if !seenSt[r.status] {
				seenSt[r.status] = true
				if r.media != "" {
					bodySt = append(bodySt, r.status)
				} else {
					emptySt = append(emptySt, r.status)
				}
			}
			mediaBase, _, _ := strings.Cut(r.media, ";")
			mediaBase = strings.TrimSpace(strings.ToLower(mediaBase))
			if mediaBase == "text/event-stream" {
				px := r.itemProxy
				if px == nil {
					px = r.proxy
				}
				op.SSEEvents = l.lowerSSE(px, name, group)
			} else if jsonMedia(r.media) {
				addU(&okProxies, r.proxy)
			} else if mediaBase == "text/plain" {
				hasPlainText = true
			} else if mediaBase == "application/octet-stream" {
				hasOctetStream = true
			}
		} else if l.cfg.ErrorStrategy == errorStrategyUnion && (r.status == "default" || strings.HasPrefix(r.status, "4") || strings.HasPrefix(r.status, "5")) && jsonMedia(r.media) {
			addU(&errProxies, r.proxy)
		}
	}
	lowerP := func(list []*base.SchemaProxy, suffix string) *schemaDecl {
		if len(list) == 0 {
			return nil
		}
		if len(list) == 1 {
			d, _ := l.lowerProxy(list[0], name+suffix, group)
			return d
		}
		d := l.newDecl(name+suffix, group, "", sourcePos{})
		d.Kind = kindUnion
		for i, p := range list {
			sub, _ := l.lowerProxy(p, fmt.Sprintf("%s%sVariant%d", name, suffix, i+1), group)
			d.Variants = append(d.Variants, unionVariant{Schema: sub})
		}
		return d
	}
	op.OutputSchema, op.ErrorSchema = lowerP(okProxies, "Output"), lowerP(errProxies, "Error")
	if op.OutputSchema == nil && len(op.SSEEvents) == 0 {
		if hasOctetStream {
			op.OutputSchema = &schemaDecl{Kind: kindScalar, GoTypeHint: "[]byte"}
		} else if hasPlainText {
			op.OutputSchema = &schemaDecl{Kind: kindScalar, GoTypeHint: "string"}
		}
	}
	l.bundle.Operations = append(l.bundle.Operations, op)
	if len(bodySt) > 0 && len(emptySt) > 0 {
		op.Mixed2xxNote = "body responses " + strings.Join(bodySt, ", ") + " coexist with empty responses " + strings.Join(emptySt, ", ")
		l.warn(CLI_MIXED_2XX_RESPONSE, op.Mixed2xxNote, path, pos)
		if l.cfg.Mixed2xxStrategy == mixed2xxSplit {
			empty := *op
			empty.Name, empty.OutputSchema, empty.SSEEvents = l.opName(name+"NoContent", group, pos), nil, nil
			l.bundle.Operations = append(l.bundle.Operations, &empty)
		} else {
			op.OutputSchema = nil
		}
	}
}

func (l *lowerer) lowerSSE(p *base.SchemaProxy, name, file string) []sseEvent {
	var s *base.Schema
	if p != nil {
		s, _ = p.BuildSchema()
	}
	if s == nil || len(s.OneOf) == 0 {
		sub, _ := l.lowerProxy(p, name+"MessageEvent", file)
		return []sseEvent{{"message", sub}}
	}
	var out []sseEvent
	for i, v := range s.OneOf {
		sub, _ := l.lowerProxy(v, name+fmt.Sprintf("Event%d", i+1), file)
		var events []string
		if s.Discriminator != nil {
			events = discriminatorTags(s.Discriminator, v, sub.ComponentName)
		}
		if len(events) == 0 {
			ev := sub.ComponentName
			if ev == "" {
				ev = fmt.Sprintf("message%d", i+1)
			}
			events = []string{ev}
		}
		if sub.ComponentName == "" {
			sub.Name = uniqueName(l.names, goName(name+goName(events[0])+"Event"))
		}
		for _, ev := range events {
			out = append(out, sseEvent{ev, sub})
		}
	}
	return out
}

func shapeOfParam(p rawParam) int {
	if p.direct != nil {
		if p.direct.Kind == kindArray && p.direct.Element != nil && p.direct.Element.Kind == kindScalar {
			return 1
		}
		if (p.direct.Kind == kindScalar || p.direct.Kind == kindEnum) && p.direct.GoTypeHint != "[]byte" {
			return 0
		}
		return 2
	}
	return shapeOfProxy(p.proxy, map[*base.Schema]bool{})
}

func shapeOfProxy(p *base.SchemaProxy, seen map[*base.Schema]bool) int {
	if p == nil {
		return 2
	}
	s, err := p.BuildSchema()
	if err != nil || s == nil || seen[s] {
		return 2
	}
	seen[s] = true
	if slices.Contains(s.Type, "object") || orderedmap.Len(s.Properties) > 0 || s.AdditionalProperties != nil || len(s.AllOf) > 0 || s.Format == "binary" || s.Format == "byte" {
		return 2
	}
	types := slices.DeleteFunc(slices.Clone(s.Type), func(t string) bool { return t == "null" })
	if len(types) > 1 {
		return 2
	}
	for _, members := range [][]*base.SchemaProxy{s.OneOf, s.AnyOf} {
		if len(members) > 0 {
			nonnull := slices.DeleteFunc(slices.Clone(members), isNullProxy)
			if len(nonnull) > 1 {
				return 2
			}
			if len(nonnull) == 1 {
				return shapeOfProxy(nonnull[0], seen)
			}
		}
	}
	if slices.Contains(types, "array") {
		if s.Items == nil || !s.Items.IsA() || shapeOfProxy(s.Items.A, seen) != 0 {
			return 2
		}
		return 1
	}
	if len(types) == 0 && len(s.Enum) == 0 && s.Const == nil {
		return 2
	}
	return 0
}

func words(s string) (out []string) {
	rs, start := []rune(s), -1
	for i, r := range rs {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			if start >= 0 {
				out, start = append(out, string(rs[start:i])), -1
			}
		} else if start < 0 {
			start = i
		} else if unicode.IsUpper(r) && (unicode.IsLower(rs[i-1]) || (unicode.IsUpper(rs[i-1]) && i+1 < len(rs) && unicode.IsLower(rs[i+1]))) {
			out, start = append(out, string(rs[start:i])), i
		}
	}
	if start >= 0 {
		out = append(out, string(rs[start:]))
	}
	return out
}

func camel(s string, exported bool) string {
	ws := words(s)
	if len(ws) == 0 {
		if exported {
			return "Value"
		}
		return "value"
	}
	var b strings.Builder
	for i, w := range ws {
		if up := strings.ToUpper(w); exported && slices.Contains([]string{"ID", "URL", "HTTP", "HTTPS", "API", "JSON", "XML", "UUID", "SSE"}, up) {
			b.WriteString(up)
		} else if !exported && i == 0 {
			b.WriteString(strings.ToLower(w))
		} else {
			r := []rune(strings.ToLower(w))
			r[0] = unicode.ToUpper(r[0])
			b.WriteString(string(r))
		}
	}
	name := b.String()
	if unicode.IsDigit([]rune(name)[0]) {
		if exported {
			return "N" + name
		}
		return "n" + name
	}
	return name
}

func goName(s string) string       { return camel(s, true) }
func templateName(s string) string { return camel(s, false) }
func kebabName(s, fallback string) string {
	if ws := words(s); len(ws) > 0 {
		return strings.ToLower(strings.Join(ws, "-"))
	}
	return fallback
}

func hasBadPathSegment(path string) bool {
	if strings.ContainsAny(path, "?#\\") || strings.Contains(path, "://") || strings.Contains(path, "//") ||
		strings.ContainsFunc(path, func(r rune) bool { return r <= 0x20 || r == 0x7f }) {
		return true
	}
	for seg := range strings.SplitSeq(path, "/") {
		if unesc, err := url.PathUnescape(seg); err == nil {
			seg = unesc
		}
		if seg == "." || seg == ".." || strings.Contains(seg, "/") || strings.Contains(seg, "\\") {
			return true
		}
	}
	return false
}

func convertPath(path string, pos sourcePos) (string, []diagnostic) {
	fail := func() (string, []diagnostic) {
		return "", []diagnostic{{CLI_UNSUPPORTED_PATH_TEMPLATE, severityWarning, "unsupported or ambiguous path template", path, pos}}
	}
	if hasBadPathSegment(path) {
		return fail()
	}
	var b strings.Builder
	names := map[string]string{}
	for i := 0; i < len(path); {
		if path[i] == '}' || path[i] == ':' {
			return fail()
		}
		if path[i] != '{' {
			b.WriteByte(path[i])
			i++
			continue
		}
		end := strings.IndexByte(path[i+1:], '}')
		if end < 0 {
			return fail()
		}
		end += i + 1
		raw := path[i+1 : end]
		if (i > 0 && path[i-1] != '/') || (end+1 < len(path) && path[end+1] != '/') || raw == "" ||
			strings.ContainsFunc(raw, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '-' }) {
			return fail()
		}
		name := templateName(raw)
		if prior, ok := names[name]; ok && prior != raw {
			return fail()
		}
		names[name] = raw
		b.WriteByte(':')
		b.WriteString(name)
		i = end + 1
	}
	return b.String(), nil
}

func validHeaderToken(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x20 || r >= 0x7f || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r)
	})
}

func isIndirectDecl(d *schemaDecl) bool {
	seen := map[*schemaDecl]bool{}
	for d != nil && !seen[d] {
		if seen[d] = true; d.Kind != kindAlias || d.Alias == nil {
			return d.Kind == kindArray || d.Kind == kindMap
		}
		d = d.Alias
	}
	return false
}

func (l *lowerer) analyzeCycles() {
	type edge struct {
		to   int
		kind uint8
		ptr  *bool
	}
	sorted := slices.Clone(l.bundle.Schemas)
	slices.SortFunc(sorted, func(a, b *schemaDecl) int { return strings.Compare(a.Name, b.Name) })
	n := len(sorted)
	idxOf, isObj, adj := make(map[*schemaDecl]int, n), make([]bool, n), make([][]edge, n)
	for i, d := range sorted {
		idxOf[d], isObj[i] = i, d.Kind == kindObject || d.Kind == kindIntersection
	}
	for u, d := range sorted {
		add := func(t *schemaDecl, k uint8, ptr *bool) {
			if to, ok := idxOf[t]; ok {
				if isIndirectDecl(t) {
					k = 1
				}
				adj[u] = append(adj[u], edge{to, k, ptr})
			}
		}
		for i := range d.Fields {
			f, k := &d.Fields[i], uint8(0)
			if !f.Required || f.Nullable {
				k = 1
			}
			add(f.Schema, k, &f.PointerPromoted)
		}
		add(d.Additional, 1, nil)
		for i := range d.Members {
			add(d.Members[i].Schema, 0, &d.Members[i].PointerPromoted)
		}
		add(d.Element, 1, nil)
		add(d.Alias, 2, nil)
		for _, v := range d.Variants {
			add(v.Schema, 1, nil)
		}
	}
	tarjan := func(accept func(int, edge) bool) ([]int, []bool) {
		idx, low, scc, act, cyc, next, sccID := make([]int, n), make([]int, n), make([]int, n), make([]bool, n), make([]bool, n), 0, 0
		var stack []int
		var visit func(int)
		visit = func(u int) {
			next++
			idx[u], low[u], act[u], stack = next, next, true, append(stack, u)
			for _, e := range adj[u] {
				if !accept(u, e) {
					continue
				}
				if idx[e.to] == 0 {
					visit(e.to)
					low[u] = min(low[u], low[e.to])
				} else if act[e.to] {
					low[u] = min(low[u], idx[e.to])
				}
			}
			if low[u] != idx[u] {
				return
			}
			sccID++
			var c []int
			for v := -1; v != u; {
				v = stack[len(stack)-1]
				stack, act[v], scc[v] = stack[:len(stack)-1], false, sccID
				c = append(c, v)
			}
			if len(c) > 1 || slices.ContainsFunc(adj[u], func(e edge) bool { return e.to == u && accept(u, e) }) {
				for _, v := range c {
					cyc[v] = true
				}
			}
		}
		for u := range n {
			if idx[u] == 0 {
				visit(u)
			}
		}
		return scc, cyc
	}
	nodeSCC, rec := tarjan(func(int, edge) bool { return true })
	_, nonObj := tarjan(func(f int, e edge) bool { return !isObj[f] && !isObj[e.to] && e.kind != 1 })
	for u := range n {
		for _, e := range adj[u] {
			if e.kind == 0 && rec[u] && nodeSCC[u] == nodeSCC[e.to] && !nonObj[u] && e.ptr != nil {
				*e.ptr = true
			}
		}
	}
	for _, d := range l.bundle.Schemas {
		u := idxOf[d]
		if d.Recursive = rec[u]; nonObj[u] {
			d.Kind, d.GoTypeHint, d.Alias, d.Fields, d.Members = kindUnknown, "jsontext.Value", nil, nil, nil
			l.warn(CLI_UNSUPPORTED_NON_OBJECT_CYCLE, "non-object alias cycle replaced with jsontext.Value", d.Name, d.Pos)
		}
	}
	seen, ordered := make([]bool, n), make([]*schemaDecl, 0, n)
	var visit func(int)
	visit = func(u int) {
		if seen[u] {
			return
		}
		seen[u] = true
		if !nonObj[u] {
			var deps []int
			for _, e := range adj[u] {
				if e.kind != 1 && (e.ptr == nil || !*e.ptr) {
					deps = append(deps, e.to)
				}
			}
			slices.Sort(deps)
			for _, dep := range deps {
				visit(dep)
			}
		}
		ordered = append(ordered, sorted[u])
	}
	for u := range n {
		visit(u)
	}
	l.bundle.Schemas = ordered
}
