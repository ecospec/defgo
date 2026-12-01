// Package emitter builds a single SDK package as formatted Go AST files.
package emitter

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"strings"

	"github.com/defjs/defgo/cmd/defgo/internal/ir"
	"github.com/defjs/defgo/cmd/defgo/internal/params"
)

type GeneratedFile struct {
	Name    string
	Content []byte
}
type Options struct{ Package string }
type source struct {
	declarations []ast.Decl
	fset         *token.FileSet
	err          error
}

// add parses method bodies into AST nodes; type and field declarations are built directly.
func (s *source) add(code string) error {
	f, err := parser.ParseFile(s.fset, "", "package generated\n"+code, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("emitter: %w\n%s", err, code)
	}
	s.declarations = append(s.declarations, f.Decls...)
	return nil
}
func (s *source) typeDecl(name string, typ ast.Expr, description string, constraints []string, alias bool) {
	var b bytes.Buffer
	writeDoc := func(d *ast.CommentGroup) {
		if d != nil {
			for _, line := range d.List {
				fmt.Fprintln(&b, line.Text)
			}
		}
	}
	writeDoc(doc(description, constraints))
	fmt.Fprintf(&b, "type %s ", name)
	if alias {
		b.WriteString("= ")
	}
	if st, ok := typ.(*ast.StructType); ok {
		b.WriteString("struct {\n")
		for _, field := range st.Fields.List {
			writeDoc(field.Doc)
			for i, n := range field.Names {
				if i > 0 {
					b.WriteString(",")
				}
				b.WriteString(n.Name + " ")
			}
			if err := format.Node(&b, token.NewFileSet(), field.Type); err != nil {
				s.err = err
				return
			}
			if field.Tag != nil {
				b.WriteByte(' ')
				b.WriteString(field.Tag.Value)
			}
			b.WriteByte('\n')
		}
		b.WriteString("}")
	} else {
		if err := format.Node(&b, token.NewFileSet(), typ); err != nil {
			s.err = err
			return
		}
	}
	if err := s.add(b.String()); err != nil {
		s.err = err
	}
}

func doc(description string, constraints []string) *ast.CommentGroup {
	if len(constraints) > 0 {
		description += "\nRemarks: OpenAPI constraints: " + strings.Join(constraints, "; ")
	}
	var lines []*ast.Comment
	for line := range strings.SplitSeq(description, "\n") {
		if line != "" {
			lines = append(lines, &ast.Comment{Text: "// " + line})
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return &ast.CommentGroup{List: lines}
}

func expr(s string) ast.Expr {
	e, err := parser.ParseExpr(s)
	if err != nil {
		panic(err)
	}
	return e
}
func quote(s string) string { return strconv.Quote(s) }

var imports = map[string]string{
	"bytes": "bytes", "fmt": "fmt", "strings": "strings", "strconv": "strconv", "reflect": "reflect", "url": "net/url", "http": "net/http", "multipart": "mime/multipart", "time": "time", "jsonv2": "encoding/json/v2", "jsontext": "encoding/json/jsontext", "defgo": "github.com/defjs/defgo", "sse": "github.com/defjs/defgo/sse",
}

func (s *source) format(pkg string) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	f := &ast.File{Name: ast.NewIdent(pkg), Decls: s.declarations}
	used := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if e, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := e.X.(*ast.Ident); ok && imports[id.Name] != "" {
				used[id.Name] = true
			}
		}
		return true
	})
	keys := []string{}
	for k := range used {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if len(keys) > 0 {
		d := &ast.GenDecl{Tok: token.IMPORT, Lparen: 1}
		for _, k := range keys {
			spec := &ast.ImportSpec{Path: &ast.BasicLit{Kind: token.STRING, Value: quote(imports[k])}}
			if k == "jsonv2" {
				spec.Name = ast.NewIdent(k)
			}
			d.Specs = append(d.Specs, spec)
		}
		f.Decls = append([]ast.Decl{d}, f.Decls...)
	}
	// Reparse after printing to give independently assembled declarations one position space.
	var b bytes.Buffer
	if err := format.Node(&b, s.fset, f); err != nil {
		return nil, err
	}
	return format.Source(b.Bytes())
}

func Emit(bundle *ir.Bundle, opts Options) ([]GeneratedFile, error) {
	if bundle == nil {
		return nil, fmt.Errorf("nil bundle")
	}
	if !token.IsIdentifier(opts.Package) || token.Lookup(opts.Package).IsKeyword() || opts.Package == "_" {
		return nil, fmt.Errorf("invalid package name %q", opts.Package)
	}
	files := map[string]*source{}
	file := func(name string) *source {
		if files[name] == nil {
			files[name] = &source{fset: token.NewFileSet()}
		}
		return files[name]
	}
	used := map[string]bool{}
	for _, d := range bundle.Schemas {
		if used[d.Name] {
			return nil, fmt.Errorf("duplicate declaration %s", d.Name)
		}
		used[d.Name] = true
	}
	for _, op := range bundle.Operations {
		if used[op.Name] {
			return nil, fmt.Errorf("duplicate declaration %s", op.Name)
		}
		used[op.Name] = true
	}
	e := emission{used: used}
	for _, d := range bundle.Schemas {
		group := params.KebabName(d.FileKey, "shared")
		if err := e.schema(file("schema_"+group+"_gen.go"), d); err != nil {
			return nil, err
		}
	}
	helpers := []params.HelperID{}
	for _, h := range bundle.UtilClosure {
		helpers = append(helpers, h.ID)
	}
	for _, op := range bundle.Operations {
		hs, err := e.operation(file("request_"+params.KebabName(op.Group, "default")+"_gen.go"), op)
		if err != nil {
			return nil, err
		}
		helpers = append(helpers, hs...)
	}
	if len(helpers) > 0 {
		if err := emitHelpers(file("util_gen.go"), params.ResolveHelperClosure(helpers)); err != nil {
			return nil, err
		}
	}
	names := []string{}
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]GeneratedFile, 0, len(names))
	for _, name := range names {
		data, err := files[name].format(opts.Package)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		out = append(out, GeneratedFile{Name: name, Content: data})
	}
	return out, nil
}

type emission struct{ used map[string]bool }

func (e *emission) unique(base string) string {
	n := base
	for i := 2; e.used[n]; i++ {
		n = fmt.Sprintf("%s%d", base, i)
	}
	e.used[n] = true
	return n
}
