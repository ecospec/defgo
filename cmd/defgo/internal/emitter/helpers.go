package emitter

import (
	_ "embed"
	"fmt"
	"go/ast"
	"go/parser"

	"github.com/defjs/defgo/cmd/defgo/internal/params"
)

//go:embed helpers.txt
var helperSource string

func emitHelpers(s *source, closure []params.UtilHelperSpec) error {
	f, err := parser.ParseFile(s.fset, "util", helperSource, 0)
	if err != nil {
		return err
	}
	functions := map[string]*ast.FuncDecl{}
	for _, d := range f.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok {
			functions[fn.Name.Name] = fn
		}
	}
	for _, h := range closure {
		fn := functions[string(h.ID)]
		if fn == nil {
			return fmt.Errorf("missing helper %s", h.ID)
		}
		s.declarations = append(s.declarations, fn)
	}
	return nil
}
