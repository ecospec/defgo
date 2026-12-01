package openapi

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/defjs/defgo/openapiexport"
	"github.com/pb33f/libopenapi"
	"github.com/pb33f/libopenapi/index"
)

type ExportConfig struct {
	Package     string
	Packages    []string
	Dir         string
	Output      string
	Title       string
	Version     string
	Description string
	Servers     []string
}
type ExportedOperation struct {
	VarName     string
	PackagePath string
	Kind        string
}
type ExportResult struct {
	JSON       []byte
	Output     string
	Operations []ExportedOperation
}

type exportPackage struct {
	ImportPath, Name, Dir, Export string
	GoFiles                       []string
	DepOnly, Incomplete           bool
	Error                         *struct{ Err string }
}
type exportModule struct {
	Path, Version, Dir, GoMod string
	Main                      bool
	Replace                   *exportModule
}

// Export loads compiled package types, then evaluates operations in an isolated driver.
// Package initialization runs in that subprocess, just as it does with go run.
func Export(ctx context.Context, cfg ExportConfig) (*ExportResult, error) {
	if ctx == nil {
		return nil, fmt.Errorf("nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	patterns := cfg.Packages
	if len(patterns) == 0 && cfg.Package != "" {
		patterns = []string{cfg.Package}
	}
	if len(patterns) == 0 {
		return nil, fmt.Errorf("package is required")
	}
	for _, pattern := range patterns {
		if pattern == "" {
			return nil, fmt.Errorf("package pattern must not be empty")
		}
	}
	workDir := cmp.Or(cfg.Dir, ".")
	if cfg.Dir == "" && len(patterns) == 1 {
		if info, err := os.Stat(patterns[0]); err == nil && info.IsDir() {
			workDir, patterns = patterns[0], []string{"."}
		}
	}
	packages, err := exportGoList[exportPackage](ctx, workDir, append([]string{"list", "-e", "-deps", "-export", "-json"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	exportFiles := map[string]string{}
	var targets []exportPackage
	for _, pkg := range packages {
		exportFiles[pkg.ImportPath] = pkg.Export
		if pkg.DepOnly {
			continue
		}
		if pkg.Error != nil {
			return nil, fmt.Errorf("package %s: %s", pkg.ImportPath, pkg.Error.Err)
		}
		if pkg.Incomplete {
			return nil, fmt.Errorf("package %s is incomplete", pkg.ImportPath)
		}
		if pkg.Name == "main" {
			return nil, fmt.Errorf("cannot export package main: operations must live in an importable package")
		}
		targets = append(targets, pkg)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("no target packages found")
	}
	modules, err := exportGoList[exportModule](ctx, workDir, "list", "-m", "-json", "all")
	if err != nil {
		return nil, err
	}

	fset := token.NewFileSet()
	imp := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		file := exportFiles[path]
		if file == "" {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file)
	})
	result := &ExportResult{Output: cfg.Output}
	var imports, calls strings.Builder
	for i, pkg := range targets {
		tpkg, err := imp.Import(pkg.ImportPath)
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", pkg.ImportPath, err)
		}
		alias := fmt.Sprintf("pkg%d", i)
		count := len(result.Operations)
		for _, filename := range pkg.GoFiles {
			file, err := parser.ParseFile(fset, filepath.Join(pkg.Dir, filename), nil, 0)
			if err != nil {
				return nil, err
			}
			for _, decl := range file.Decls {
				vars, ok := decl.(*ast.GenDecl)
				if !ok || vars.Tok != token.VAR {
					continue
				}
				for _, spec := range vars.Specs {
					for _, name := range spec.(*ast.ValueSpec).Names {
						if !name.IsExported() {
							continue
						}
						obj, ok := tpkg.Scope().Lookup(name.Name).(*types.Var)
						if !ok {
							continue
						}
						typ := types.Unalias(obj.Type())
						ptr, isPtr := typ.(*types.Pointer)
						if isPtr {
							typ = types.Unalias(ptr.Elem())
						}
						named, ok := typ.(*types.Named)
						if !ok || named.Obj() == nil || named.Obj().Pkg() == nil {
							continue
						}
						kind := ""
						switch named.Obj().Pkg().Path() + "." + named.Obj().Name() {
						case "github.com/defjs/defgo.Request":
							kind = "Request"
						case "github.com/defjs/defgo.Request0":
							kind = "Request0"
						case "github.com/defjs/defgo/sse.EventStreamOp":
							kind = "SSE"
						case "github.com/defjs/defgo/sse.EventStreamOp0":
							kind = "SSE0"
						case "github.com/defjs/defgo/ws.WebSocketOp":
							kind = "WS"
						case "github.com/defjs/defgo/ws.WebSocketOp0":
							kind = "WS0"
						}
						if kind == "" {
							continue
						}
						expr := alias + "." + name.Name
						if !isPtr {
							expr = "&" + expr
						}
						fmt.Fprintf(&calls, "if err := openapiexport.Add%s(doc, %s); err != nil { return fmt.Errorf(%q, err) }\n", kind, expr, pkg.ImportPath+"."+name.Name+": %w")
						result.Operations = append(result.Operations, ExportedOperation{VarName: name.Name, PackagePath: pkg.ImportPath, Kind: kind})
					}
				}
			}
		}
		if count == len(result.Operations) {
			alias = "_"
		}
		fmt.Fprintf(&imports, "%s %q\n", alias, pkg.ImportPath)
	}
	if len(result.Operations) == 0 {
		return nil, fmt.Errorf("no exported defgo operations found")
	}

	const defgoPath = "github.com/defjs/defgo"
	defgoDir := ""
	var mod strings.Builder
	mod.WriteString("module defgoexportdriver\n\ngo 1.27\n")
	for _, module := range modules {
		dir := module.Dir
		if module.Replace != nil {
			dir = module.Replace.Dir
		}
		if module.Path == defgoPath {
			info, err := os.Stat(filepath.Join(dir, "openapiexport", "export.go"))
			if dir == "" || err != nil || info.IsDir() {
				return nil, fmt.Errorf("cannot locate local %s/openapiexport; replace %s with a checkout containing openapiexport", defgoPath, defgoPath)
			}
			defgoDir = dir
		}
		fmt.Fprintf(&mod, "require %s %s\n", strconv.Quote(module.Path), cmp.Or(module.Version, "v0.0.0"))
		if module.Main || module.Replace != nil || module.Path == defgoPath {
			if dir == "" {
				return nil, fmt.Errorf("module %s has no local directory", module.Path)
			}
			fmt.Fprintf(&mod, "replace %s => %s\n", strconv.Quote(module.Path), strconv.Quote(dir))
		}
	}
	if defgoDir == "" {
		return nil, fmt.Errorf("cannot locate local %s module containing openapiexport", defgoPath)
	}
	tmpDir, err := os.MkdirTemp("", "defgo-openapi-export-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	if err := os.WriteFile(filepath.Join(tmpDir, "go.mod"), []byte(mod.String()), 0644); err != nil {
		return nil, err
	}
	var sums bytes.Buffer
	for _, module := range modules {
		if !module.Main || module.GoMod == "" {
			continue
		}
		sum, err := os.ReadFile(filepath.Join(filepath.Dir(module.GoMod), "go.sum"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		sums.Write(sum)
		if len(sum) > 0 {
			sums.WriteByte('\n')
		}
	}
	if sums.Len() > 0 {
		if err := os.WriteFile(filepath.Join(tmpDir, "go.sum"), sums.Bytes(), 0644); err != nil {
			return nil, err
		}
	}
	var source strings.Builder
	fmt.Fprintf(&source, "package main\nimport (\"fmt\"; \"os\"; \"github.com/defjs/defgo/openapiexport\"\n%s)\nfunc export() error {\ndoc := openapiexport.NewDocument(%q, %q", imports.String(), cmp.Or(cfg.Title, targets[0].Name, "defgo API"), cmp.Or(cfg.Version, "0.1.0"))
	if cfg.Description != "" {
		fmt.Fprintf(&source, ", openapiexport.WithDescription(%q)", cfg.Description)
	}
	for _, server := range cfg.Servers {
		fmt.Fprintf(&source, ", openapiexport.WithServer(%q)", server)
	}
	fmt.Fprintf(&source, ")\n%s\ndata, err := doc.JSON(); if err != nil { return err }; _, err = os.Stdout.Write(data); return err\n}\nfunc main() { if err := export(); err != nil { fmt.Fprintln(os.Stderr, err); os.Exit(1) } }\n", calls.String())
	if err := os.WriteFile(filepath.Join(tmpDir, "main.go"), []byte(source.String()), 0644); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "go", "run", "-mod=mod", ".")
	cmd.Dir = tmpDir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("export driver: %w: %s", err, stderr.String())
	}
	if !bytes.HasSuffix(data, []byte{'\n'}) {
		data = append(data, '\n')
	}
	if err := validateExport(data); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Output != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.Output), 0755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(cfg.Output, data, 0644); err != nil {
			return nil, err
		}
	}
	result.JSON = data
	return result, nil
}

func exportGoList[T any](ctx context.Context, dir string, args ...string) ([]T, error) {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	decoder := jsontext.NewDecoder(stdout)
	var values []T
	for {
		var value T
		err := jsonv2.UnmarshalDecode(decoder, &value)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return nil, fmt.Errorf("decode go %v: %w", args, err)
		}
		values = append(values, value)
	}
	if err := cmd.Wait(); err != nil {
		return nil, fmt.Errorf("go %v: %w: %s", args, err, stderr.String())
	}
	return values, nil
}

func validateExport(data []byte) error {
	doc, err := libopenapi.NewDocument(data)
	if err != nil {
		return fmt.Errorf("invalid exported OpenAPI: %w", err)
	}
	defer doc.Release()
	model, err := doc.BuildV3Model()
	if model == nil || !exportOnlyCircular(err) {
		return fmt.Errorf("invalid exported OpenAPI model: %v", err)
	}
	if model.Model.Version != openapiexport.OpenAPIVersion {
		return fmt.Errorf("unexpected exported OpenAPI version %q", model.Model.Version)
	}
	return nil
}

// Check every leaf so a circular notice cannot hide an unrelated resolution error.
func exportOnlyCircular(err error) bool {
	if err == nil {
		return true
	}
	if e, ok := err.(*index.ResolvingError); ok {
		return e.CircularReference != nil
	}
	if e, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range e.Unwrap() {
			if !exportOnlyCircular(child) {
				return false
			}
		}
		return true
	}
	if e, ok := err.(interface{ Unwrap() error }); ok {
		return exportOnlyCircular(e.Unwrap())
	}
	return false
}
