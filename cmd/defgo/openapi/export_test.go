package openapi

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/defjs/defgo/openapiexport"
	"github.com/pb33f/libopenapi"
	"github.com/pb33f/libopenapi/index"
)

func exportTestModule(t *testing.T, source string) string {
	t.Helper()
	t.Setenv("GOWORK", "off")
	t.Setenv("GOFLAGS", "")
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, data := range map[string]string{
		"go.mod":       fmt.Sprintf("module example.com/contracts\ngo 1.27\nrequire github.com/defjs/defgo v0.0.0\nreplace github.com/defjs/defgo => %q\n", root),
		"contracts.go": strings.ReplaceAll(source, "~", "`"),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const exportContracts = `package contracts
import (
 "github.com/defjs/defgo"
 "github.com/defjs/defgo/bind"
 "github.com/defjs/defgo/sse"
 "github.com/defjs/defgo/ws"
)
type Input struct { ID string ~path:"id"~ }
type Body struct { Body Payload ~body:"json"~ }
type Payload struct { Name string ~json:"name"~ }
type APIError struct { Message string ~json:"message"~ }
var ZGet = bind.GET[Input, Payload, APIError]("orders.get", "/orders/{id}")
var APost = *bind.POST[Body, Payload, APIError]("orders.create", "/orders")
var Update = bind.PATCH[Body, Payload, APIError]("orders.update", "/orders")
var Events = *bind.SSEPost[Body, Payload, APIError]("orders.events", "/events", sse.NewEventMux[Payload]())
var Socket = bind.WS[Input, Payload, Payload]("orders.socket", "/socket/{id}")
var Ping = *defgo.GET0[Payload, APIError]("ping", defgo.QuerySpec0[Payload, APIError]{Path:"/ping"})
var Upload = defgo.POST[defgo.StreamBody, defgo.NoBody, APIError]("upload", defgo.BodySpec[defgo.StreamBody, defgo.NoBody, APIError]{Path:"/upload"})
var Events0 = sse.GET0[Payload, APIError]("events0", sse.QuerySpec0[Payload, APIError]{Path:"/events0"})
var Socket0 = *ws.DefineWebSocket0[Payload, Payload]("socket0", ws.Spec0[Payload, Payload]{Path:"/socket0"})
type Unrelated struct{}
var NotOperation = Unrelated{}
var Ignored = 1
var hidden = defgo.GET0[Payload, APIError]("hidden", defgo.QuerySpec0[Payload, APIError]{Path:"/hidden"})
`

func TestExport(t *testing.T) {
	dir := exportTestModule(t, exportContracts)
	sums, err := os.ReadFile("../go.sum")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "go.sum"), sums, 0644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "nested", "openapi.json")
	result, err := Export(t.Context(), ExportConfig{Package: dir, Output: out, Title: "Shop \"API\"", Version: "2", Description: "Orders\nAPI", Servers: []string{"https://api.example.com", "https://backup.example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []ExportedOperation{}
	for i, name := range []string{"ZGet", "APost", "Update", "Events", "Socket", "Ping", "Upload", "Events0", "Socket0"} {
		want = append(want, ExportedOperation{VarName: name, PackagePath: "example.com/contracts", Kind: []string{"Request", "Request", "Request", "SSE", "WS", "Request0", "Request", "SSE0", "WS0"}[i]})
	}
	if !reflect.DeepEqual(result.Operations, want) {
		t.Fatalf("operations: %+v", result.Operations)
	}
	disk, err := os.ReadFile(out)
	if err != nil || result.Output != out || !bytes.Equal(disk, result.JSON) || !bytes.HasSuffix(disk, []byte{'\n'}) {
		t.Fatalf("output: %s %v", disk, err)
	}
	var raw map[string]any
	if err := jsonv2.Unmarshal(disk, &raw); err != nil {
		t.Fatal(err)
	}
	if raw["openapi"] != openapiexport.OpenAPIVersion {
		t.Fatal(raw)
	}
	info := raw["info"].(map[string]any)
	if info["title"] != "Shop \"API\"" || info["version"] != "2" || info["description"] != "Orders\nAPI" {
		t.Fatal(info)
	}
	servers := raw["servers"].([]any)
	if len(servers) != 2 || servers[1].(map[string]any)["url"] != "https://backup.example.com" {
		t.Fatal(servers)
	}
	paths := raw["paths"].(map[string]any)
	for path, method := range map[string]string{"/orders/{id}": "get", "/orders": "patch", "/events": "post", "/socket/{id}": "get", "/ping": "get", "/upload": "post"} {
		if paths[path].(map[string]any)[method] == nil {
			t.Fatalf("missing %s %s", method, path)
		}
	}
	socket := paths["/socket/{id}"].(map[string]any)["get"].(map[string]any)
	if socket[openapiexport.WSExtensionKey] == nil {
		t.Fatal(socket)
	}
	for _, fragment := range []string{"text/event-stream", "application/octet-stream", "APIError"} {
		if !bytes.Contains(disk, []byte(fragment)) {
			t.Fatalf("missing %s", fragment)
		}
	}
	doc, err := libopenapi.NewDocument(disk)
	if err != nil {
		t.Fatal(err)
	}
	defer doc.Release()
	model, err := doc.BuildV3Model()
	if err != nil || model == nil {
		t.Fatalf("model: %v", err)
	}
}

func TestExportGoListErrors(t *testing.T) {
	for _, tc := range []struct {
		name, dir string
		args      []string
		want      string
	}{
		{"invalid JSON", t.TempDir(), []string{"version"}, "decode go [version]"},
		{"failed command", t.TempDir(), []string{"defgo-invalid-command"}, "unknown command"},
		{"missing directory", filepath.Join(t.TempDir(), "missing"), []string{"version"}, "no such file or directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := exportGoList[exportPackage](t.Context(), tc.dir, tc.args...); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
	if _, err := Export(t.Context(), ExportConfig{Dir: filepath.Join(t.TempDir(), "missing"), Package: "."}); err == nil {
		t.Fatal("accepted missing package directory")
	}
}

func TestExportRequiresLocalExporter(t *testing.T) {
	dir := exportTestModule(t, `package defgo
type Request0[O, E any] struct{}
var Operation = Request0[int, int]{}
`)
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module github.com/defjs/defgo\ngo 1.27\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := Export(t.Context(), ExportConfig{Package: dir}); err == nil || !strings.Contains(err.Error(), "cannot locate local github.com/defjs/defgo/openapiexport") {
		t.Fatalf("missing exporter: %v", err)
	}
}

func TestExportErrors(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		cfg  ExportConfig
		want string
	}{
		{"nil", nil, ExportConfig{}, "nil context"},
		{"canceled", canceled, ExportConfig{}, "context canceled"},
		{"missing", t.Context(), ExportConfig{}, "package is required"},
		{"empty", t.Context(), ExportConfig{Packages: []string{".", ""}}, "must not be empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Export(tc.ctx, tc.cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error: %v", err)
			}
		})
	}
	for _, tc := range []struct{ name, source, want string }{
		{"compile", "package contracts\nvar Broken = nonexistent", "package example.com/contracts"},
		{"main", "package main\nfunc main() {}", "cannot export package main"},
		{"empty", "package contracts\nvar Number = 1", "no exported defgo operations found"},
		{"driver", exportContracts + "\nvar Duplicate = ZGet\n", "duplicate GET"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := exportTestModule(t, tc.source)
			if _, err := Export(t.Context(), ExportConfig{Package: dir}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error: %v", err)
			}
		})
	}
	t.Run("no targets", func(t *testing.T) {
		dir := exportTestModule(t, "package contracts")
		if err := os.Mkdir(filepath.Join(dir, "absent"), 0755); err != nil {
			t.Fatal(err)
		}
		if _, err := Export(t.Context(), ExportConfig{Dir: dir, Package: "./absent/..."}); err == nil || !strings.Contains(err.Error(), "no target packages") {
			t.Fatal(err)
		}
	})
	t.Run("output", func(t *testing.T) {
		dir := exportTestModule(t, exportContracts)
		blocked := filepath.Join(dir, "blocked")
		if err := os.WriteFile(blocked, nil, 0644); err != nil {
			t.Fatal(err)
		}
		for _, out := range []string{filepath.Join(blocked, "api.json"), dir} {
			if _, err := Export(t.Context(), ExportConfig{Package: dir, Output: out}); err == nil {
				t.Fatal("accepted unwritable output", out)
			}
		}
	})
}

func TestExportPackages(t *testing.T) {
	dir := exportTestModule(t, exportContracts)
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "sub.go"), []byte(`package sub
import "github.com/defjs/defgo"
var Other = defgo.GET0[defgo.NoBody, defgo.NoBody]("other", defgo.QuerySpec0[defgo.NoBody, defgo.NoBody]{Path:"/other"})
`), 0644); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.Mkdir(empty, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(empty, "empty.go"), []byte("package empty\nvar Number = 1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "go.sum"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	for _, patterns := range [][]string{{".", "./empty", "./sub"}, {"./..."}} {
		result, err := Export(t.Context(), ExportConfig{Dir: dir, Package: "ignored", Packages: patterns})
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Operations) != 10 || result.Operations[9].PackagePath != "example.com/contracts/sub" {
			t.Fatal(result.Operations)
		}
		if !bytes.Contains(result.JSON, []byte(`"title": "contracts"`)) || !bytes.Contains(result.JSON, []byte(`"version": "0.1.0"`)) {
			t.Fatal(string(result.JSON))
		}
	}
}

func TestExportValidation(t *testing.T) {
	circular := &index.ResolvingError{CircularReference: &index.CircularReferenceResult{}}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, true}, {circular, true}, {fmt.Errorf("wrapped: %w", circular), true},
		{errors.Join(circular, errors.New("missing reference")), false},
		{&index.ResolvingError{}, false}, {errors.Join(circular, circular), true},
	} {
		if got := exportOnlyCircular(tc.err); got != tc.want {
			t.Fatalf("%v = %v", tc.err, got)
		}
	}
	for _, data := range []string{"garbage", `{"openapi":"3.0.3","info":{"title":"T","version":"1"},"paths":{}}`, `{"openapi":"3.1.0","info":{"title":"T","version":"1"},"paths":{"/":{"get":{"responses":{"200":{"$ref":"#/components/responses/Missing"}}}}}}`} {
		if err := validateExport([]byte(data)); err == nil {
			t.Fatal("accepted", data)
		}
	}
}
