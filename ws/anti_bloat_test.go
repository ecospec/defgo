package ws_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/defjs/defgo/ws"
)

func TestWebSocketLayout(t *testing.T) {
	if reflect.TypeFor[ws.WebSocketOp[int, string, string]]().Comparable() || reflect.TypeFor[ws.WebSocketOp0[string, string]]().Comparable() {
		t.Fatal("WebSocket descriptors must not be comparable")
	}
	if got, want := unsafe.Sizeof(ws.WebSocketOp0[string, string]{}), unsafe.Sizeof(uintptr(0)); got != want {
		t.Fatalf("WebSocketOp0 size = %d, want %d", got, want)
	}
}

func TestTwoHundredEndpointCompilation(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", fmt.Sprintf("module endpoints\n\ngo 1.27\n\nrequire github.com/defjs/defgo v0.0.0\nreplace github.com/defjs/defgo => %q\n", filepath.Dir(cwd)))
	runGo := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	var src strings.Builder
	src.WriteString("package main\nimport (\"fmt\"; \"reflect\"; \"github.com/defjs/defgo/ws\")\n")
	for i := range 200 {
		fmt.Fprintf(&src, "type In%d struct { Value int }; type InMsg%d struct { Value string }; type OutMsg%d struct { Reason string }\n", i, i, i)
	}
	src.WriteString("var endpoints = []any{\n")
	for i := range 200 {
		fmt.Fprintf(&src, "*ws.DefineWebSocket[In%d,InMsg%d,OutMsg%d](\"ws%d\",ws.Spec[In%d,InMsg%d,OutMsg%d]{Path: \"/ws%d\"}),\n", i, i, i, i, i, i, i, i)
		fmt.Fprintf(&src, "*ws.DefineWebSocket0[InMsg%d,OutMsg%d](\"ws0-%d\",ws.Spec0[InMsg%d,OutMsg%d]{Path: \"/ws0-%d\"}),\n", i, i, i, i, i, i)
	}
	src.WriteString("}\nfunc main(){ seen := map[reflect.Type]bool{}; for _, op := range endpoints { t := reflect.TypeOf(op); if t.Comparable() || seen[t] { panic(t.String()) }; seen[t] = true; fmt.Println(t) }; if len(seen) != 400 { panic(len(seen)) } }\n")
	write("main.go", src.String())
	binary := filepath.Join(dir, "endpoints")
	if out, err := runGo("build", "-o", binary, "."); err != nil {
		t.Fatalf("200 endpoint pairs failed to build: %v\n%s", err, out)
	}
	out, err := runGo("tool", "nm", binary)
	if err != nil {
		t.Fatalf("nm: %v\n%s", err, out)
	}
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "type:.eq.") && (strings.Contains(line, "ws.WebSocketOp[") || strings.Contains(line, "ws.WebSocketOp0[")) {
			t.Fatalf("WebSocket equality symbol generated: %s", line)
		}
	}
	if out, err := exec.CommandContext(t.Context(), binary).CombinedOutput(); err != nil {
		t.Fatalf("compiled descriptor checks: %v\n%s", err, out)
	}
	for _, tc := range []struct{ name, code, diagnostic string }{
		{"WebSocket equality", "_ = ws.WebSocketOp[A,B,C]{} == ws.WebSocketOp[A,B,C]{}", "cannot be compared"},
		{"WebSocket0 equality", "_ = ws.WebSocketOp0[B,C]{} == ws.WebSocketOp0[B,C]{}", "cannot be compared"},
		{"input conversion", "_ = ws.WebSocketOp[D,B,C](ws.WebSocketOp[A,B,C]{})", "cannot convert"},
		{"incoming conversion", "_ = ws.WebSocketOp[A,D,C](ws.WebSocketOp[A,B,C]{})", "cannot convert"},
		{"outgoing conversion", "_ = ws.WebSocketOp[A,B,D](ws.WebSocketOp[A,B,C]{})", "cannot convert"},
		{"WebSocket0 incoming conversion", "_ = ws.WebSocketOp0[D,C](ws.WebSocketOp0[B,C]{})", "cannot convert"},
		{"WebSocket0 outgoing conversion", "_ = ws.WebSocketOp0[B,D](ws.WebSocketOp0[B,C]{})", "cannot convert"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write("main.go", "package main\nimport \"github.com/defjs/defgo/ws\"\ntype A struct{}; type B struct{}; type C struct{}; type D struct{}\nfunc main(){"+tc.code+"}\n")
			out, err := runGo("build", "-o", binary, ".")
			if err == nil || !strings.Contains(out, tc.diagnostic) {
				t.Fatalf("expected %q compilation failure: %v\n%s", tc.diagnostic, err, out)
			}
		})
	}
}
