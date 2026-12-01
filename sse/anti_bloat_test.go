package sse_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/defjs/defgo/sse"
)

func TestEventStreamLayout(t *testing.T) {
	if reflect.TypeFor[sse.EventStreamOp[int, string, error]]().Comparable() || reflect.TypeFor[sse.EventStreamOp0[string, error]]().Comparable() {
		t.Fatal("SSE descriptors must not be comparable")
	}
	if got, want := unsafe.Sizeof(sse.EventStreamOp0[string, error]{}), unsafe.Sizeof(uintptr(0)); got != want {
		t.Fatalf("EventStreamOp0 size = %d, want %d", got, want)
	}
}

func TestTwoHundredEndpointCompilation(t *testing.T) {
	repoRoot, err := os.Getwd()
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
	write("go.mod", fmt.Sprintf("module endpoints\n\ngo 1.27\n\nrequire github.com/defjs/defgo v0.0.0\nreplace github.com/defjs/defgo => %q\n", filepath.Dir(repoRoot)))
	runGo := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	var src strings.Builder
	src.WriteString("package main\nimport (\"fmt\"; \"reflect\"; \"github.com/defjs/defgo/sse\")\n")
	for i := range 200 {
		fmt.Fprintf(&src, "type In%d struct { Value int }; type Out%d struct { Value string }; type Err%d struct { Reason string }\n", i, i, i)
	}
	src.WriteString("var endpoints = []any{\n")
	for i := range 200 {
		switch i % 4 {
		case 0:
			fmt.Fprintf(&src, "*sse.GET[In%d,Out%d,Err%d](\"get%d\",sse.QuerySpec[In%d,Out%d,Err%d]{Path: \"/get%d\"}),\n", i, i, i, i, i, i, i, i)
		case 1:
			fmt.Fprintf(&src, "*sse.POST[In%d,Out%d,Err%d](\"post%d\",sse.BodySpec[In%d,Out%d,Err%d]{Path: \"/post%d\"}),\n", i, i, i, i, i, i, i, i)
		case 2:
			fmt.Fprintf(&src, "*sse.GET0[Out%d,Err%d](\"get%d\",sse.QuerySpec0[Out%d,Err%d]{Path: \"/get%d\"}),\n", i, i, i, i, i, i)
		case 3:
			fmt.Fprintf(&src, "*sse.POST0[Out%d,Err%d](\"post%d\",sse.BodySpec0[Out%d,Err%d]{Path: \"/post%d\"}),\n", i, i, i, i, i, i)
		}
	}
	src.WriteString("}\nfunc main(){ seen := map[reflect.Type]bool{}; for _, op := range endpoints { t := reflect.TypeOf(op); if t.Comparable() || seen[t] { panic(t.String()) }; seen[t] = true; fmt.Println(t) }; if len(seen) != 200 { panic(len(seen)) } }\n")
	write("main.go", src.String())
	binary := filepath.Join(dir, "endpoints")
	if out, err := runGo("build", "-o", binary, "."); err != nil {
		t.Fatalf("200 endpoints failed to build: %v\n%s", err, out)
	}
	out, err := runGo("tool", "nm", binary)
	if err != nil {
		t.Fatalf("nm: %v\n%s", err, out)
	}
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "type:.eq.") && (strings.Contains(line, "sse.EventStreamOp[") || strings.Contains(line, "sse.EventStreamOp0[")) {
			t.Fatalf("SSE equality symbol generated: %s", line)
		}
	}
	if out, err := exec.CommandContext(t.Context(), binary).CombinedOutput(); err != nil {
		t.Fatalf("compiled descriptor checks: %v\n%s", err, out)
	}
	for _, tc := range []struct{ name, code, diagnostic string }{
		{"SSE equality", "_ = sse.EventStreamOp[A,B,C]{} == sse.EventStreamOp[A,B,C]{}", "cannot be compared"},
		{"SSE0 equality", "_ = sse.EventStreamOp0[B,C]{} == sse.EventStreamOp0[B,C]{}", "cannot be compared"},
		{"input conversion", "_ = sse.EventStreamOp[D,B,C](sse.EventStreamOp[A,B,C]{})", "cannot convert"},
		{"event conversion", "_ = sse.EventStreamOp[A,D,C](sse.EventStreamOp[A,B,C]{})", "cannot convert"},
		{"error conversion", "_ = sse.EventStreamOp[A,B,D](sse.EventStreamOp[A,B,C]{})", "cannot convert"},
		{"SSE0 event conversion", "_ = sse.EventStreamOp0[D,C](sse.EventStreamOp0[B,C]{})", "cannot convert"},
		{"SSE0 error conversion", "_ = sse.EventStreamOp0[B,D](sse.EventStreamOp0[B,C]{})", "cannot convert"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write("main.go", "package main\nimport \"github.com/defjs/defgo/sse\"\ntype A struct{}; type B struct{}; type C struct{}; type D struct{}\nfunc main(){"+tc.code+"}\n")
			out, err := runGo("build", "-o", binary, ".")
			if err == nil || !strings.Contains(out, tc.diagnostic) {
				t.Fatalf("expected %q compilation failure: %v\n%s", tc.diagnostic, err, out)
			}
		})
	}
}
