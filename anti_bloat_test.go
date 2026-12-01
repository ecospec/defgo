package defgo

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

func TestRequestLayout(t *testing.T) {
	if reflect.TypeFor[Request[int, string, error]]().Comparable() || reflect.TypeFor[Request0[string, error]]().Comparable() {
		t.Fatal("request descriptors must not be comparable")
	}
	if got, want := unsafe.Sizeof(Request0[string, error]{}), unsafe.Sizeof(uintptr(0)); got != want {
		t.Fatalf("Request0 size = %d, want %d", got, want)
	}
}

func checkRequestTypes[In, Out any](t *testing.T, seen map[reflect.Type]bool) {
	t.Helper()
	for _, typ := range []reflect.Type{reflect.TypeOf(*GET[In, Out, error]("get", QuerySpec[In, Out, error]{})), reflect.TypeOf(*GET0[struct {
		Input  In
		Output Out
	}, error]("get0", QuerySpec0[struct {
		Input  In
		Output Out
	}, error]{}))} {
		if typ.Comparable() || seen[typ] {
			t.Fatalf("comparable or repeated type: %v", typ)
		}
		seen[typ] = true
	}
}

func checkRequestOutputs[In any](t *testing.T, seen map[reflect.Type]bool) {
	checkRequestTypes[In, [0]byte](t, seen)
	checkRequestTypes[In, [1]byte](t, seen)
	checkRequestTypes[In, [2]byte](t, seen)
	checkRequestTypes[In, [3]byte](t, seen)
	checkRequestTypes[In, [4]byte](t, seen)
	checkRequestTypes[In, [5]byte](t, seen)
	checkRequestTypes[In, [6]byte](t, seen)
	checkRequestTypes[In, [7]byte](t, seen)
	checkRequestTypes[In, [8]byte](t, seen)
	checkRequestTypes[In, [9]byte](t, seen)
	checkRequestTypes[In, [10]byte](t, seen)
	checkRequestTypes[In, [11]byte](t, seen)
	checkRequestTypes[In, [12]byte](t, seen)
	checkRequestTypes[In, [13]byte](t, seen)
	checkRequestTypes[In, [14]byte](t, seen)
	checkRequestTypes[In, [15]byte](t, seen)
	checkRequestTypes[In, [16]byte](t, seen)
	checkRequestTypes[In, [17]byte](t, seen)
	checkRequestTypes[In, [18]byte](t, seen)
	checkRequestTypes[In, [19]byte](t, seen)
}

func TestTwoHundredRequestTypes(t *testing.T) {
	seen := make(map[reflect.Type]bool)
	checkRequestOutputs[[0]byte](t, seen)
	checkRequestOutputs[[1]byte](t, seen)
	checkRequestOutputs[[2]byte](t, seen)
	checkRequestOutputs[[3]byte](t, seen)
	checkRequestOutputs[[4]byte](t, seen)
	checkRequestOutputs[[5]byte](t, seen)
	checkRequestOutputs[[6]byte](t, seen)
	checkRequestOutputs[[7]byte](t, seen)
	checkRequestOutputs[[8]byte](t, seen)
	checkRequestOutputs[[9]byte](t, seen)
	if len(seen) != 400 {
		t.Fatalf("got %d types, want 200 Request and 200 Request0 types", len(seen))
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
	write("go.mod", fmt.Sprintf("module endpoints\n\ngo 1.27\n\nrequire github.com/defjs/defgo v0.0.0\nreplace github.com/defjs/defgo => %q\n", repoRoot))
	runGo := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	var src strings.Builder
	src.WriteString("package main\nimport (\"fmt\"; \"reflect\"; \"github.com/defjs/defgo\")\n")
	for i := range 200 {
		fmt.Fprintf(&src, "type In%d struct { Value int }; type Out%d struct { Value string }; type Err%d struct { Reason string }\n", i, i, i)
	}
	src.WriteString("var endpoints = []any{\n")
	for i := range 200 {
		switch i % 4 {
		case 0:
			fmt.Fprintf(&src, "*defgo.GET[In%d,Out%d,Err%d](\"get%d\",defgo.QuerySpec[In%d,Out%d,Err%d]{Path: \"/get%d\"}),\n", i, i, i, i, i, i, i, i)
		case 1:
			fmt.Fprintf(&src, "*defgo.POST[In%d,Out%d,Err%d](\"post%d\",defgo.BodySpec[In%d,Out%d,Err%d]{Path: \"/post%d\"}),\n", i, i, i, i, i, i, i, i)
		case 2:
			fmt.Fprintf(&src, "*defgo.GET0[Out%d,Err%d](\"get%d\",defgo.QuerySpec0[Out%d,Err%d]{Path: \"/get%d\"}),\n", i, i, i, i, i, i)
		case 3:
			fmt.Fprintf(&src, "*defgo.POST0[Out%d,Err%d](\"post%d\",defgo.BodySpec0[Out%d,Err%d]{Path: \"/post%d\"}),\n", i, i, i, i, i, i)
		}
	}
	src.WriteString("}\nfunc main(){ for _, op := range endpoints { t := reflect.TypeOf(op); if t.Comparable() { panic(t.String()) }; fmt.Println(t) } }\n")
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
		if strings.Contains(line, "type:.eq.") && (strings.Contains(line, "defgo.Request[") || strings.Contains(line, "defgo.Request0[")) {
			t.Fatalf("request equality symbol generated: %s", line)
		}
	}
	if out, err := exec.CommandContext(t.Context(), binary).CombinedOutput(); err != nil {
		t.Fatalf("compiled descriptor checks: %v\n%s", err, out)
	}
	for _, tc := range []struct{ name, code, diagnostic string }{
		{"request equality", "_ = defgo.Request[A,B,C]{} == defgo.Request[A,B,C]{}", "cannot be compared"},
		{"request0 equality", "_ = defgo.Request0[B,C]{} == defgo.Request0[B,C]{}", "cannot be compared"},
		{"input conversion", "_ = defgo.Request[D,B,C](defgo.Request[A,B,C]{})", "cannot convert"},
		{"output conversion", "_ = defgo.Request[A,D,C](defgo.Request[A,B,C]{})", "cannot convert"},
		{"error conversion", "_ = defgo.Request[A,B,D](defgo.Request[A,B,C]{})", "cannot convert"},
		{"request0 output conversion", "_ = defgo.Request0[D,C](defgo.Request0[B,C]{})", "cannot convert"},
		{"request0 error conversion", "_ = defgo.Request0[B,D](defgo.Request0[B,C]{})", "cannot convert"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write("main.go", "package main\nimport \"github.com/defjs/defgo\"\ntype A struct{}; type B struct{}; type C struct{}; type D struct{}\nfunc main(){"+tc.code+"}\n")
			out, err := runGo("build", "-o", binary, ".")
			if err == nil || !strings.Contains(out, tc.diagnostic) {
				t.Fatalf("expected %q compilation failure: %v\n%s", tc.diagnostic, err, out)
			}
		})
	}
}
