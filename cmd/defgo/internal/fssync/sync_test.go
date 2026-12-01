package fssync

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func put(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestReadFailures(t *testing.T) {
	dir := t.TempDir()
	if _, err := read(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	if _, err := read(dir); err == nil {
		t.Fatal("read accepted a directory")
	}
	path := filepath.Join(dir, "large_gen.go")
	put(t, dir, "large_gen.go", "")
	if err := os.Truncate(path, (64<<20)+1); err != nil {
		t.Fatal(err)
	}
	result, err := Sync(dir, []GeneratedFile{{Name: "new_gen.go"}}, Options{})
	if err == nil || !strings.Contains(err.Error(), "file exceeds 67108864 bytes") || len(result.Written) != 0 {
		t.Fatalf("oversized existing file: %+v, %v", result, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "new_gen.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight wrote a file: %v", err)
	}
}

func TestSyncFilesystemErrors(t *testing.T) {
	dir := t.TempDir()
	loop := filepath.Join(dir, "loop")
	if err := os.Symlink("loop", loop); err != nil {
		t.Fatal(err)
	}
	if _, err := Sync(filepath.Join(loop, "sdk"), nil, Options{}); err == nil {
		t.Fatal("accepted looping output path")
	}
	put(t, dir, "blocked", "protected")
	// Lstat sees the missing ancestor; MkdirAll cleans the path and finds the file.
	out := dir + "/missing/../blocked/sdk"
	if _, err := Sync(out, []GeneratedFile{{Name: "a_gen.go"}}, Options{}); err == nil {
		t.Fatal("accepted file as parent directory")
	}
	name := strings.Repeat("a", 256) + "_gen.go"
	result, err := Sync(dir, []GeneratedFile{{Name: name}}, Options{})
	if err == nil || len(result.Written) != 0 {
		t.Fatalf("rename failure: %+v, %v", result, err)
	}
	if err := writeAtomic(filepath.Join(dir, "absent"), "a_gen.go", nil); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("create failure: %v", err)
	}
	leftovers, err := filepath.Glob(filepath.Join(dir, ".defgo-*"))
	if err != nil || len(leftovers) != 0 {
		t.Fatalf("temporary files leaked: %v, %v", leftovers, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "blocked"))
	if err != nil || string(data) != "protected" {
		t.Fatalf("unmanaged file changed: %q, %v", data, err)
	}
}

func TestSyncIgnoresUnwantedDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "stale_gen.go"), 0755); err != nil {
		t.Fatal(err)
	}
	result, err := Sync(dir, nil, Options{Check: true})
	if err != nil || len(result.Drifted) != 0 {
		t.Fatalf("unowned directory counted as drift: %+v, %v", result, err)
	}
	result, err = Sync(dir, []GeneratedFile{{Name: "b_gen.go"}, {Name: "a_gen.go"}}, Options{Check: true})
	drift, ok := errors.AsType[*DriftError](err)
	if !ok || drift.Error() != "generated files have drifted: a_gen.go, b_gen.go" {
		t.Fatalf("drift message: %v", err)
	}
	result.Drifted[0] = "changed"
	if drift.Files[0] != "a_gen.go" {
		t.Fatal("drift error aliases mutable result")
	}
}
func TestSyncOwnershipAndDrift(t *testing.T) {
	dir := t.TempDir()
	files := []GeneratedFile{{Name: "schema_gen.go", Content: []byte("package sdk\n")}}
	put(t, dir, "custom_extra.go", "package sdk\n")
	put(t, dir, "hand_gen.go", "package sdk\n")
	put(t, dir, "stale_gen.go", SyncHeader+"package old\n")
	put(t, dir, "owned.go", SyncHeader+"package sdk\n")
	result, err := Sync(dir, files, Options{Check: true})
	var drift *DriftError
	if !errors.As(err, &drift) || !reflect.DeepEqual(result.Drifted, []string{"schema_gen.go", "stale_gen.go"}) {
		t.Fatal(result, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "schema_gen.go")); !os.IsNotExist(err) {
		t.Fatal("check wrote file")
	}
	result, err = Sync(dir, files, Options{})
	if err != nil || len(result.Written) != 1 || len(result.Deleted) != 1 {
		t.Fatal(result, err)
	}
	for _, name := range []string{"custom_extra.go", "hand_gen.go", "owned.go"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatal(name, err)
		}
	}
	result, err = Sync(dir, files, Options{Check: true})
	if err != nil || len(result.Unchanged) != 1 {
		t.Fatal(result, err)
	}
	info, _ := os.Stat(filepath.Join(dir, "schema_gen.go"))
	result, err = Sync(dir, files, Options{})
	if err != nil || len(result.Unchanged) != 1 {
		t.Fatal(result, err)
	}
	after, _ := os.Stat(filepath.Join(dir, "schema_gen.go"))
	if !info.ModTime().Equal(after.ModTime()) {
		t.Fatal("unchanged file rewritten")
	}
	put(t, dir, "schema_gen.go", SyncHeader+"package changed\n")
	result, err = Sync(dir, files, Options{Check: true})
	if err == nil || len(result.Drifted) != 1 {
		t.Fatal(result, err)
	}
	data, _ := os.ReadFile(filepath.Join(dir, "schema_gen.go"))
	if string(data) != SyncHeader+"package changed\n" {
		t.Fatal("check overwrote")
	}
}
func TestCheckMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing", "sdk")
	_, err := Sync(dir, []GeneratedFile{{Name: "a_gen.go", Content: []byte("package sdk")}}, Options{Check: true})
	if _, ok := errors.AsType[*DriftError](err); !ok {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(dir)); !os.IsNotExist(err) {
		t.Fatal("created directory", err)
	}
}
func TestScaffold(t *testing.T) {
	dir := t.TempDir()
	files := []GeneratedFile{{Name: "a_gen.go", Content: []byte("package sdk\n")}}
	result, err := Sync(dir, files, Options{Mode: ModeScaffold})
	if err != nil || len(result.Written) != 1 {
		t.Fatal(result, err)
	}
	data, _ := os.ReadFile(filepath.Join(dir, "a_gen.go"))
	if string(data) != ScaffoldHeader+"package sdk\n" {
		t.Fatal(string(data))
	}
	put(t, dir, "a_gen.go", "handwritten")
	result, err = Sync(dir, files, Options{Mode: ModeScaffold})
	if err != nil || len(result.Skipped) != 1 {
		t.Fatal(result, err)
	}
	if _, err := Sync(dir, files, Options{}); err == nil {
		t.Fatal("sync overwrote scaffold")
	}
	data, _ = os.ReadFile(filepath.Join(dir, "a_gen.go"))
	if string(data) != "handwritten" {
		t.Fatal(string(data))
	}
}
func TestInvalidDestinations(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"../escape_gen.go", "custom.go", "sub/a_gen.go", "x\\a_gen.go"} {
		if _, err := Sync(dir, []GeneratedFile{{Name: name}}, Options{}); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := Sync(dir, nil, Options{Mode: "oops"}); err == nil {
		t.Fatal("mode")
	}
	if _, err := Sync("", nil, Options{}); err == nil {
		t.Fatal("empty output")
	}
	if _, err := Sync(dir, []GeneratedFile{{Name: "a_gen.go"}, {Name: "a_gen.go"}}, Options{}); err == nil {
		t.Fatal("duplicate")
	}
	target := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(target, []byte("protected"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "a_gen.go")); err != nil {
		t.Fatal(err)
	}
	if _, err := Sync(dir, []GeneratedFile{{Name: "a_gen.go"}}, Options{}); err == nil {
		t.Fatal("followed symlink")
	}
	if _, err := Sync(target, nil, Options{}); err == nil {
		t.Fatal("file output")
	}
}
func TestPreflightPreventsPartialWrite(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, "z_gen.go", "handwritten")
	if _, err := Sync(dir, []GeneratedFile{{Name: "a_gen.go"}, {Name: "z_gen.go"}}, Options{}); err == nil {
		t.Fatal("unowned")
	}
	if _, err := os.Stat(filepath.Join(dir, "a_gen.go")); !os.IsNotExist(err) {
		t.Fatal("partial write")
	}
}
