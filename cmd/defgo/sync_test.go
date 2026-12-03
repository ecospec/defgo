package main

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func putSyncFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func readSyncFile(t *testing.T, dir, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestReadFailures(t *testing.T) {
	dir := t.TempDir()
	if _, err := readFileBounded(filepath.Join(dir, "missing"), 64<<20, "too large"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	if _, err := readFileBounded(dir, 64<<20, "too large"); err == nil {
		t.Fatal("read accepted a directory")
	}
	path := filepath.Join(dir, "large_gen.go")
	putSyncFile(t, dir, "large_gen.go", "")
	if err := os.Truncate(path, (64<<20)+1); err != nil {
		t.Fatal(err)
	}
	result, err := syncFiles(dir, []generatedFile{{Name: "new_gen.go"}}, "", false)
	if err == nil || !strings.Contains(err.Error(), "file exceeds max bytes (67108864)") || len(result.Written) != 0 {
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
	if _, err := syncFiles(filepath.Join(loop, "sdk"), nil, "", false); err == nil {
		t.Fatal("accepted looping output path")
	}
	putSyncFile(t, dir, "blocked", "protected")
	// Lstat sees the missing ancestor; MkdirAll cleans the path and finds the file.
	out := dir + "/missing/../blocked/sdk"
	if _, err := syncFiles(out, []generatedFile{{Name: "a_gen.go"}}, "", false); err == nil {
		t.Fatal("accepted file as parent directory")
	}
	name := strings.Repeat("a", 256) + "_gen.go"
	result, err := syncFiles(dir, []generatedFile{{Name: name}}, "", false)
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
	if data := readSyncFile(t, dir, "blocked"); data != "protected" {
		t.Fatalf("unmanaged file changed: %q", data)
	}
}

func TestSyncIgnoresUnwantedDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "stale_gen.go"), 0755); err != nil {
		t.Fatal(err)
	}
	result, err := syncFiles(dir, nil, "", true)
	if err != nil || len(result.Drifted) != 0 {
		t.Fatalf("unowned directory counted as drift: %+v, %v", result, err)
	}
	result, err = syncFiles(dir, []generatedFile{{Name: "b_gen.go"}, {Name: "a_gen.go"}}, "", true)
	drift, ok := errors.AsType[*driftError](err)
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
	files := []generatedFile{{Name: "schema_gen.go", Content: []byte("package sdk\n")}}
	putSyncFile(t, dir, "custom_extra.go", "package sdk\n")
	putSyncFile(t, dir, "hand_gen.go", "package sdk\n")
	putSyncFile(t, dir, "stale_gen.go", syncHeader+"package old\n")
	putSyncFile(t, dir, "owned.go", syncHeader+"package sdk\n")
	result, err := syncFiles(dir, files, "", true)
	drift, ok := errors.AsType[*driftError](err)
	if !ok || drift == nil || !reflect.DeepEqual(result.Drifted, []string{"schema_gen.go", "stale_gen.go"}) {
		t.Fatal(result, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "schema_gen.go")); !os.IsNotExist(err) {
		t.Fatal("check wrote file")
	}
	result, err = syncFiles(dir, files, "", false)
	if err != nil || len(result.Written) != 1 || len(result.Deleted) != 1 {
		t.Fatal(result, err)
	}
	for _, name := range []string{"custom_extra.go", "hand_gen.go", "owned.go"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatal(name, err)
		}
	}
	result, err = syncFiles(dir, files, "", true)
	if err != nil || len(result.Unchanged) != 1 {
		t.Fatal(result, err)
	}
	info, _ := os.Stat(filepath.Join(dir, "schema_gen.go"))
	result, err = syncFiles(dir, files, "", false)
	if err != nil || len(result.Unchanged) != 1 {
		t.Fatal(result, err)
	}
	after, _ := os.Stat(filepath.Join(dir, "schema_gen.go"))
	if !info.ModTime().Equal(after.ModTime()) {
		t.Fatal("unchanged file rewritten")
	}
	putSyncFile(t, dir, "schema_gen.go", syncHeader+"package changed\n")
	result, err = syncFiles(dir, files, "", true)
	if err == nil || len(result.Drifted) != 1 {
		t.Fatal(result, err)
	}
	if data := readSyncFile(t, dir, "schema_gen.go"); data != syncHeader+"package changed\n" {
		t.Fatal("check overwrote")
	}
}

func TestCheckMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing", "sdk")
	_, err := syncFiles(dir, []generatedFile{{Name: "a_gen.go", Content: []byte("package sdk")}}, "", true)
	if _, ok := errors.AsType[*driftError](err); !ok {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(dir)); !os.IsNotExist(err) {
		t.Fatal("created directory", err)
	}
}

func TestScaffold(t *testing.T) {
	dir := t.TempDir()
	files := []generatedFile{{Name: "a_gen.go", Content: []byte("package sdk\n")}}
	result, err := syncFiles(dir, files, modeScaffold, false)
	if err != nil || len(result.Written) != 1 {
		t.Fatal(result, err)
	}
	if data := readSyncFile(t, dir, "a_gen.go"); data != scaffoldHeader+"package sdk\n" {
		t.Fatal(data)
	}
	putSyncFile(t, dir, "a_gen.go", "handwritten")
	result, err = syncFiles(dir, files, modeScaffold, false)
	if err != nil || len(result.Skipped) != 1 {
		t.Fatal(result, err)
	}
	if _, err := syncFiles(dir, files, "", false); err == nil {
		t.Fatal("sync overwrote scaffold")
	}
	if data := readSyncFile(t, dir, "a_gen.go"); data != "handwritten" {
		t.Fatal(data)
	}
}

func TestInvalidDestinations(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"../escape_gen.go", "custom.go", "sub/a_gen.go", "x\\a_gen.go"} {
		if _, err := syncFiles(dir, []generatedFile{{Name: name}}, "", false); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := syncFiles(dir, nil, "oops", false); err == nil {
		t.Fatal("mode")
	}
	if _, err := syncFiles("", nil, "", false); err == nil {
		t.Fatal("empty output")
	}
	if _, err := syncFiles(dir, []generatedFile{{Name: "a_gen.go"}, {Name: "a_gen.go"}}, "", false); err == nil {
		t.Fatal("duplicate")
	}
	target := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(target, []byte("protected"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "a_gen.go")); err != nil {
		t.Fatal(err)
	}
	if _, err := syncFiles(dir, []generatedFile{{Name: "a_gen.go"}}, "", false); err == nil {
		t.Fatal("followed symlink")
	}
	if _, err := syncFiles(target, nil, "", false); err == nil {
		t.Fatal("file output")
	}
}

func TestPreflightPreventsPartialWrite(t *testing.T) {
	dir := t.TempDir()
	putSyncFile(t, dir, "z_gen.go", "handwritten")
	if _, err := syncFiles(dir, []generatedFile{{Name: "a_gen.go"}, {Name: "z_gen.go"}}, "", false); err == nil {
		t.Fatal("unowned")
	}
	if _, err := os.Stat(filepath.Join(dir, "a_gen.go")); !os.IsNotExist(err) {
		t.Fatal("partial write")
	}
}

func TestSyncHooks(t *testing.T) {
	t.Run("lstatFile error", func(t *testing.T) {
		old := lstatFile
		defer func() { lstatFile = old }()
		lstatFile = func(string) (os.FileInfo, error) { return nil, errors.New("lstat failed") }
		if _, err := syncFiles(t.TempDir(), nil, "", false); err == nil || !strings.Contains(err.Error(), "lstat failed") {
			t.Fatalf("lstatFile error = %v", err)
		}
	})

	t.Run("readDir error", func(t *testing.T) {
		old := readDir
		defer func() { readDir = old }()
		readDir = func(string) ([]os.DirEntry, error) { return nil, errors.New("readdir failed") }
		if _, err := syncFiles(t.TempDir(), nil, "", false); err == nil || !strings.Contains(err.Error(), "readdir failed") {
			t.Fatalf("readDir error = %v", err)
		}
	})

	t.Run("removeFile error", func(t *testing.T) {
		dir := t.TempDir()
		putSyncFile(t, dir, "stale_gen.go", syncHeader+"package old\n")
		old := removeFile
		defer func() { removeFile = old }()
		removeFile = func(string) error { return errors.New("remove failed") }
		if _, err := syncFiles(dir, nil, "", false); err == nil || !strings.Contains(err.Error(), "remove failed") {
			t.Fatalf("removeFile error = %v", err)
		}
	})

	t.Run("writeTemp error", func(t *testing.T) {
		dir := t.TempDir()
		old := writeTemp
		defer func() { writeTemp = old }()
		writeTemp = func(*os.File, []byte) (int, error) { return 0, errors.New("write failed") }
		if _, err := syncFiles(dir, []generatedFile{{Name: "a_gen.go", Content: []byte("package sdk\n")}}, "", false); err == nil || !strings.Contains(err.Error(), "write failed") {
			t.Fatalf("writeTemp error = %v", err)
		}
		leftovers, err := filepath.Glob(filepath.Join(dir, ".defgo-*"))
		if err != nil || len(leftovers) != 0 {
			t.Fatalf("temporary files leaked: %v, %v", leftovers, err)
		}
	})
}
