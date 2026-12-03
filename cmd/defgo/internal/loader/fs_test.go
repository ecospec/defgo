package loader

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pb33f/libopenapi/index"
)

func TestBoundedFSMetadataAndIndependentReaders(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.yaml")
	data := "type: string\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	f := &boundedFS{root: dir, max: 128}
	f.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	f.SetRolodex(index.NewRolodex(index.CreateOpenAPIIndexConfig()))
	if files := f.GetFiles(); files != nil {
		t.Fatalf("GetFiles() = %v, want nil", files)
	}
	opened, err := f.Open("schema.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	m := opened.(*memoryFile)
	m.WaitForIndexing()
	info, statErr := m.Stat()
	node, err := m.GetContentAsYAMLNode()
	if statErr != nil || info == nil || err != nil || node == nil || m.GetIndex() == nil || m.GetFullPath() != path || m.GetContent() != data || m.GetFileExtension() != index.ExtractFileType(path) || len(m.GetErrors()) != 0 {
		t.Fatalf("file metadata: %+v, %v, %v", m, err, statErr)
	}
	first := make([]byte, 4)
	if _, err := io.ReadFull(m, first); err != nil {
		t.Fatal(err)
	}
	cached, err := f.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer cached.Close()
	var copied bytes.Buffer
	if _, err := io.Copy(&copied, cached); err != nil || copied.String() != data {
		t.Fatalf("cached reader shares offset: %q, %v", copied.String(), err)
	}
	for _, name := range []string{"missing.yaml", "."} {
		if _, err := f.Open(name); err == nil {
			t.Fatalf("accepted invalid reference %q", name)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "bad.yaml"), []byte("type: [}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Open("bad.yaml"); err == nil {
		t.Fatal("accepted malformed YAML")
	}
}

func TestBoundedFSLimitsExtensionsAndSymlinks(t *testing.T) {
	dir := t.TempDir()
	f := &boundedFS{root: dir, max: 32}
	f.SetRolodex(index.NewRolodex(index.CreateOpenAPIIndexConfig()))

	for _, tc := range []struct {
		name string
		body string
		want index.FileExtension
	}{
		{"a.yaml", "type: string\n", index.YAML},
		{"b.yml", "type: integer\n", index.YAML},
		{"c.json", `{"type":"boolean"}`, index.JSON},
	} {
		if err := os.WriteFile(filepath.Join(dir, tc.name), []byte(tc.body), 0600); err != nil {
			t.Fatal(err)
		}
		opened, err := f.Open(tc.name)
		if err != nil {
			t.Fatalf("Open(%s): %v", tc.name, err)
		}
		m := opened.(*memoryFile)
		if m.GetFileExtension() != tc.want {
			t.Fatalf("%s ext = %v, want %v", tc.name, m.GetFileExtension(), tc.want)
		}
		opened.Close()
	}

	oversized := filepath.Join(dir, "large.yaml")
	if err := os.WriteFile(oversized, []byte(strings.Repeat("a", 64)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Open("large.yaml"); err == nil || !strings.Contains(err.Error(), "MaxBytes") {
		t.Fatalf("expected MaxBytes error, got %v", err)
	}

	subDir := filepath.Join(dir, "sub")
	if err := os.Mkdir(subDir, 0700); err != nil {
		t.Fatal(err)
	}
	dirLink := filepath.Join(dir, "dirlink")
	if err := os.Symlink(subDir, dirLink); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Open("dirlink"); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("expected non-regular error for symlinked dir, got %v", err)
	}
}

func TestNestedRelativeRefs(t *testing.T) {
	dir := t.TempDir()
	for _, d := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0700); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		"spec.yaml":   minimal + "components:\n  schemas:\n    Thing: {$ref: './a/node.yaml#/Thing'}\n",
		"a/node.yaml": "Thing:\n  type: object\n  properties:\n    child: {$ref: '../b/node.yaml#/Child'}\n    parent: {$ref: '#/Thing'}\n",
		"b/node.yaml": "Child: {type: object, properties: {value: {type: string}}}\n",
	}
	for path, data := range files {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s, ds := Load(t.Context(), LoadOptions{Input: filepath.Join(dir, "spec.yaml")})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	p := s.Schemas[0].Properties[0].Schema
	if len(p.Properties) != 1 || p.Properties[0].Name != "value" || !strings.HasSuffix(p.Properties[0].Schema.Pos.File, "b/node.yaml") {
		t.Fatalf("%+v", p)
	}
}
