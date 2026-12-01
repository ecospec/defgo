package loader

import (
	"bytes"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"github.com/pb33f/go-yaml"
	"github.com/pb33f/libopenapi/index"
)

// boundedFS supplies only requested files. A per-file schema index keeps YAML
// nodes associated with their actual source instead of the root document index.
type boundedFS struct {
	root    string
	max     int64
	rolodex *index.Rolodex
	mu      sync.Mutex
	files   map[string]*memoryFile
}

func (f *boundedFS) Open(name string) (fs.File, error) {
	if !filepath.IsAbs(name) {
		name = filepath.Join(f.root, name)
	}
	name = filepath.Clean(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if cached := f.files[name]; cached != nil {
		copy := *cached
		copy.Reader = bytes.NewReader(cached.data)
		return &copy, nil
	}
	file, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("reference is not a regular file: %s", name)
	}
	if info.Size() > f.max {
		return nil, fmt.Errorf("reference exceeds MaxBytes (%d)", f.max)
	}
	data, err := readBounded(file, f.max)
	if err != nil {
		return nil, err
	}
	var node yaml.Node
	if err := yaml.Unmarshal(data, &node); err != nil {
		return nil, err
	}
	cfg := *f.rolodex.GetConfig()
	cfg.SpecAbsolutePath = name
	cfg.SpecInfo = nil
	cfg.Rolodex = f.rolodex
	idx := index.NewSchemaIndex(&node, &cfg)
	f.rolodex.AddIndex(idx)
	result := &memoryFile{Reader: bytes.NewReader(data), FileInfo: info, data: data, path: name, node: &node, index: idx}
	if f.files == nil {
		f.files = map[string]*memoryFile{}
	}
	f.files[name] = result
	return result, nil
}
func (f *boundedFS) GetFiles() map[string]index.RolodexFile { return nil }
func (f *boundedFS) SetRolodex(r *index.Rolodex)            { f.rolodex = r; r.GetConfig().AllowFileLookup = true }
func (f *boundedFS) SetLogger(*slog.Logger)                 {}

type memoryFile struct {
	*bytes.Reader
	fs.FileInfo
	data  []byte
	path  string
	node  *yaml.Node
	index *index.SpecIndex
}

func (f *memoryFile) Stat() (fs.FileInfo, error)                { return f.FileInfo, nil }
func (f *memoryFile) Close() error                              { return nil }
func (f *memoryFile) GetContent() string                        { return string(f.data) }
func (f *memoryFile) GetFileExtension() index.FileExtension     { return index.ExtractFileType(f.path) }
func (f *memoryFile) GetFullPath() string                       { return f.path }
func (f *memoryFile) GetErrors() []error                        { return nil }
func (f *memoryFile) GetContentAsYAMLNode() (*yaml.Node, error) { return f.node, nil }
func (f *memoryFile) GetIndex() *index.SpecIndex                { return f.index }
func (f *memoryFile) WaitForIndexing()                          {}
