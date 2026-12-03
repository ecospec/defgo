package loader

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/pb33f/go-yaml"
	"github.com/pb33f/libopenapi"
	"github.com/pb33f/libopenapi/datamodel"
	"github.com/pb33f/libopenapi/index"
)

const DefaultMaxBytes int64 = 32 << 20

// Load builds a self-contained normalized graph; it retains no live document.
// Every retrieval is bounded, including injected HTTP reference fetches.
func Load(ctx context.Context, opts LoadOptions) (*Spec, []diag.Diagnostic) {
	if opts.MaxBytes == 0 {
		opts.MaxBytes = DefaultMaxBytes
	}
	fail := func(code diag.Code, err error, node *yaml.Node) (*Spec, []diag.Diagnostic) {
		pos := position(opts.Input, node)
		if e, ok := errors.AsType[*yaml.LoadError](err); ok {
			pos.Line = e.Mark.Line
			pos.Column = e.Mark.Column
		}
		if e, ok := errors.AsType[*index.ResolvingError](err); ok && e.Node != nil {
			pos = position(opts.Input, e.Node)
		}
		return nil, []diag.Diagnostic{{Code: code, Severity: diag.SeverityError, Message: err.Error(), Pos: pos}}
	}
	if opts.MaxBytes < 1 || opts.MaxBytes == int64(^uint64(0)>>1) {
		return fail(diag.CLI_OPENAPI_LOAD, fmt.Errorf("MaxBytes must be positive and leave room for overflow detection"), nil)
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Transport: opts.RoundTripper, Timeout: 30 * time.Second}
	}
	fetch := func(address string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			return nil, err
		}
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return nil, fmt.Errorf("GET %s: HTTP %d", address, res.StatusCode)
		}
		data, err := readBounded(res.Body, opts.MaxBytes)
		if err != nil {
			return nil, err
		}
		res.Body = io.NopCloser(bytes.NewReader(data))
		return res, nil
	}
	remote := strings.HasPrefix(opts.Input, "https://") || strings.HasPrefix(opts.Input, "http://")
	data := opts.Inline
	var err error
	if data == nil {
		if remote {
			var res *http.Response
			res, err = fetch(opts.Input)
			if err == nil {
				data, err = readBounded(res.Body, opts.MaxBytes)
				res.Body.Close()
			}
		} else {
			var f *os.File
			f, err = os.Open(opts.Input)
			if err == nil {
				data, err = readBounded(f, opts.MaxBytes)
				f.Close()
			}
		}
	}
	if err != nil {
		return fail(diag.CLI_OPENAPI_LOAD, err, nil)
	}
	if int64(len(data)) > opts.MaxBytes {
		return fail(diag.CLI_OPENAPI_LOAD, fmt.Errorf("input exceeds MaxBytes (%d)", opts.MaxBytes), nil)
	}

	trimmed := bytes.TrimSpace(data)
	if strings.HasSuffix(opts.Input, ".json") || (len(trimmed) > 1 && trimmed[0] == '{' && bytes.HasPrefix(bytes.TrimSpace(trimmed[1:]), []byte{'"'})) {
		var value jsontext.Value
		if err := jsonv2.Unmarshal(data, &value); err != nil {
			offset := len(data)
			if e, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
				offset = min(int(e.ByteOffset), len(data))
			}
			before := data[:offset]
			line := 1 + bytes.Count(before, []byte{'\n'})
			column := offset + 1
			if i := bytes.LastIndexByte(before, '\n'); i >= 0 {
				column = offset - i
			}
			return nil, []diag.Diagnostic{{Code: diag.CLI_OPENAPI_INVALID, Severity: diag.SeverityError, Message: err.Error(), Pos: diag.SourcePos{File: opts.Input, Line: line, Column: column}}}
		}
	}
	var root yaml.Node
	if err = yaml.Unmarshal(data, &root); err != nil {
		return fail(diag.CLI_OPENAPI_INVALID, err, nil)
	}
	node := unwrap(&root)
	if node == nil || node.Kind != yaml.MappingNode {
		return fail(diag.CLI_OPENAPI_INVALID, fmt.Errorf("expected an OpenAPI object"), node)
	}
	version := member(node, "openapi")
	if version == nil {
		version = member(node, "swagger")
	}
	if version == nil || !(version.Value == "2.0" || strings.HasPrefix(version.Value, "3.0.") || strings.HasPrefix(version.Value, "3.1.") || strings.HasPrefix(version.Value, "3.2.")) {
		return fail(diag.CLI_OPENAPI_INVALID, fmt.Errorf("expected Swagger 2.0 or OpenAPI 3.0–3.2 version"), version)
	}
	info := member(node, "info")
	if info == nil || info.Kind != yaml.MappingNode || member(info, "title") == nil || member(info, "version") == nil {
		return fail(diag.CLI_OPENAPI_INVALID, fmt.Errorf("info.title and info.version are required"), node)
	}
	paths := member(node, "paths")
	if paths != nil && paths.Kind != yaml.MappingNode {
		return fail(diag.CLI_OPENAPI_INVALID, fmt.Errorf("paths must be an object"), paths)
	}
	if paths == nil && (version.Value == "2.0" || strings.HasPrefix(version.Value, "3.0.") || (member(node, "components") == nil && member(node, "webhooks") == nil)) {
		return fail(diag.CLI_OPENAPI_INVALID, fmt.Errorf("missing paths or reusable API structure"), node)
	}
	config := datamodel.NewDocumentConfiguration()
	config.AllowRemoteReferences = opts.AllowRemoteRefs
	config.RemoteURLHandler = fetch
	config.SpecFilePath = opts.Input
	config.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if remote {
		u, _ := url.Parse(opts.Input)
		config.BaseURL = u.ResolveReference(&url.URL{Path: "."})
	} else if opts.Inline == nil || opts.BaseDir != "" {
		dir := opts.BaseDir
		if dir == "" {
			dir = filepath.Dir(opts.Input)
		}
		config.BasePath, err = filepath.Abs(dir)
		if err != nil {
			return fail(diag.CLI_OPENAPI_LOAD, err, nil)
		}
		config.AllowFileReferences = true
		// On-demand fs.FS avoids libopenapi's recursive directory pre-indexing.
		config.LocalFS = &boundedFS{root: config.BasePath, max: opts.MaxBytes}
	}
	doc, err := libopenapi.NewDocumentWithConfiguration(data, config)
	if err != nil {
		return fail(diag.CLI_OPENAPI_INVALID, err, node)
	}
	defer doc.Release()
	spec := &Spec{Version: doc.GetSpecInfo().Version, Source: opts.Input}
	n := normalizer{spec: spec, refs: map[string]*Schema{}, proxies: map[*yaml.Node]*Schema{}, root: node}
	if spec.Version == "2.0" {
		model, buildErr := doc.BuildV2Model()
		if model == nil || !onlyCircular(buildErr) {
			if buildErr == nil {
				buildErr = fmt.Errorf("empty Swagger model")
			}
			return fail(diag.CLI_OPENAPI_INVALID, buildErr, node)
		}
		n.rootIndex = model.Index
		n.v2(&model.Model)
	} else {
		model, buildErr := doc.BuildV3Model()
		if model == nil || !onlyCircular(buildErr) {
			if buildErr == nil {
				buildErr = fmt.Errorf("empty OpenAPI model")
			}
			return fail(diag.CLI_OPENAPI_INVALID, buildErr, node)
		}
		n.rootIndex = model.Index
		n.v3(&model.Model)
	}
	n.resolveSnapshots()
	if len(n.diagnostics) > 0 {
		return nil, n.diagnostics
	}
	return spec, nil
}
func readBounded(r io.Reader, limit int64) ([]byte, error) {
	var b bytes.Buffer
	if _, err := io.Copy(&b, io.LimitReader(r, limit+1)); err != nil {
		return nil, err
	}
	if int64(b.Len()) > limit {
		return nil, fmt.Errorf("input exceeds MaxBytes (%d)", limit)
	}
	return b.Bytes(), nil
}

// onlyCircular checks every leaf, never hiding a missing reference inside a
// joined error that also happens to contain a harmless circular notice.
func onlyCircular(err error) bool {
	if err == nil {
		return true
	}
	if e, ok := err.(*index.ResolvingError); ok {
		return e.CircularReference != nil
	}
	if e, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range e.Unwrap() {
			if !onlyCircular(child) {
				return false
			}
		}
		return true
	}
	if e, ok := err.(interface{ Unwrap() error }); ok {
		return onlyCircular(e.Unwrap())
	}
	return false
}
func position(file string, n *yaml.Node) diag.SourcePos {
	p := diag.SourcePos{File: file}
	if n != nil {
		p.Line = n.Line
		p.Column = n.Column
	}
	return p
}
func unwrap(n *yaml.Node) *yaml.Node {
	if n != nil && n.Kind == yaml.DocumentNode && len(n.Content) > 0 {
		return n.Content[0]
	}
	return n
}
func member(n *yaml.Node, key string) *yaml.Node {
	n = unwrap(n)
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}
