// Package openapi exposes OpenAPI-to-Go SDK generation without invoking the CLI.
package openapi

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"github.com/defjs/defgo/cmd/defgo/internal/emitter"
	"github.com/defjs/defgo/cmd/defgo/internal/fssync"
	"github.com/defjs/defgo/cmd/defgo/internal/ir"
	"github.com/defjs/defgo/cmd/defgo/internal/loader"
	"github.com/pb33f/go-yaml"
)

type Config struct {
	Input            string       `json:"input" yaml:"input"`
	Output           string       `json:"output" yaml:"output"`
	Package          string       `json:"pkg" yaml:"pkg"`
	Mode             string       `json:"mode" yaml:"mode"`
	ErrorStrategy    string       `json:"error-strategy" yaml:"error-strategy"`
	Mixed2xxStrategy string       `json:"mixed-2xx" yaml:"mixed-2xx"`
	StrictRequired   bool         `json:"strict-required" yaml:"strict-required"`
	Check            bool         `json:"check" yaml:"check"`
	Include          []string     `json:"include" yaml:"include"`
	Exclude          []string     `json:"exclude" yaml:"exclude"`
	AllowRemoteRefs  bool         `json:"allow-remote-refs" yaml:"allow-remote-refs"`
	MaxBytes         int64        `json:"max-bytes" yaml:"max-bytes"`
	Inline           []byte       `json:"-" yaml:"-"`
	HTTPClient       *http.Client `json:"-" yaml:"-"`
}
type Diagnostic = diag.Diagnostic
type GeneratedFile = emitter.GeneratedFile
type SyncResult = fssync.Result
type DriftError = fssync.DriftError
type Result struct {
	Files       []GeneratedFile
	Diagnostics []Diagnostic
	Sync        *SyncResult
}

// LoadConfig resolves local input/output paths relative to the configuration file.
func LoadConfig(path string) (Config, error) {
	var cfg Config
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	const limit = 1 << 20
	var b bytes.Buffer
	if _, err := io.Copy(&b, io.LimitReader(f, limit+1)); err != nil {
		return cfg, err
	}
	if b.Len() > limit {
		return cfg, fmt.Errorf("config exceeds %d bytes", limit)
	}
	data := bytes.TrimSpace(b.Bytes())
	if len(data) == 0 {
		return cfg, fmt.Errorf("empty config")
	}
	if data[0] == '{' {
		err = jsonv2.Unmarshal(data, &cfg, jsonv2.RejectUnknownMembers(true))
	} else {
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		decoder.KnownFields(true)
		err = decoder.Decode(&cfg)
		if err == nil {
			var extra any
			if next := decoder.Decode(&extra); next != io.EOF {
				err = fmt.Errorf("config must contain exactly one YAML document")
			}
		}
	}
	if err != nil {
		return cfg, fmt.Errorf("config %s: %w", path, err)
	}
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return cfg, err
	}
	if cfg.Input != "" && !filepath.IsAbs(cfg.Input) && !strings.HasPrefix(cfg.Input, "http://") && !strings.HasPrefix(cfg.Input, "https://") {
		cfg.Input = filepath.Join(dir, cfg.Input)
	}
	if cfg.Output != "" && !filepath.IsAbs(cfg.Output) {
		cfg.Output = filepath.Join(dir, cfg.Output)
	}
	return cfg, nil
}
func Generate(ctx context.Context, cfg Config) (*Result, error) {
	result := &Result{}
	if ctx == nil {
		return result, fmt.Errorf("nil context")
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if cfg.Input == "" && cfg.Inline == nil {
		return result, fmt.Errorf("input is required")
	}
	if cfg.Output == "" {
		return result, fmt.Errorf("output is required")
	}
	if cfg.Package == "" {
		cfg.Package = "sdk"
	}
	if cfg.Mode != "" && cfg.Mode != "sync" && cfg.Mode != "scaffold" {
		return result, fmt.Errorf("invalid mode %q", cfg.Mode)
	}
	spec, ds := loader.Load(ctx, loader.LoadOptions{Input: cfg.Input, Inline: cfg.Inline, HTTPClient: cfg.HTTPClient, MaxBytes: cfg.MaxBytes, AllowRemoteRefs: cfg.AllowRemoteRefs})
	result.Diagnostics = append(result.Diagnostics, ds...)
	for _, d := range ds {
		if d.Severity == diag.SeverityError {
			return result, fmt.Errorf("OpenAPI loading failed")
		}
	}
	bundle, ds := ir.Lower(spec, ir.LoweringOptions{ErrorStrategy: ir.ErrorStrategy(cfg.ErrorStrategy), Mixed2xxStrategy: ir.Mixed2xxStrategy(cfg.Mixed2xxStrategy), StrictRequired: cfg.StrictRequired, Include: cfg.Include, Exclude: cfg.Exclude})
	result.Diagnostics = append(result.Diagnostics, ds...)
	for _, d := range ds {
		if d.Severity == diag.SeverityError {
			return result, fmt.Errorf("OpenAPI lowering failed")
		}
	}
	var err error
	result.Files, err = emitter.Emit(bundle, emitter.Options{Package: cfg.Package})
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	result.Sync, err = fssync.Sync(cfg.Output, result.Files, fssync.Options{Mode: fssync.Mode(cfg.Mode), Check: cfg.Check})
	return result, err
}
