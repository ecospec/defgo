package main

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"go/token"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/emitter"
	"github.com/ecospec/defgo/cmd/defgo/internal/fssync"
	"github.com/ecospec/defgo/cmd/defgo/internal/ir"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
	"github.com/pb33f/go-yaml"
)

type genConfig struct {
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

type genResult struct {
	Files       []emitter.GeneratedFile
	Diagnostics []diag.Diagnostic
	Sync        *fssync.Result
}

type genConfigError string

func (e genConfigError) Error() string { return string(e) }

// loadConfig resolves local input/output paths relative to the configuration file.
func loadConfig(path string) (genConfig, error) {
	var cfg genConfig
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

func generate(ctx context.Context, cfg genConfig) (*genResult, error) {
	result := &genResult{}
	if ctx == nil {
		return result, fmt.Errorf("nil context")
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	switch {
	case cfg.Input == "" && cfg.Inline == nil:
		return result, genConfigError("missing -i/--input")
	case cfg.Output == "":
		return result, genConfigError("missing -o/--output")
	case cfg.Package != "" && (!token.IsIdentifier(cfg.Package) || cfg.Package == "_"):
		return result, genConfigError(fmt.Sprintf("invalid package name %q", cfg.Package))
	case cfg.Mode != "" && cfg.Mode != string(fssync.ModeSync) && cfg.Mode != string(fssync.ModeScaffold):
		return result, genConfigError(fmt.Sprintf("invalid --mode %q (valid choices: sync|scaffold)", cfg.Mode))
	case cfg.ErrorStrategy != "" && cfg.ErrorStrategy != string(ir.ErrorStrategyNone) && cfg.ErrorStrategy != string(ir.ErrorStrategyUnion):
		return result, genConfigError(fmt.Sprintf("invalid --error-strategy %q (valid choices: none|union)", cfg.ErrorStrategy))
	case cfg.Mixed2xxStrategy != "" && cfg.Mixed2xxStrategy != string(ir.Mixed2xxOmit) && cfg.Mixed2xxStrategy != string(ir.Mixed2xxSplit):
		return result, genConfigError(fmt.Sprintf("invalid --mixed-2xx %q (valid choices: omit|split)", cfg.Mixed2xxStrategy))
	}
	if cfg.Package == "" {
		cfg.Package = "sdk"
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
