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
	"slices"
	"strings"

	"github.com/pb33f/go-yaml"
)

var (
	absPath   = filepath.Abs
	emitFiles = emit
)

type (
	severity  string
	diagCode  string
	sourcePos struct {
		File         string
		Line, Column int
	}
	diagnostic struct {
		Code              diagCode
		Severity          severity
		Message, Location string
		Pos               sourcePos
	}
	genConfig struct {
		Input            string            `json:"input" yaml:"input"`
		Output           string            `json:"output" yaml:"output"`
		Package          string            `json:"pkg" yaml:"pkg"`
		Mode             string            `json:"mode" yaml:"mode"`
		ErrorStrategy    string            `json:"error-strategy" yaml:"error-strategy"`
		Mixed2xxStrategy string            `json:"mixed-2xx" yaml:"mixed-2xx"`
		StrictRequired   bool              `json:"strict-required" yaml:"strict-required"`
		Check            bool              `json:"check" yaml:"check"`
		Include          []string          `json:"include" yaml:"include"`
		Exclude          []string          `json:"exclude" yaml:"exclude"`
		AllowRemoteRefs  bool              `json:"allow-remote-refs" yaml:"allow-remote-refs"`
		MaxBytes         int64             `json:"max-bytes" yaml:"max-bytes"`
		BaseDir          string            `json:"-" yaml:"-"`
		Inline           []byte            `json:"-" yaml:"-"`
		HTTPClient       *http.Client      `json:"-" yaml:"-"`
		RoundTripper     http.RoundTripper `json:"-" yaml:"-"`
	}
	genResult struct {
		Files       []generatedFile
		Diagnostics []diagnostic
		Sync        *syncResult
	}
	genConfigError string
)

const (
	severityWarning                   severity = "warning"
	severityError                     severity = "error"
	CLI_OPENAPI_LOAD                  diagCode = "CLI_OPENAPI_LOAD"
	CLI_OPENAPI_INVALID               diagCode = "CLI_OPENAPI_INVALID"
	CLI_UNSUPPORTED_NON_OBJECT_CYCLE  diagCode = "CLI_UNSUPPORTED_NON_OBJECT_CYCLE"
	CLI_UNSUPPORTED_WEBHOOKS          diagCode = "CLI_UNSUPPORTED_WEBHOOKS"
	CLI_DUPLICATE_OPERATION_NAME      diagCode = "CLI_DUPLICATE_OPERATION_NAME"
	CLI_UNSUPPORTED_PATH_TEMPLATE     diagCode = "CLI_UNSUPPORTED_PATH_TEMPLATE"
	CLI_UNSUPPORTED_COOKIE_PARAM      diagCode = "CLI_UNSUPPORTED_COOKIE_PARAM"
	CLI_UNSUPPORTED_QUERYSTRING_PARAM diagCode = "CLI_UNSUPPORTED_QUERYSTRING_PARAM"
	CLI_UNSUPPORTED_PARAM_STYLE       diagCode = "CLI_UNSUPPORTED_PARAM_STYLE"
	CLI_GET_HEAD_BODY_IGNORED         diagCode = "CLI_GET_HEAD_BODY_IGNORED"
	CLI_MIXED_2XX_RESPONSE            diagCode = "CLI_MIXED_2XX_RESPONSE"
)

func (d diagnostic) String() string {
	where := d.Pos.File
	if d.Pos.Line > 0 {
		where += fmt.Sprintf(":%d:%d", d.Pos.Line, d.Pos.Column)
	}
	if d.Location != "" {
		where = strings.TrimPrefix(where+" "+d.Location, " ")
	}
	if where != "" {
		where += ": "
	}
	return fmt.Sprintf("%s%s %s: %s", where, d.Severity, d.Code, d.Message)
}
func (d diagnostic) Error() string     { return d.String() }
func (e genConfigError) Error() string { return string(e) }

func readBounded(r io.Reader, limit int64, msg string) ([]byte, error) {
	var b bytes.Buffer
	if _, err := io.Copy(&b, io.LimitReader(r, limit+1)); err != nil {
		return nil, err
	}
	if int64(b.Len()) > limit {
		return nil, fmt.Errorf("%s (%d)", msg, limit)
	}
	return b.Bytes(), nil
}

func readFileBounded(path string, limit int64, msg string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readBounded(f, limit, msg)
}

func loadConfig(path string) (genConfig, error) {
	var cfg genConfig
	raw, err := readFileBounded(path, 1<<20, "config exceeds bytes limit")
	if err != nil {
		return cfg, err
	}
	data := bytes.TrimSpace(raw)
	if len(data) == 0 {
		return cfg, fmt.Errorf("empty config")
	}
	if data[0] == '{' {
		err = jsonv2.Unmarshal(data, &cfg, jsonv2.RejectUnknownMembers(true))
	} else {
		dec := yaml.NewDecoder(bytes.NewReader(data))
		dec.KnownFields(true)
		var extra any
		if err = dec.Decode(&cfg); err == nil && dec.Decode(&extra) != io.EOF {
			err = fmt.Errorf("config must contain exactly one YAML document")
		}
	}
	if err != nil {
		return cfg, fmt.Errorf("config %s: %w", path, err)
	}
	dir, err := absPath(filepath.Dir(path))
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
	case cfg.Mode != "" && cfg.Mode != modeSync && cfg.Mode != modeScaffold:
		return result, genConfigError(fmt.Sprintf("invalid --mode %q (valid choices: sync|scaffold)", cfg.Mode))
	case cfg.ErrorStrategy != "" && cfg.ErrorStrategy != errorStrategyNone && cfg.ErrorStrategy != errorStrategyUnion:
		return result, genConfigError(fmt.Sprintf("invalid --error-strategy %q (valid choices: none|union)", cfg.ErrorStrategy))
	case cfg.Mixed2xxStrategy != "" && cfg.Mixed2xxStrategy != mixed2xxOmit && cfg.Mixed2xxStrategy != mixed2xxSplit:
		return result, genConfigError(fmt.Sprintf("invalid --mixed-2xx %q (valid choices: omit|split)", cfg.Mixed2xxStrategy))
	}
	if cfg.Package == "" {
		cfg.Package = "sdk"
	}
	bundle, ds, loadFailed := loadAndLower(ctx, cfg)
	result.Diagnostics = ds
	if slices.ContainsFunc(ds, func(d diagnostic) bool { return d.Severity == severityError }) {
		if loadFailed {
			return result, fmt.Errorf("OpenAPI loading failed")
		}
		return result, fmt.Errorf("OpenAPI lowering failed")
	}
	var err error
	if result.Files, err = emitFiles(bundle, cfg.Package); err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	result.Sync, err = syncFiles(cfg.Output, result.Files, cfg.Mode, cfg.Check)
	return result, err
}
