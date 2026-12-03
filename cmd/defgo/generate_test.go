package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/fssync"
)

const minimal = "openapi: 3.1.0\ninfo: {title: Test, version: '1'}\npaths: {'/ping': {get: {operationId: ping, responses: {'204': {description: ok}}}}}\n"

func TestConfigAndGenerate(t *testing.T) {
	for _, ext := range []string{"yaml", "json"} {
		t.Run(ext, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config."+ext)
			data := `input: api.yaml
output: sdk
pkg: example
mode: sync
error-strategy: union
mixed-2xx: split
strict-required: true
check: true
include: [ping]
exclude: [other]
allow-remote-refs: true
max-bytes: 4096
`
			if ext == "json" {
				data = `{
  "input": "api.yaml", "output": "sdk", "pkg": "example", "mode": "sync",
  "error-strategy": "union", "mixed-2xx": "split", "strict-required": true,
  "check": true, "include": ["ping"], "exclude": ["other"],
  "allow-remote-refs": true, "max-bytes": 4096
}`
			}
			if err := os.WriteFile(path, []byte(data), 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "api.yaml"), []byte(minimal), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := loadConfig(path)
			want := genConfig{
				Input: filepath.Join(dir, "api.yaml"), Output: filepath.Join(dir, "sdk"), Package: "example",
				Mode: "sync", ErrorStrategy: "union", Mixed2xxStrategy: "split", StrictRequired: true,
				Check: true, Include: []string{"ping"}, Exclude: []string{"other"}, AllowRemoteRefs: true, MaxBytes: 4096,
			}
			if err != nil || !reflect.DeepEqual(cfg, want) {
				t.Fatalf("loadConfig = %+v, %v, want %+v", cfg, err, want)
			}
			cfg.Check = false
			result, err := generate(t.Context(), cfg)
			if err != nil || len(result.Files) != 1 || len(result.Sync.Written) != 1 {
				t.Fatal(result, err)
			}
			cfg.Check = true
			result, err = generate(t.Context(), cfg)
			if err != nil || len(result.Sync.Unchanged) != 1 {
				t.Fatal(result, err)
			}
			cfg.Package = "changed"
			result, err = generate(t.Context(), cfg)
			if _, ok := errors.AsType[*fssync.DriftError](err); !ok || len(result.Sync.Drifted) != 1 {
				t.Fatal(result, err)
			}
		})
	}
}

func TestLoadConfigHTTPInput(t *testing.T) {
	for _, input := range []string{"http://example.test/spec.yaml", "https://example.test/spec.json"} {
		dir := t.TempDir()
		writeTestFile(t, dir, "config.yaml", "input: "+input+"\noutput: sdk\n")
		cfg, err := loadConfig(filepath.Join(dir, "config.yaml"))
		if err != nil || cfg.Input != input || cfg.Output != filepath.Join(dir, "sdk") {
			t.Fatalf("loadConfig = %+v, %v, want input %s and output relative to %s", cfg, err, input, dir)
		}
	}
}

func TestLoadConfigReadAndDocumentErrors(t *testing.T) {
	if _, err := loadConfig(t.TempDir()); err == nil {
		t.Fatal("accepted directory as config")
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("input: first.yaml\n---\ninput: second.yaml\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), "exactly one YAML document") {
		t.Fatalf("multiple documents: %v", err)
	}
}
func TestInvalidConfigAndGeneration(t *testing.T) {
	for _, data := range []string{"", `{"oops":true}`, `{"input":`, "oops: true", "input: [broken", strings.Repeat(" ", (1<<20)+1)} {
		path := filepath.Join(t.TempDir(), "config")
		if err := os.WriteFile(path, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := loadConfig(path); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
	if _, err := loadConfig(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("missing config")
	}
	for _, cfg := range []genConfig{{}, {Input: "x"}, {Inline: []byte(minimal), Output: t.TempDir(), Mode: "bad"}, {Inline: []byte("bad"), Output: t.TempDir()}, {Inline: []byte(minimal), Output: t.TempDir(), Package: "bad-pkg"}, {Inline: []byte(minimal), Output: t.TempDir(), ErrorStrategy: "bad"}} {
		if _, err := generate(t.Context(), cfg); err == nil {
			t.Fatal("accepted", cfg)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := generate(ctx, genConfig{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := generate(nil, genConfig{}); err == nil {
		t.Fatal("nil context")
	}
}
