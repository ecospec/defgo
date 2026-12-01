package openapi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const minimal = "openapi: 3.1.0\ninfo: {title: Test, version: '1'}\npaths: {'/ping': {get: {operationId: ping, responses: {'204': {description: ok}}}}}\n"

func TestConfigAndGenerate(t *testing.T) {
	for _, ext := range []string{"yaml", "json"} {
		t.Run(ext, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config."+ext)
			data := "input: api.yaml\noutput: sdk\npkg: example\nstrict-required: true\nerror-strategy: union\nmixed-2xx: split\n"
			if ext == "json" {
				data = `{"input":"api.yaml","output":"sdk","pkg":"example","strict-required":true,"error-strategy":"union","mixed-2xx":"split"}`
			}
			if err := os.WriteFile(path, []byte(data), 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "api.yaml"), []byte(minimal), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil || !cfg.StrictRequired || cfg.Input != filepath.Join(dir, "api.yaml") || cfg.Output != filepath.Join(dir, "sdk") {
				t.Fatal(cfg, err)
			}
			result, err := Generate(t.Context(), cfg)
			if err != nil || len(result.Files) != 1 || len(result.Sync.Written) != 1 {
				t.Fatal(result, err)
			}
			cfg.Check = true
			result, err = Generate(t.Context(), cfg)
			if err != nil || len(result.Sync.Unchanged) != 1 {
				t.Fatal(result, err)
			}
			cfg.Package = "changed"
			result, err = Generate(t.Context(), cfg)
			if _, ok := errors.AsType[*DriftError](err); !ok || len(result.Sync.Drifted) != 1 {
				t.Fatal(result, err)
			}
		})
	}
}

func TestLoadConfigReadAndDocumentErrors(t *testing.T) {
	if _, err := LoadConfig(t.TempDir()); err == nil {
		t.Fatal("accepted directory as config")
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("input: first.yaml\n---\ninput: second.yaml\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "exactly one YAML document") {
		t.Fatalf("multiple documents: %v", err)
	}
}
func TestInvalidConfigAndGeneration(t *testing.T) {
	for _, data := range []string{"", `{"oops":true}`, `{"input":`, "input: [broken", strings.Repeat(" ", (1<<20)+1)} {
		path := filepath.Join(t.TempDir(), "config")
		if err := os.WriteFile(path, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
	if _, err := LoadConfig(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("missing config")
	}
	for _, cfg := range []Config{{}, {Input: "x"}, {Inline: []byte(minimal), Output: t.TempDir(), Mode: "bad"}, {Inline: []byte("bad"), Output: t.TempDir()}, {Inline: []byte(minimal), Output: t.TempDir(), Package: "bad-pkg"}, {Inline: []byte(minimal), Output: t.TempDir(), ErrorStrategy: "bad"}} {
		if _, err := Generate(t.Context(), cfg); err == nil {
			t.Fatal("accepted", cfg)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Generate(ctx, Config{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := Generate(nil, Config{}); err == nil {
		t.Fatal("nil context")
	}
}
