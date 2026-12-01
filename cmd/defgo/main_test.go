package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunUsage(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
	}{{nil, 2}, {[]string{"help"}, 0}, {[]string{"--help"}, 0}, {[]string{"version"}, 0}, {[]string{"unknown"}, 2}, {[]string{"openapi", "generate"}, 2}, {[]string{"openapi", "generate", "--help"}, 0}, {[]string{"openapi", "generate", "--unknown"}, 2}, {[]string{"openapi", "generate", "--strict-required=invalid"}, 2}, {[]string{"openapi", "generate", "extra"}, 2}, {[]string{"openapi", "generate", "-i", "x", "-o", "y", "--mode", "wrong"}, 2}, {[]string{"openapi", "generate", "-c", "missing.yaml"}, 1}} {
		var stdout, stderr bytes.Buffer
		if got := run(tc.args, &stdout, &stderr); got != tc.code {
			t.Fatalf("%v = %d want %d: %s", tc.args, got, tc.code, stderr.String())
		}
		if stdout.Len()+stderr.Len() == 0 {
			t.Fatal("no output", tc.args)
		}
	}
}
func TestRunConfigFlagsAndCheck(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "api.yaml")
	output := filepath.Join(dir, "sdk")
	if err := os.WriteFile(input, []byte("openapi: 3.1.0\ninfo: {title: Test, version: '1'}\npaths: {'/ping': {get: {operationId: ping, responses: {'204': {description: ok}}}}}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(config, []byte("input: api.yaml\noutput: sdk\npkg: fromconfig\nstrict-required: true\n"), 0644); err != nil {
		t.Fatal(err)
	}
	call := func(want int, args ...string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		if code := run(append([]string{"openapi", "generate"}, args...), &stdout, &stderr); code != want {
			t.Fatalf("exit %d want %d: %s", code, want, stderr.String())
		}
	}
	call(1, "--config", config, "--check")
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatal("check created directory")
	}
	call(0, "-c", config, "--pkg", "sdk", "--strict-required=false")
	call(0, "--input", input, "--output", output, "--pkg", "sdk", "--check")
	generated := filepath.Join(output, "request_default_gen.go")
	data, err := os.ReadFile(generated)
	if err != nil || !strings.Contains(string(data), "package sdk") {
		t.Fatal(string(data), err)
	}
	edited := append(data, []byte("\n// edited\n")...)
	if err := os.WriteFile(generated, edited, 0644); err != nil {
		t.Fatal(err)
	}
	call(1, "-i", input, "-o", output, "--pkg", "sdk", "--check")
	after, _ := os.ReadFile(generated)
	if !bytes.Equal(after, edited) {
		t.Fatal("check wrote")
	}
	call(0, "-i", input, "-o", output, "--pkg", "sdk", "-m", "sync", "--error-strategy", "none", "--mixed-2xx", "split")
	call(0, "-i", input, "-o", output, "--pkg", "sdk", "--mode", "scaffold")
	call(1, "-i", filepath.Join(dir, "missing"), "-o", output)
}
