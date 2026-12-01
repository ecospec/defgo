package main

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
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

func TestRunExportUsage(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{nil, 2, "--pkg is required"},
		{[]string{"--help"}, 0, "openapi export"},
		{[]string{"-h"}, 0, "openapi export"},
		{[]string{"--unknown"}, 2, "flag provided but not defined"},
		{[]string{"--pkg"}, 2, "flag needs an argument"},
		{[]string{"--pkg", ".", "extra"}, 2, "unexpected arguments"},
		{[]string{"--pkg", "./nonexistent-export-package"}, 1, "nonexistent-export-package"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(append([]string{"openapi", "export"}, tc.args...), &stdout, &stderr)
			if code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.want) {
				t.Fatalf("exit %d: %s%s", code, &stdout, &stderr)
			}
		})
	}
	var stdout, stderr bytes.Buffer
	if run([]string{"help"}, &stdout, &stderr) != 0 || !strings.Contains(stdout.String(), "defgo openapi export") {
		t.Fatal(&stdout, &stderr)
	}
}

func TestRunExportOutput(t *testing.T) {
	dir, _ := roundTripContracts(t)
	var stdout, stderr bytes.Buffer
	args := []string{"openapi", "export", "-p", ".", "--dir", dir, "--title", "CLI API", "--version", "2", "--description", "CLI description", "--server", "https://one.example.com", "--server", "https://two.example.com"}
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	var spec map[string]any
	if err := jsonv2.Unmarshal(stdout.Bytes(), &spec); err != nil {
		t.Fatal(err)
	}
	info := spec["info"].(map[string]any)
	if info["title"] != "CLI API" || info["version"] != "2" || info["description"] != "CLI description" || len(spec["servers"].([]any)) != 2 {
		t.Fatal(spec)
	}
	for _, flag := range []string{"-o", "--out"} {
		out := filepath.Join(t.TempDir(), "nested", "api.json")
		var fileStdout bytes.Buffer
		if code := run(append(args, flag, out), &fileStdout, &stderr); code != 0 {
			t.Fatalf("exit %d: %s", code, &stderr)
		}
		data, err := os.ReadFile(out)
		if err != nil || !bytes.Equal(data, stdout.Bytes()) || fileStdout.Len() != 0 {
			t.Fatalf("file output: %s %v", data, err)
		}
	}
	for _, writer := range []io.Writer{exportFailWriter{}, exportShortWriter{}} {
		stderr.Reset()
		if code := run(args, writer, &stderr); code != 1 || stderr.Len() == 0 {
			t.Fatalf("write failure: %d %s", code, &stderr)
		}
	}
}

type exportFailWriter struct{}

func (exportFailWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

type exportShortWriter struct{}

func (exportShortWriter) Write([]byte) (int, error) { return 0, nil }
