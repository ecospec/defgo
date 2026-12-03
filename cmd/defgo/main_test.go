package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
)

func runCLI(t *testing.T, want int, args ...string) (string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if code := run(args, &stdout, &stderr); code != want {
		t.Fatalf("%q exited %d, want %d\nstdout: %s\nstderr: %s", args, code, want, &stdout, &stderr)
	}
	return stdout.String(), stderr.String()
}

func TestRunHelp(t *testing.T) {
	for _, tc := range []struct {
		args string
		want string
	}{
		{"help", "Usage: defgo <command>"},
		{"-h", "Usage: defgo <command>"},
		{"--help", "Usage: defgo <command>"},
		{"help generate", "Usage: defgo generate [flags]"},
		{"generate -h", "Usage: defgo generate [flags]"},
		{"generate --help", "Usage: defgo generate [flags]"},
		{"help version", "Usage: defgo version"},
		{"version -h", "Usage: defgo version"},
		{"version --help", "Usage: defgo version"},
		{"help -h", "Usage: defgo help [command]"},
		{"help --help", "Usage: defgo help [command]"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			stdout, stderr := runCLI(t, 0, strings.Fields(tc.args)...)
			if !strings.HasPrefix(stdout, tc.want+"\n") || stderr != "" {
				t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
			}
		})
	}
	stdout, _ := runCLI(t, 0, "help", "generate")
	for _, flag := range []string{"--input", "--output", "--mode", "--check"} {
		if !strings.Contains(stdout, flag) {
			t.Fatalf("missing %s in generate help:\n%s", flag, stdout)
		}
	}
}

func TestRunVersion(t *testing.T) {
	previous := version
	version = "v1.2.3"
	t.Cleanup(func() { version = previous })
	for _, arg := range []string{"version", "--version", "-version"} {
		stdout, stderr := runCLI(t, 0, arg)
		if stdout != "defgo v1.2.3\n" || stderr != "" {
			t.Fatalf("%s: stdout = %q, stderr = %q", arg, stdout, stderr)
		}
	}
}

func TestResolveVersion(t *testing.T) {
	release := &debug.BuildInfo{Main: debug.Module{Version: "v1.2.3"}}
	devel := &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}
	for _, tc := range []struct {
		name, override string
		info           *debug.BuildInfo
		want           string
	}{
		{"override", "v2.0.0", release, "v2.0.0"},
		{"module version", "", release, "v1.2.3"},
		{"default override", "dev", release, "v1.2.3"},
		{"development build", "dev", devel, "dev"},
		{"no module version", "", &debug.BuildInfo{}, "dev"},
		{"no build info", "", nil, "dev"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveVersion(tc.override, tc.info); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRunUsageErrors(t *testing.T) {
	for _, tc := range []struct {
		args string
		want string
	}{
		{"", "Usage: defgo <command>"},
		{"unknown", "defgo: unknown command \"unknown\"\nRun 'defgo help' for usage.\n"},
		{"openapi generate", "defgo: unknown command \"openapi\"\nRun 'defgo help' for usage.\n"},
		{"help unknown", "defgo: unknown command \"unknown\"\nRun 'defgo help' for usage.\n"},
		{"help generate extra", "Usage: defgo help [command]"},
		{"version extra", "Usage: defgo version"},
		{"generate", "missing -i/--input"},
		{"generate -i api.yaml", "missing -o/--output"},
		{"generate --unknown", "flag provided but not defined: -unknown"},
		{"generate --pkg", "flag needs an argument: -pkg"},
		{"generate --strict-required=invalid", "invalid boolean value \"invalid\" for -strict-required"},
		{"generate extra", "unexpected arguments [\"extra\"]"},
		{"generate -i x -o y --pkg bad-pkg", "invalid package name \"bad-pkg\""},
		{"generate -i x -o y --pkg for", "invalid package name \"for\""},
		{"generate -i x -o y --pkg _", "invalid package name \"_\""},
		{"generate -i x -o y --mode wrong", "invalid --mode \"wrong\" (valid choices: sync|scaffold)"},
		{"generate -i x -o y --error-strategy wrong", "invalid --error-strategy \"wrong\" (valid choices: none|union)"},
		{"generate -i x -o y --mixed-2xx wrong", "invalid --mixed-2xx \"wrong\" (valid choices: omit|split)"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			stdout, stderr := runCLI(t, 2, strings.Fields(tc.args)...)
			if stdout != "" || !strings.Contains(stderr, tc.want) {
				t.Fatalf("stdout = %q, stderr = %q, want stderr containing %q", stdout, stderr, tc.want)
			}
		})
	}
	config := filepath.Join(t.TempDir(), "missing.yaml")
	stdout, stderr := runCLI(t, 1, "generate", "-c", config)
	if stdout != "" || !strings.Contains(stderr, config) {
		t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
	}
}

func TestRunConfigFlagsAndCheck(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "api.yaml")
	output := filepath.Join(dir, "sdk")
	config := filepath.Join(dir, "config.yaml")
	writeTestFile(t, dir, "api.yaml", minimal)
	writeTestFile(t, dir, "config.yaml", "input: api.yaml\noutput: sdk\npkg: fromconfig\nstrict-required: true\ncheck: true\n")

	stdout, stderr := runCLI(t, 1, "generate", "--config", config)
	if stdout != "" || !strings.Contains(stderr, "generated files have drifted: request_default_gen.go\n") ||
		!strings.Contains(stderr, "Run 'defgo generate' without --check") {
		t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("check created the output directory: %v", err)
	}

	stdout, stderr = runCLI(t, 0, "generate", "-c", config, "--pkg", "sdk", "--strict-required=false", "--check=false")
	if stdout != "defgo: 1 generated files, 1 written, 0 unchanged, 0 skipped, 0 deleted\n" || stderr != "" {
		t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
	}
	stdout, stderr = runCLI(t, 0, "generate", "--input", input, "--output", output, "--pkg", "sdk", "--check")
	if stdout != "defgo: check passed (1 files checked, all up to date)\n" || stderr != "" {
		t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
	}

	generated := filepath.Join(output, "request_default_gen.go")
	data, err := os.ReadFile(generated)
	if err != nil || !bytes.Contains(data, []byte("package sdk")) {
		t.Fatal(string(data), err)
	}
	edited := append(data, []byte("\n// edited\n")...)
	if err := os.WriteFile(generated, edited, 0644); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, output, "stale_gen.go", "// Code generated by defgo; DO NOT EDIT.\n\npackage sdk\n")
	stdout, stderr = runCLI(t, 1, "generate", "-i", input, "-o", output, "--pkg", "sdk", "--check")
	if stdout != "" || !strings.Contains(stderr, "generated files have drifted: request_default_gen.go, stale_gen.go\n") ||
		!strings.Contains(stderr, "Run 'defgo generate' without --check") {
		t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
	}
	if after, err := os.ReadFile(generated); err != nil || !bytes.Equal(after, edited) {
		t.Fatalf("check rewrote %s: %v", generated, err)
	}
	if _, err := os.Stat(filepath.Join(output, "stale_gen.go")); err != nil {
		t.Fatalf("check removed stale file: %v", err)
	}
	runCLI(t, 0, "generate", "-i", input, "-o", output, "--pkg", "sdk", "-m", "sync", "--error-strategy", "none", "--mixed-2xx", "split")
	runCLI(t, 0, "generate", "-i", input, "-o", output, "--pkg", "sdk", "--mode", "scaffold")
}

func TestRunDiagnosticErrors(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, dir, "nan.yaml", minimal+"components:\n  schemas:\n    NonFinite: {const: .nan}\n")
	for _, tc := range []struct {
		input, want string
	}{
		{"missing.yaml", "error CLI_OPENAPI_LOAD:"},
		{"nan.yaml", "error CLI_OPENAPI_INVALID:"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			stdout, stderr := runCLI(t, 1, "generate", "-i", filepath.Join(dir, tc.input), "-o", dir)
			if stdout != "" || !strings.Contains(stderr, tc.want) || strings.Count(stderr, "\n") != 1 ||
				strings.Contains(stderr, "OpenAPI loading failed") || strings.Contains(stderr, "OpenAPI lowering failed") {
				t.Fatalf("stdout = %q, stderr = %q", stdout, stderr)
			}
		})
	}
}

func TestRunWithContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"generate", "-i", "api.yaml", "-o", t.TempDir()}
	if code := runWithContext(ctx, args, &stdout, &stderr); code != 1 || stdout.Len() != 0 || stderr.String() != "defgo: context canceled\n" {
		t.Fatalf("exit %d, stdout = %q, stderr = %q", code, &stdout, &stderr)
	}
}

func TestMainEntry(t *testing.T) {
	oldExit, oldArgs, oldStdout := exitFunc, os.Args, os.Stdout
	defer func() {
		exitFunc, os.Args, os.Stdout = oldExit, oldArgs, oldStdout
	}()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	code := -1
	exitFunc = func(c int) { code = c }
	os.Args = []string{"defgo", "version"}
	os.Stdout = w
	main()
	os.Stdout = oldStdout
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if _, err := out.ReadFrom(r); err != nil {
		t.Fatal(err)
	}
	if code != 0 || !strings.HasPrefix(out.String(), "defgo ") {
		t.Fatalf("code=%d, stdout=%q", code, out.String())
	}
}
