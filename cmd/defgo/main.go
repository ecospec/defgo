// Command defgo generates typed Go 1.27 SDKs from Swagger 2.0 and OpenAPI 3.0–3.2 specs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
)

var (
	version  = "dev"
	exitFunc = os.Exit
)

const (
	usage = `Usage: defgo <command>

Commands:
  generate   Generate a Go SDK from Swagger or OpenAPI
  version    Print the CLI version
  help       Show help for a command

Run 'defgo help <command>' for command details.
`
	generateUsage = `Usage: defgo generate [flags]

Flags:
  -c, --config <file>           YAML or JSON configuration file
  -i, --input <spec>            Local path or HTTP(S) URL of the input specification
  -o, --output <dir>            Output directory
      --pkg <name>              Go package name (default sdk)
  -m, --mode <mode>             sync or scaffold (default sync)
      --error-strategy <mode>   none or union (default none)
      --mixed-2xx <mode>        omit or split (default omit)
      --strict-required         Reject missing required response fields
      --check                   Check generated files without writing
  -h, --help                    Show this help
`
	versionUsage = "Usage: defgo version\n       defgo --version\n       defgo -version\n"
	helpUsage    = "Usage: defgo help [command]\n"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := runWithContext(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	exitFunc(code)
}

func run(args []string, stdout, stderr io.Writer) int {
	return runWithContext(context.Background(), args, stdout, stderr)
}

func runWithContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "generate":
		return generateCmd(ctx, args[1:], stdout, stderr)
	case "version", "--version", "-version":
		if len(args) == 2 && (args[1] == "-h" || args[1] == "--help") {
			fmt.Fprint(stdout, versionUsage)
			return 0
		}
		if len(args) != 1 {
			fmt.Fprint(stderr, versionUsage)
			return 2
		}
		info, _ := debug.ReadBuildInfo()
		fmt.Fprintln(stdout, "defgo", resolveVersion(version, info))
		return 0
	case "help", "-h", "--help":
		switch {
		case len(args) == 1:
			fmt.Fprint(stdout, usage)
			return 0
		case len(args) > 2:
			fmt.Fprint(stderr, helpUsage)
			return 2
		case args[1] == "generate", args[1] == "version":
			return runWithContext(ctx, []string{args[1], "--help"}, stdout, stderr)
		case args[1] == "help", args[1] == "-h", args[1] == "--help":
			fmt.Fprint(stdout, helpUsage)
			return 0
		}
		args[0] = args[1]
	}
	fmt.Fprintf(stderr, "defgo: unknown command %q\nRun 'defgo help' for usage.\n", args[0])
	return 2
}

func resolveVersion(override string, info *debug.BuildInfo) string {
	if override != "" && override != "dev" {
		return override
	}
	if info != nil && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

func generateCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("generate", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	var cfg, ov genConfig
	var config string
	set := map[string]func(){}
	bind := func(dst, src *string, a, b string) {
		for _, n := range []string{a, b} {
			if n != "" {
				fs.StringVar(src, n, "", "")
				set[n] = func() { *dst = *src }
			}
		}
	}
	bind(&config, &config, "c", "config")
	bind(&cfg.Input, &ov.Input, "i", "input")
	bind(&cfg.Output, &ov.Output, "o", "output")
	bind(&cfg.Mode, &ov.Mode, "m", "mode")
	bind(&cfg.Package, &ov.Package, "pkg", "")
	bind(&cfg.ErrorStrategy, &ov.ErrorStrategy, "error-strategy", "")
	bind(&cfg.Mixed2xxStrategy, &ov.Mixed2xxStrategy, "mixed-2xx", "")
	fs.BoolVar(&ov.StrictRequired, "strict-required", false, "")
	fs.BoolVar(&ov.Check, "check", false, "")
	set["strict-required"] = func() { cfg.StrictRequired = ov.StrictRequired }
	set["check"] = func() { cfg.Check = ov.Check }
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, generateUsage)
			return 0
		}
		fmt.Fprintf(stderr, "defgo: %v\nRun 'defgo help generate' for usage.\n", err)
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "defgo: unexpected arguments %q\n", fs.Args())
		return 2
	}
	if config != "" {
		var err error
		if cfg, err = loadConfig(config); err != nil {
			fmt.Fprintf(stderr, "defgo: %v\n", err)
			return 1
		}
	}
	fs.Visit(func(f *flag.Flag) { set[f.Name]() })
	result, err := generate(ctx, cfg)
	hasErr := false
	for _, d := range result.Diagnostics {
		fmt.Fprintln(stderr, d.String())
		hasErr = hasErr || d.Severity == severityError
	}
	if err != nil {
		if _, ok := errors.AsType[genConfigError](err); ok {
			fmt.Fprintf(stderr, "defgo: %v\n", err)
			return 2
		}
		if drift, ok := errors.AsType[*driftError](err); ok {
			fmt.Fprintf(stderr, "defgo: %v\nRun 'defgo generate' without --check to update generated files.\n", drift)
		} else if !hasErr {
			fmt.Fprintf(stderr, "defgo: %v\n", err)
		}
		return 1
	}
	if cfg.Check {
		fmt.Fprintf(stdout, "defgo: check passed (%d files checked, all up to date)\n", len(result.Sync.Unchanged))
		return 0
	}
	fmt.Fprintf(stdout, "defgo: %d generated files, %d written, %d unchanged, %d skipped, %d deleted\n", len(result.Files), len(result.Sync.Written), len(result.Sync.Unchanged), len(result.Sync.Skipped), len(result.Sync.Deleted))
	return 0
}
