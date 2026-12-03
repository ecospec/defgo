// Command defgo generates typed Go 1.27 SDKs from Swagger 2.0 and OpenAPI 3.0–3.2 specs.
//
// Usage:
//
//	defgo generate [flags]
//	defgo version
//	defgo help [command]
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

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/ecospec/defgo/cmd/defgo/internal/fssync"
)

var version = "dev"

const usage = `Usage: defgo <command>

Commands:
  generate   Generate a Go SDK from Swagger or OpenAPI
  version    Print the CLI version
  help       Show help for a command

Run 'defgo help <command>' for command details.
`

const generateUsage = `Usage: defgo generate [flags]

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

const versionUsage = "Usage: defgo version\n       defgo --version\n       defgo -version\n"
const helpUsage = "Usage: defgo help [command]\n"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := runWithContext(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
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
		return versionCmd(args[1:], stdout, stderr)
	case "help", "-h", "--help":
		return helpCmd(ctx, args[1:], stdout, stderr)
	default:
		return unknownCommand(args[0], stderr)
	}
}

func helpCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stdout, usage)
		return 0
	}
	if len(args) > 1 {
		fmt.Fprint(stderr, helpUsage)
		return 2
	}
	switch args[0] {
	case "generate":
		return generateCmd(ctx, []string{"--help"}, stdout, stderr)
	case "version":
		fmt.Fprint(stdout, versionUsage)
	case "help", "-h", "--help":
		fmt.Fprint(stdout, helpUsage)
	default:
		return unknownCommand(args[0], stderr)
	}
	return 0
}

func unknownCommand(command string, stderr io.Writer) int {
	fmt.Fprintf(stderr, "defgo: unknown command %q\nRun 'defgo help' for usage.\n", command)
	return 2
}

func versionCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(stdout, versionUsage)
		return 0
	}
	if len(args) != 0 {
		fmt.Fprint(stderr, versionUsage)
		return 2
	}
	info, _ := debug.ReadBuildInfo()
	fmt.Fprintln(stdout, "defgo", resolveVersion(version, info))
	return 0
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
	flags := flag.NewFlagSet("generate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Usage = func() {}
	var overrides genConfig
	var config string
	for _, name := range []string{"c", "config"} {
		flags.StringVar(&config, name, "", "")
	}
	for _, name := range []string{"i", "input"} {
		flags.StringVar(&overrides.Input, name, "", "")
	}
	for _, name := range []string{"o", "output"} {
		flags.StringVar(&overrides.Output, name, "", "")
	}
	for _, name := range []string{"m", "mode"} {
		flags.StringVar(&overrides.Mode, name, "", "")
	}
	flags.StringVar(&overrides.Package, "pkg", "", "")
	flags.StringVar(&overrides.ErrorStrategy, "error-strategy", "", "")
	flags.StringVar(&overrides.Mixed2xxStrategy, "mixed-2xx", "", "")
	flags.BoolVar(&overrides.StrictRequired, "strict-required", false, "")
	flags.BoolVar(&overrides.Check, "check", false, "")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, generateUsage)
			return 0
		}
		fmt.Fprintf(stderr, "defgo: %v\nRun 'defgo help generate' for usage.\n", err)
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "defgo: unexpected arguments %q\n", flags.Args())
		return 2
	}
	var cfg genConfig
	if config != "" {
		var err error
		cfg, err = loadConfig(config)
		if err != nil {
			fmt.Fprintf(stderr, "defgo: %v\n", err)
			return 1
		}
	}
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "i", "input":
			cfg.Input = overrides.Input
		case "o", "output":
			cfg.Output = overrides.Output
		case "m", "mode":
			cfg.Mode = overrides.Mode
		case "pkg":
			cfg.Package = overrides.Package
		case "error-strategy":
			cfg.ErrorStrategy = overrides.ErrorStrategy
		case "mixed-2xx":
			cfg.Mixed2xxStrategy = overrides.Mixed2xxStrategy
		case "strict-required":
			cfg.StrictRequired = overrides.StrictRequired
		case "check":
			cfg.Check = overrides.Check
		}
	})
	result, err := generate(ctx, cfg)
	hasErrorDiagnostic := false
	for _, d := range result.Diagnostics {
		fmt.Fprintln(stderr, d.String())
		hasErrorDiagnostic = hasErrorDiagnostic || d.Severity == diag.SeverityError
	}
	if err != nil {
		if _, ok := errors.AsType[genConfigError](err); ok {
			fmt.Fprintf(stderr, "defgo: %v\n", err)
			return 2
		}
		if drift, ok := errors.AsType[*fssync.DriftError](err); ok {
			fmt.Fprintf(stderr, "defgo: %v\nRun 'defgo generate' without --check to update generated files.\n", drift)
		} else if !hasErrorDiagnostic {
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
