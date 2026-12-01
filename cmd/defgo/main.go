package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"go/token"
	"io"
	"os"

	"github.com/defjs/defgo/cmd/defgo/openapi"
)

var version = "dev"

const usage = "Usage: defgo openapi generate [-c config] [-i input] [-o output] [--pkg sdk] [--mode sync|scaffold] [--error-strategy none|union] [--mixed-2xx omit|split] [--strict-required] [--check]\n       defgo openapi export --pkg package [--dir directory] [-o file] [--title title] [--version version] [--description description] [--server url]\n       defgo version\n       defgo help\n"

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "help" || args[0] == "--help" || args[0] == "-h") {
		fmt.Fprint(stdout, usage)
		return 0
	}
	if len(args) == 1 && args[0] == "version" {
		fmt.Fprintln(stdout, "defgo", version)
		return 0
	}
	if len(args) >= 2 && args[0] == "openapi" && args[1] == "export" {
		return runExport(args[2:], stdout, stderr)
	}
	if len(args) < 2 || args[0] != "openapi" || args[1] != "generate" {
		fmt.Fprint(stderr, usage)
		return 2
	}
	flags := flag.NewFlagSet("openapi generate", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var overrides openapi.Config
	var config string
	for _, name := range []string{"c", "config"} {
		flags.StringVar(&config, name, "", "configuration file")
	}
	for _, name := range []string{"i", "input"} {
		flags.StringVar(&overrides.Input, name, "", "OpenAPI input")
	}
	for _, name := range []string{"o", "output"} {
		flags.StringVar(&overrides.Output, name, "", "output directory")
	}
	for _, name := range []string{"m", "mode"} {
		flags.StringVar(&overrides.Mode, name, "", "sync or scaffold")
	}
	flags.StringVar(&overrides.Package, "pkg", "", "package name")
	flags.StringVar(&overrides.ErrorStrategy, "error-strategy", "", "none or union")
	flags.StringVar(&overrides.Mixed2xxStrategy, "mixed-2xx", "", "omit or split")
	flags.BoolVar(&overrides.StrictRequired, "strict-required", false, "reject missing required response fields")
	flags.BoolVar(&overrides.Check, "check", false, "check generated files without writing")
	if err := flags.Parse(args[2:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected arguments:", flags.Args())
		return 2
	}
	cfg := openapi.Config{}
	if config != "" {
		var err error
		cfg, err = openapi.LoadConfig(config)
		if err != nil {
			fmt.Fprintln(stderr, err)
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
	if cfg.Package != "" && (!token.IsIdentifier(cfg.Package) || cfg.Package == "_") {
		fmt.Fprintln(stderr, "invalid package name")
		return 2
	}
	if cfg.Input == "" || cfg.Output == "" {
		fmt.Fprintln(stderr, "input and output are required")
		return 2
	}
	if cfg.Mode != "" && cfg.Mode != "sync" && cfg.Mode != "scaffold" || cfg.ErrorStrategy != "" && cfg.ErrorStrategy != "none" && cfg.ErrorStrategy != "union" || cfg.Mixed2xxStrategy != "" && cfg.Mixed2xxStrategy != "omit" && cfg.Mixed2xxStrategy != "split" {
		fmt.Fprintln(stderr, "invalid generation strategy or mode")
		return 2
	}
	result, err := openapi.Generate(context.Background(), cfg)
	if result != nil {
		for _, d := range result.Diagnostics {
			fmt.Fprintln(stderr, d.String())
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "defgo: %d generated files, %d written, %d unchanged, %d skipped, %d deleted\n", len(result.Files), len(result.Sync.Written), len(result.Sync.Unchanged), len(result.Sync.Skipped), len(result.Sync.Deleted))
	return 0
}

func runExport(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("openapi export", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var cfg openapi.ExportConfig
	for _, name := range []string{"pkg", "p"} {
		flags.StringVar(&cfg.Package, name, "", "Go package pattern or directory (required)")
	}
	for _, name := range []string{"o", "out"} {
		flags.StringVar(&cfg.Output, name, "", "OpenAPI JSON output file (default stdout)")
	}
	flags.StringVar(&cfg.Dir, "dir", "", "working directory")
	flags.StringVar(&cfg.Title, "title", "", "OpenAPI title")
	flags.StringVar(&cfg.Version, "version", "", "OpenAPI version of the API")
	flags.StringVar(&cfg.Description, "description", "", "OpenAPI description")
	flags.Func("server", "server URL (repeatable)", func(value string) error { cfg.Servers = append(cfg.Servers, value); return nil })
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected arguments:", flags.Args())
		return 2
	}
	if cfg.Package == "" {
		fmt.Fprintln(stderr, "--pkg is required")
		return 2
	}
	result, err := openapi.Export(context.Background(), cfg)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if cfg.Output == "" {
		n, err := stdout.Write(result.JSON)
		if err == nil && n != len(result.JSON) {
			err = io.ErrShortWrite
		}
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	return 0
}
