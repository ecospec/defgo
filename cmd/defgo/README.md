# `defgo` CLI (`github.com/ecospec/defgo/cmd/defgo`)

Generate typed Go 1.27 SDKs from Swagger 2.0 and OpenAPI 3.0–3.2. The standalone
CLI keeps its OpenAPI and YAML parsing dependencies in a separate module and
builds without `github.com/ecospec/defgo`. Generated SDKs use the `defgo` runtime.

## Installation

```sh
go install github.com/ecospec/defgo/cmd/defgo@latest
```

To record the tool in your project's `go.mod`, run the following from your project.

```sh
go get -tool github.com/ecospec/defgo/cmd/defgo@latest
go tool defgo help
```

## Commands

```sh
defgo generate -i openapi.yaml -o ./sdk --pkg sdk
defgo generate -i openapi.yaml -o ./sdk --pkg sdk --check
defgo version
defgo help
defgo help generate
```

`generate` requires an input specification and an output directory. `version`,
`--version`, and `-version` print the CLI version. `help [command]` shows usage.
Use `-h` or `--help` for top-level help.

## Generate options

| Flag | YAML or JSON key | Behavior |
| --- | --- | --- |
| `-c`, `--config` | — | Load settings from a YAML or JSON file. |
| `-i`, `--input` | `input` | Read a YAML or JSON specification from a local file or an `http://` or `https://` URL. |
| `-o`, `--output` | `output` | Write generated files to this directory. |
| `--pkg` | `pkg` | Set the generated Go package name (default `sdk`). |
| `-m`, `--mode` | `mode` | `sync` (default) updates owned files and removes stale owned files. `scaffold` creates missing files and skips existing ones. |
| `--error-strategy` | `error-strategy` | `union` generates types for documented JSON error payloads. The default is `none`. |
| `--mixed-2xx` | `mixed-2xx` | When success responses mix bodies and empty responses, `split` emits separate operations and `omit` (default) omits the typed response body. |
| `--strict-required` | `strict-required` | Reject missing required fields when decoding generated models. |
| `--check` | `check` | Check for generated-file drift without writing. Drift exits with status 1. |
| `-h`, `--help` | — | Show generation options. |
| — | `max-bytes` | Limit the input specification and each referenced document, in bytes (default 32 MiB). |
| — | `allow-remote-refs` | Allow HTTP(S) `$ref` resolution (default `false`). |
| — | `include` | Limit generation to the listed operation IDs or `METHOD /path` selectors. |
| — | `exclude` | Omit listed operation IDs or `METHOD /path` selectors, including those matched by `include`. |

Explicit flags override config values. Relative `input` and `output` paths from
the config resolve from that file's directory. Paths passed as flags resolve from
the working directory. The CLI uses a 30-second timeout per HTTP request.

## Package layout

- `main.go` handles command dispatch, flags, and output.
- `generate.go` loads configuration and coordinates SDK generation.
- `internal/loader` loads specifications and references with bounded reads and `libopenapi`.
- `internal/params` plans path, query, and header bindings and reports unsupported parameters.
- `internal/scc`: Tarjan strongly connected component analysis for recursive schema graphs.
- `internal/ir`: Lowered intermediate representation and cycle handling.
- `internal/emitter`: Go 1.27 AST code emitter (`*T` + `omitzero`, `struct{}`, `*defgo.HTTPError`, `jsontext.Value`).
- `internal/fssync`: Ownership-header sync, stale-file cleanup, and `--check` drift detection.
- `internal/diag`: Source-located diagnostics.

## Verification

Run Go commands inside this module directory to verify it within its isolated module boundary:

```sh
go vet ./...
go fix -embedlit=false -stditerators=false -diff ./...
go test -count=1 -race -cover ./...
```
