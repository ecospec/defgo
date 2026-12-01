# M3.1 OpenAPI front end

This isolated Go 1.27 module implements loading and lowering; it does not yet
contain the M3.2 Go source emitter or a command-line executable. Always run Go
commands here with `GOWORK=off`; the parent workspace intentionally excludes it.

```go
spec, diagnostics := loader.Load(ctx, loader.LoadOptions{Input: "openapi.yaml"})
// A nil spec means loading failed. Diagnostics include source positions.
bundle, diagnostics := ir.Lower(spec, ir.LoweringOptions{StrictRequired: true})
```

The package dependency direction is `ir -> loader, params, scc`, with `diag`
shared by loader, params and ir. Parameter planning takes a small independent
input contract. No package depends on the parent defgo runtime; runtime type
names such as `defgo.Patch[T]` are metadata for the future emitter.

## libopenapi v0.45.1 decisions

- Use `GetSpecInfo()`, `BuildV2Model()` and `BuildV3Model()`. Model builders return
  one possibly joined error, not an error slice. Only typed circular-reference
  leaves are tolerated alongside a non-nil model; unrelated joined errors fail.
- Traverse `orderedmap.FromOldest()` to preserve authored order. `GetOperations()`
  includes standard methods, 3.2 `Query`, and `AdditionalOperations` in source order.
- Register component identities before expanding lazy `SchemaProxy` instances.
  References retain both the authored `Ref` and their target; resolved fields are
  available directly. Swagger definitions use canonical component-schema IDs.
  External reference identities are qualified by their source document.
- A bounded `RolodexFS` supplies local references on demand. Plain `fs.FS` gets
  wrapped and recursively indexed by this library version; the wrapper also
  assigns its root index to adapted files. Per-file `NewSchemaIndex` instances
  preserve external provenance and nested relative-reference context without
  implementing a separate reference resolver. The library's synthetic Swagger
  root index is recognized by identity rather than its `root.yaml` filename.
- HTTP document and reference requests share the injected client and context.
  Local/remote documents, references and inline input have a per-document byte
  limit (32 MiB by default). Remote references remain disabled unless requested.
- `go-yaml.LoadError.Mark` is already one-based. JSON input is checked with
  `encoding/json/v2` and `jsontext` for precise JSON offsets. YAML positions come
  from low-level nodes. Constraints are prose metadata, never tag options.
- Swagger body/form parameters become request content; `consumes` and `produces`
  inherit per operation. Legacy TSV has no OpenAPI 3 style: its internal
  `tabDelimited` plan retains a tab delimiter and uses `appendDelimited`.
- 3.2 SSE prefers `ItemSchema`; earlier versions use `Schema`. Discriminator
  mappings, component names and inline tag constants provide event names.

## Lowering contract

Operations are visited first, followed by otherwise unused components in `shared`.
Schema and operation identifiers are collision-safe. Include/exclude filters accept
operation IDs and exact uppercase `METHOD /path` selectors; exclusion wins.

Required/nullable fields carry four explicit states: values, required pointers,
optional pointers with `omitzero`, and optional `defgo.Patch[T]` with `omitzero`.
Schema refs and object fields retain nullability separately from declaration kind.
`StrictRequired` records required wire keys for M3.2; this milestone does not emit
unmarshal methods. Freeform values retain `jsontext.Value` rather than an empty
struct. Prefix items, literals, enum raw JSON, intersections, discriminated and
untagged unions are represented explicitly.

Tarjan analysis finds recursion in the full graph, then separately checks the
non-object/direct subgraph for illegal alias cycles. Direct struct fields and
intersection embeds inside recursive SCCs are promoted; slice/map elements and
existing pointer boundaries remain indirect. Unsupported alias cycles become
`jsontext.Value` with diagnostics. Eager order lists dependencies before callers
once promoted/indirect edges and replaced aliases are removed.

Mixed success responses default to an omitted output. Split mode produces a
companion `NoContent` operation with disjoint `SuccessStatuses`. Error schemas
are absent by default and collected from documented JSON errors in union mode.
Unsupported path templates omit their operation; unsupported cookie/querystring
parameters are omitted from both plans and input declarations. The parent runtime
only expands whole path segments, so embedded tokens are diagnosed as unsupported.

## Verification

Tests cover all four specification families, local/remote references, size limits,
source positions, cancellation, recursive declarations, plans and helper closure.
Run from this directory:

```sh
GOWORK=off go vet ./...
GOWORK=off go test -v -race ./...
```

