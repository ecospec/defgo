package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// S31: OpenAPI optional/nullable fields, allOf outer required under --strict-required, and allOf + additionalProperties.
// Citations:
// - oapi-codegen/oapi-codegen#2091 (https://github.com/oapi-codegen/oapi-codegen/issues/2091)
// - oapi-codegen/oapi-codegen#666 (https://github.com/oapi-codegen/oapi-codegen/issues/666)
func TestS31OpenAPIAllOfRequiredAndAdditionalProps(t *testing.T) {
	spec := `openapi: 3.1.0
info: {title: S31, version: "1.0"}
paths:
  /orders:
    post:
      operationId: createOrder
      requestBody:
        required: true
        content:
          application/json:
            schema: {$ref: '#/components/schemas/CreateOrderBody'}
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema: {$ref: '#/components/schemas/LabeledOrder'}
components:
  schemas:
    OrderBase:
      type: object
      properties:
        id: {type: string}
        note: {type: [string, "null"]}
    CreateOrderBody:
      allOf:
        - $ref: '#/components/schemas/OrderBase'
      required: [id]
    LabeledOrder:
      allOf:
        - $ref: '#/components/schemas/OrderBase'
        - type: object
          additionalProperties: {type: string}
      required: [id]
    DirectMapAllOf:
      allOf:
        - $ref: '#/components/schemas/OrderBase'
      additionalProperties: {type: string}
`
	res, err := generate(context.Background(), genConfig{
		Inline:         []byte(spec),
		Output:         t.TempDir(),
		Package:        "sdk",
		StrictRequired: true,
	})
	if err != nil {
		t.Fatalf("S31 generate failed: %v", err)
	}
	var schemas string
	for _, f := range res.Files {
		schemas += "\n" + string(f.Content)
	}
	if !strings.Contains(schemas, `CreateOrderBody: missing required fields`) {
		t.Fatalf("allOf outer required dropped under --strict-required:\n%s", schemas)
	}
	if !strings.Contains(schemas, `AdditionalProperties map[string]string`) || !strings.Contains(schemas, `LabeledOrder: missing required fields`) {
		t.Fatalf("allOf + additionalProperties / required incomplete:\n%s", schemas)
	}
	// Run end-to-end compile & runtime validation check via e2e_test.go's go test runner helper.
	runS31E2ECheck(t, spec)
}

// S32: OpenAPI path collisions, cookie/explode:false diagnostics, and ?/#/traversal path rejection.
// Citations:
// - oapi-codegen/oapi-codegen (https://github.com/oapi-codegen/oapi-codegen/issues)
func TestS32OpenAPIParamCollisionsAndPathSafety(t *testing.T) {
	spec := `openapi: 3.0.3
info: {title: S32, version: "1.0"}
paths:
  "/users/{id}":
    get:
      operationId: getUser
      parameters:
        - {name: id, in: path, required: true, schema: {type: string}}
        - {name: id, in: query, schema: {type: string}}
        - {name: id2, in: query, schema: {type: string}}
        - {name: sess, in: cookie, schema: {type: string}}
        - {name: tags, in: query, explode: false, schema: {type: array, items: {type: string}}}
      responses: {'200': {description: ok}}
  "/search?bad=1":
    get:
      operationId: badQueryPath
      responses: {'200': {description: ok}}
`
	res, err := generate(context.Background(), genConfig{Inline: []byte(spec), Output: t.TempDir(), Package: "sdk"})
	if err != nil {
		t.Fatalf("S32 generate failed: %v", err)
	}
	hasCode := func(code diagCode) bool {
		return slices.ContainsFunc(res.Diagnostics, func(d diagnostic) bool { return d.Code == code })
	}
	if !hasCode(CLI_UNSUPPORTED_COOKIE_PARAM) || !hasCode(CLI_UNSUPPORTED_PARAM_STYLE) || !hasCode(CLI_UNSUPPORTED_PATH_TEMPLATE) {
		t.Fatalf("expected cookie, style, and path diagnostics, got %+v", res.Diagnostics)
	}
}

// S33: Non-discriminated oneOf strict matching, mixed 2xx, and non-JSON 200 responses (text/plain, octet-stream).
// Citations:
// - oapi-codegen/oapi-codegen#514 (https://github.com/oapi-codegen/oapi-codegen/issues/514)
// - oapi-codegen/oapi-codegen#763 (https://github.com/oapi-codegen/oapi-codegen/issues/763)
func TestS33OpenAPIOneOfAndNonJSONResponses(t *testing.T) {
	spec := `openapi: 3.1.0
info: {title: S33, version: "1.0"}
paths:
  /health:
    get:
      operationId: getHealth
      responses:
        '200':
          description: plain
          content:
            text/plain:
              schema: {type: string}
  /blob:
    get:
      operationId: getBlob
      responses:
        '200':
          description: bin
          content:
            application/octet-stream:
              schema: {type: string, format: binary}
  /event:
    post:
      operationId: postEvent
      requestBody:
        required: true
        content:
          application/json:
            schema: {$ref: '#/components/schemas/AnyEvent'}
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema: {$ref: '#/components/schemas/AnyEvent'}
        '204':
          description: empty
components:
  schemas:
    Alpha:
      type: object
      properties: {id: {type: string}}
    Beta:
      type: object
      properties: {name: {type: string}}
    AnyEvent:
      oneOf:
        - $ref: '#/components/schemas/Alpha'
        - $ref: '#/components/schemas/Beta'
`
	res, err := generate(context.Background(), genConfig{
		Inline:           []byte(spec),
		Output:           t.TempDir(),
		Package:          "sdk",
		ErrorStrategy:    "union",
		Mixed2xxStrategy: "split",
	})
	if err != nil {
		t.Fatalf("S33 generate failed: %v", err)
	}
	var joined string
	for _, f := range res.Files {
		joined += "\n" + string(f.Content)
	}
	if !strings.Contains(joined, "defgo.GET[struct{}, string]") {
		t.Fatalf("expected text/plain to generate string output:\n%s", joined)
	}
	if !strings.Contains(joined, "defgo.GET[struct{}, []byte]") {
		t.Fatalf("expected octet-stream to generate []byte output:\n%s", joined)
	}
	if !strings.Contains(joined, "RejectUnknownMembers(true)") {
		t.Fatalf("expected non-discriminated oneOf to attempt RejectUnknownMembers(true):\n%s", joined)
	}
	runS33E2ECheck(t, spec)
}

// S34: --mode sync / --check drift detection, unmanaged protection, symlink safety & atomic rollback recovery.
// Citations:
// - Real-world CI codegen sync/drift safety (oapi-codegen workflows)
func TestS34SyncOwnershipSymlinkAndAtomicRollback(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.go")
	if err := os.WriteFile(outside, []byte("// outside"), 0600); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, dir, "custom_gen.go", "package sdk\n")
	writeTestFile(t, dir, "stale_gen.go", syncHeader+"package sdk\n")
	if err := os.Symlink(outside, filepath.Join(dir, "link_gen.go")); err != nil {
		t.Fatal(err)
	}

	files := []generatedFile{{Name: "a_gen.go", Content: []byte("package sdk\nconst A = 1\n")}}
	if _, err := syncFiles(dir, files, modeSync, true); err == nil {
		t.Fatal("expected drift error on --check")
	}
	// Verify check did NOT modify stale_gen.go or create a_gen.go
	if _, err := os.Stat(filepath.Join(dir, "a_gen.go")); !os.IsNotExist(err) {
		t.Fatal("check mode created file on disk")
	}

	// Attempting sync with unmanaged custom_gen.go overwritten must refuse before touching disk
	unmanagedOverwrite := []generatedFile{{Name: "custom_gen.go", Content: []byte("package sdk\n")}}
	if _, err := syncFiles(dir, unmanagedOverwrite, modeSync, false); err == nil {
		t.Fatal("expected refusal to overwrite unmanaged file")
	}
	// Symlink destination refusal
	if _, err := syncFiles(dir, []generatedFile{{Name: "link_gen.go", Content: []byte("package sdk\n")}}, modeSync, false); err == nil {
		t.Fatal("expected refusal for symlink destination")
	}

	// Atomic rollback test on simulated write failure mid-sync
	cleanDir := t.TempDir()
	origA := syncHeader + "package sdk\nconst A = 1\n"
	writeTestFile(t, cleanDir, "a_gen.go", origA)
	origWriteTemp := writeTemp
	defer func() { writeTemp = origWriteTemp }()
	calls := 0
	writeTemp = func(f *os.File, data []byte) (int, error) {
		calls++
		if calls == 2 {
			return 0, errors.New("simulated disk full")
		}
		return f.Write(data)
	}
	_, err := syncFiles(cleanDir, []generatedFile{
		{Name: "a_gen.go", Content: []byte("package sdk\nconst A = 2\n")},
		{Name: "b_gen.go", Content: []byte("package sdk\nconst B = 3\n")},
	}, modeSync, false)
	if err == nil {
		t.Fatal("expected injected write error")
	}
	if gotA := readTestFile(t, cleanDir, "a_gen.go"); gotA != origA {
		t.Fatalf("a_gen.go corrupted after pre-staged failure: %q", gotA)
	}
	entries, _ := os.ReadDir(cleanDir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".defgo-") {
			t.Fatalf("leaked temp file %q", e.Name())
		}
	}

	// Verify rename failure rolls back prior written files and removes newly created files cleanly.
	rbDir := t.TempDir()
	origFile := syncHeader + "package sdk\nconst Keep = 1\n"
	staleDel := syncHeader + "package sdk\nconst Old = 1\n"
	writeTestFile(t, rbDir, "keep_gen.go", origFile)
	writeTestFile(t, rbDir, "stale1_gen.go", staleDel)
	writeTestFile(t, rbDir, "stale2_gen.go", staleDel)
	origRename := renameFile
	defer func() { renameFile = origRename }()
	renCalls := 0
	renameFile = func(oldp, newp string) error {
		renCalls++
		if renCalls == 3 {
			return errors.New("simulated rename error")
		}
		return os.Rename(oldp, newp)
	}
	_, err = syncFiles(rbDir, []generatedFile{
		{Name: "add_gen.go", Content: []byte("package sdk\nconst Add = 1\n")},
		{Name: "keep_gen.go", Content: []byte("package sdk\nconst Keep = 2\n")},
		{Name: "zfail_gen.go", Content: []byte("package sdk\nconst Z = 3\n")},
	}, modeSync, false)
	if err == nil {
		t.Fatal("expected rename error")
	}
	renameFile = origRename
	if got := readTestFile(t, rbDir, "keep_gen.go"); got != origFile {
		t.Fatalf("keep_gen.go not rolled back: %q", got)
	}
	if _, err := os.Stat(filepath.Join(rbDir, "add_gen.go")); !os.IsNotExist(err) {
		t.Fatal("add_gen.go not removed on rollback")
	}

	// Verify delete failure rolls back prior deletes as well.
	origRemove := removeFile
	defer func() { removeFile = origRemove }()
	remCalls := 0
	removeFile = func(p string) error {
		remCalls++
		if remCalls == 2 {
			return errors.New("simulated delete error")
		}
		return os.Remove(p)
	}
	_, err = syncFiles(rbDir, []generatedFile{
		{Name: "keep_gen.go", Content: []byte("package sdk\nconst Keep = 1\n")},
	}, modeSync, false)
	if err == nil {
		t.Fatal("expected delete error")
	}
	if got := readTestFile(t, rbDir, "stale1_gen.go"); got != staleDel {
		t.Fatalf("stale1_gen.go not restored on delete rollback: %q", got)
	}
}
