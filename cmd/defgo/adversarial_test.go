package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdversarialRT13BoundedFSTraversal(t *testing.T) {
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.yaml")
	if err := os.WriteFile(outsideFile, []byte("Secret:\n  type: string\n"), 0600); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "valid.yaml"), []byte("Ok: {type: string}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(root, "evil-link.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(root, "evil-dir")); err != nil {
		t.Fatal(err)
	}

	if err := os.Mkdir(filepath.Join(root, "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	bfs := &boundedFS{root: root, max: 1 << 20}
	for _, attack := range []string{"../" + filepath.Base(outsideDir) + "/secret.yaml", outsideFile, "evil-link.yaml", "evil-dir/secret.yaml", "sub"} {
		if _, err := bfs.Open(attack); err == nil {
			t.Fatalf("boundedFS.Open(%q) bypassed root confinement or directory check", attack)
		}
	}
	// Empty root resolves to current working directory safely and still blocks escaping outside.
	bfsEmpty := &boundedFS{root: "", max: 1 << 20}
	if _, err := bfsEmpty.Open(outsideFile); err == nil {
		t.Fatal("expected absolute outside path blocked with empty root")
	}
}

func TestAdversarialRT14CodegenSafety(t *testing.T) {
	spec := `openapi: 3.1.0
info: {title: Adversarial, version: "1.0"}
paths:
  "/../escape":
    get:
      operationId: escapeOp
      responses: {'200': {description: ok}}
  "/items?bad=1":
    get:
      operationId: queryInjectOp
      responses: {'200': {description: ok}}
  "//evil.com/p":
    get:
      operationId: schemeRelOp
      responses: {'200': {description: ok}}
  "/items":
    get:
      operationId: dupParams
      parameters:
        - {name: foo, in: query, schema: {type: string}}
        - {name: foo, in: header, schema: {type: string}}
        - {name: foo2, in: query, schema: {type: string}}
      responses: {'200': {description: ok}}
  "/stream":
    get:
      operationId: streamBadRef
      responses:
        '200':
          description: stream
          content:
            text/event-stream:
              schema:
                oneOf:
                  - $ref: '#/components/schemas/bad-event.v1'
components:
  schemas:
    bad-event.v1:
      type: object
      properties:
        msg: {type: string}
    FloatUntypedEnum:
      enum: [1, 1.5, 2.5]
    AliasEvent:
      $ref: '#/components/schemas/bad-event.v1'
    AllOfWithMap:
      allOf:
        - $ref: '#/components/schemas/bad-event.v1'
        - type: object
          additionalProperties: {type: string}
    AllOfAliasAndDup:
      allOf:
        - $ref: '#/components/schemas/AliasEvent'
        - $ref: '#/components/schemas/bad-event.v1'
        - $ref: '#/components/schemas/bad-event.v1'
        - $ref: '#/components/schemas/AllOfWithMap'
        - type: object
          additionalProperties: {type: string}
`
	res, err := generate(context.Background(), genConfig{
		Inline:         []byte(spec),
		Output:         t.TempDir(),
		Package:        "sdk",
		StrictRequired: true,
	})
	if err != nil {
		t.Fatalf("generate failed on RT-14 adversarial spec: %v", err)
	}
	// Unsafe paths must warn cleanly rather than emit dangerous runtime templates
	unsafeWarnings := 0
	for _, d := range res.Diagnostics {
		if d.Code == CLI_UNSUPPORTED_PATH_TEMPLATE {
			unsafeWarnings++
		}
	}
	if unsafeWarnings != 3 {
		t.Fatalf("expected 3 unsafe path diagnostics, got %d (%+v)", unsafeWarnings, res.Diagnostics)
	}
	joined := ""
	for _, f := range res.Files {
		joined += "\n" + string(f.Content)
	}
	if strings.Contains(joined, "type bad-event") || !strings.Contains(joined, "type BadEventV1 struct") {
		t.Fatalf("invalid Go identifier leaked or not sanitized:\n%s", joined)
	}
	if !strings.Contains(joined, "type FloatUntypedEnum float64") {
		t.Fatalf("float untyped enum must emit float64:\n%s", joined)
	}
	if !strings.Contains(joined, "AdditionalProperties map[string]string") {
		t.Fatalf("allOf + additionalProperties must emit named field:\n%s", joined)
	}
	if !strings.Contains(joined, "Foo ") || !strings.Contains(joined, "Foo2 ") || !strings.Contains(joined, "Foo22 ") {
		t.Fatalf("duplicate parameter names collided instead of generating distinct fields:\n%s", joined)
	}
}
