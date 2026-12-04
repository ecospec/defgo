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

func TestAdversarialR2Codegen_AliasMapUnionAndCommaTags(t *testing.T) {
	spec := `openapi: 3.0.3
info:
  title: R2Codegen
  version: "1.0"
paths: {}
components:
  schemas:
    TagMap:
      type: object
      additionalProperties: { type: string }
    TagAlias:
      $ref: "#/components/schemas/TagMap"
    Base:
      type: object
      properties:
        count: { type: integer }
    CombinedAliasMap:
      allOf:
        - $ref: "#/components/schemas/Base"
        - $ref: "#/components/schemas/TagAlias"
    ChoiceA:
      type: object
      properties:
        count: { type: integer }
    ChoiceB:
      type: object
      properties:
        flag: { type: boolean }
    Choice:
      oneOf:
        - $ref: "#/components/schemas/ChoiceA"
        - $ref: "#/components/schemas/ChoiceB"
    DiscA:
      type: object
      properties:
        kind: { type: string }
        count: { type: integer }
    DiscB:
      type: object
      properties:
        kind: { type: string }
        flag: { type: boolean }
    DiscChoice:
      oneOf:
        - $ref: "#/components/schemas/DiscA"
        - $ref: "#/components/schemas/DiscB"
      discriminator:
        propertyName: kind
    CombinedUnionMap:
      allOf:
        - $ref: "#/components/schemas/Choice"
        - type: object
          additionalProperties: { type: string }
    CombinedDiscUnionMap:
      allOf:
        - $ref: "#/components/schemas/DiscChoice"
        - type: object
          additionalProperties: { type: string }
    CommaObj:
      type: object
      required: ["req,key"]
      properties:
        "req,key": { type: string }
        "meta,tag": { type: string }
      additionalProperties: { type: string }
    CommaAlt:
      type: object
      properties:
        "meta,tag": { type: string }
        other: { type: integer }
    CommaPoly:
      oneOf:
        - $ref: "#/components/schemas/CommaObj"
        - $ref: "#/components/schemas/CommaAlt"
      discriminator:
        propertyName: "meta,tag"
        mapping:
          obj: "#/components/schemas/CommaObj"
          alt: "#/components/schemas/CommaAlt"
`
	res, err := generate(context.Background(), genConfig{
		Inline:  []byte(spec),
		Input:   "inline.yaml",
		Output:  t.TempDir(),
		Package: "sdk",
	})
	if err != nil {
		t.Fatalf("generate failed: %v", err)
	}
	var content string
	for _, f := range res.Files {
		if f.Name == "schema_shared_gen.go" {
			content = string(f.Content)
		}
	}
	if strings.Contains(content, "jsonv2.Unmarshal(raw, &v.TagAlias)") || !strings.Contains(content, "if v.TagAlias != nil") {
		t.Fatalf("R2-CODEGEN-01: alias-to-map allOf broken:\n%s", content)
	}
	if strings.Contains(content, "jsonv2.Unmarshal(raw, &v.AdditionalProperties)") {
		t.Fatalf("R2-CODEGEN-02: union/discriminatedUnion allOf dropped knownKeys:\n%s", content)
	}
	if strings.Contains(content, "`json:\"meta,tag,omitzero\"`") || strings.Contains(content, "`json:\"\\\"meta,tag\\\"\"`") {
		t.Fatalf("R2-CODEGEN-04: invalid comma json tag emitted:\n%s", content)
	}

	runR2CodegenE2ECheck(t, spec, `package sdk
import (
	jsonv2 "encoding/json/v2"
	"strings"
	"testing"
)
func TestR2CodegenRuntimeRoundTrips(t *testing.T) {
	// R2-CODEGEN-01
	var zeroAlias CombinedAliasMap
	rawZero, err := jsonv2.Marshal(zeroAlias)
	if err != nil || string(rawZero) != "{}" {
		t.Fatalf("zero CombinedAliasMap marshal failed: %s err=%v", rawZero, err)
	}
	var gotAlias CombinedAliasMap
	if err := jsonv2.Unmarshal([]byte(`+"`"+`{"count":7,"env":"prod"}`+"`"+`), &gotAlias); err != nil {
		t.Fatalf("CombinedAliasMap unmarshal failed: %v", err)
	}
	if gotAlias.Base.Count == nil || *gotAlias.Base.Count != 7 || gotAlias.TagAlias["env"] != "prod" || len(gotAlias.TagAlias) != 1 {
		t.Fatalf("CombinedAliasMap mismatch: %+v", gotAlias)
	}

	// R2-CODEGEN-02
	var gotUnion CombinedUnionMap
	if err := jsonv2.Unmarshal([]byte(`+"`"+`{"count":42,"env":"prod"}`+"`"+`), &gotUnion); err != nil {
		t.Fatalf("CombinedUnionMap unmarshal failed: %v", err)
	}
	if ca, ok := gotUnion.Choice.Value.(ChoiceA); !ok || ca.Count == nil || *ca.Count != 42 || gotUnion.AdditionalProperties["env"] != "prod" || len(gotUnion.AdditionalProperties) != 1 {
		t.Fatalf("CombinedUnionMap mismatch: %+v", gotUnion)
	}
	var gotDisc CombinedDiscUnionMap
	if err := jsonv2.Unmarshal([]byte(`+"`"+`{"kind":"DiscB","flag":true,"env":"dev"}`+"`"+`), &gotDisc); err != nil {
		t.Fatalf("CombinedDiscUnionMap unmarshal failed: %v", err)
	}
	if db, ok := gotDisc.DiscChoice.Value.(DiscB); !ok || db.Flag == nil || !*db.Flag || gotDisc.AdditionalProperties["env"] != "dev" || len(gotDisc.AdditionalProperties) != 1 {
		t.Fatalf("CombinedDiscUnionMap mismatch: %+v", gotDisc)
	}

	// R2-CODEGEN-04
	mt := "obj"
	inObj := CommaObj{ReqKey: "rk1", MetaTag: &mt, AdditionalProperties: map[string]string{"req,key": "ignored", "extra": "v1"}}
	rawObj, err := jsonv2.Marshal(inObj)
	if err != nil {
		t.Fatalf("CommaObj marshal failed: %v", err)
	}
	if !strings.Contains(string(rawObj), `+"`"+`"meta,tag":"obj"`+"`"+`) || !strings.Contains(string(rawObj), `+"`"+`"req,key":"rk1"`+"`"+`) || !strings.Contains(string(rawObj), `+"`"+`"extra":"v1"`+"`"+`) {
		t.Fatalf("unexpected CommaObj JSON: %s", rawObj)
	}
	var poly CommaPoly
	if err := jsonv2.Unmarshal([]byte(`+"`"+`{"req,key":"rk2","skip":"before","meta,tag":"obj","extra":"e2"}`+"`"+`), &poly); err != nil {
		t.Fatalf("CommaPoly unmarshal obj failed: %v", err)
	}
	co, ok := poly.Value.(CommaObj)
	if !ok || co.ReqKey != "rk2" || co.MetaTag == nil || *co.MetaTag != "obj" || co.AdditionalProperties["extra"] != "e2" {
		t.Fatalf("CommaPoly obj mismatch: %#v", poly.Value)
	}
	var polyAlt CommaPoly
	if err := jsonv2.Unmarshal([]byte(`+"`"+`{"other":5,"meta,tag":"alt"}`+"`"+`), &polyAlt); err != nil {
		t.Fatalf("CommaPoly unmarshal alt failed: %v", err)
	}
	if ca, ok := polyAlt.Value.(CommaAlt); !ok || ca.Other == nil || *ca.Other != 5 {
		t.Fatalf("CommaPoly alt mismatch: %#v", polyAlt.Value)
	}
	var polyBad CommaPoly
	if err := jsonv2.Unmarshal([]byte(`+"`"+`{"meta,tag":"unknown"}`+"`"+`), &polyBad); err == nil {
		t.Fatal("expected unknown discriminator error")
	}
	if err := jsonv2.Unmarshal([]byte(`+"`"+`[]`+"`"+`), &polyBad); err == nil {
		t.Fatal("expected non-object error")
	}
	// Optional field nil omitted cleanly
	rawOmit, err := jsonv2.Marshal(CommaObj{ReqKey: "only"})
	if err != nil || string(rawOmit) != `+"`"+`{"req,key":"only"}`+"`"+` {
		t.Fatalf("CommaObj omitzero marshal mismatch: %s err=%v", rawOmit, err)
	}
}
`)
}
