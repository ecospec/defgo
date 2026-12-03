package main

import (
	"encoding/json/jsontext"
	"strings"
	"testing"
)

func TestEmitErrorsAndSourceValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bundle *irBundle
		want   string
	}{
		{"duplicate operation", &irBundle{Schemas: []*schemaDecl{{Name: "X"}}, Operations: []*operationDef{{Name: "X"}}}, "duplicate declaration X"},
		{"invalid declaration", &irBundle{Schemas: []*schemaDecl{{Name: "bad-name"}}}, "schema_shared_gen.go"},
		{"invalid enum", &irBundle{Schemas: []*schemaDecl{{Name: "Enum", Kind: kindEnum, EnumValues: []enumMember{{GoName: "Value", Raw: jsontext.Value("(")}}}}}, "emitter:"},
		{"invalid operation", &irBundle{Operations: []*operationDef{{Name: "bad-op", Method: "GET", PathTemplate: "/"}}}, "emitter:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := emit(tc.bundle, "sdk"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
	s := &source{need: map[string]bool{}}
	s.doc("Pair doc.", []string{"minProperties: 1"})
	s.pf("type %s %s\n", "Pair", "struct{ A, B string }")
	data, err := s.format("sdk")
	if err != nil || !strings.Contains(string(data), "A, B string") || !strings.Contains(string(data), "// Remarks: OpenAPI constraints: minProperties: 1") {
		t.Fatalf("doc/format: %s, %v", data, err)
	}
	s.buf.WriteString("var bad =\n")
	if _, err := s.format("sdk"); err == nil || !strings.Contains(err.Error(), "emitter:") {
		t.Fatalf("invalid source did not fail with emitter prefix: %v", err)
	}
}

func TestEmitterInvalid(t *testing.T) {
	if _, err := emit(nil, "sdk"); err == nil {
		t.Fatal("nil")
	}
	for _, name := range []string{"", "_", "for", "bad-name"} {
		if _, err := emit(&irBundle{}, name); err == nil {
			t.Fatal(name)
		}
	}
	if _, err := emit(&irBundle{Schemas: []*schemaDecl{{Name: "X"}, {Name: "X"}}}, "sdk"); err == nil {
		t.Fatal("duplicate")
	}
}

func TestOperationsDoNotEmitUtils(t *testing.T) {
	inline := []byte("openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths:\n  /things/{id}:\n    get:\n      operationId: find\n      parameters:\n        - {name: q, in: query, schema: {type: string}}\n      responses:\n        '200': {description: ok}\n")
	bundle, ds, fatal := loadAndLower(t.Context(), genConfig{Inline: inline})
	if fatal || len(ds) > 0 {
		t.Fatal(ds)
	}
	files, err := emit(bundle, "sdk")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if file.Name == "util_gen.go" {
			t.Fatal("operation emitted unexpected util_gen.go")
		}
		if strings.Contains(string(file.Content), "WithBuilder") || strings.Contains(string(file.Content), "WithName") {
			t.Fatalf("%s contains forbidden builder/name option:\n%s", file.Name, file.Content)
		}
	}
}

func TestOperationErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   *operationDef
		want string
	}{
		{
			name: "invalid SSE interface name",
			op:   &operationDef{Name: "bad-name", Method: "GET", PathTemplate: "/events", SSEEvents: []sseEvent{{Name: "msg", Schema: &schemaDecl{Kind: kindScalar, GoTypeHint: "string"}}}},
			want: "emitter:",
		},
		{
			name: "invalid SSE event struct",
			op: &operationDef{
				Name:         "Stream",
				Method:       "GET",
				PathTemplate: "/events",
				SSEEvents: []sseEvent{{
					Name:   "msg",
					Schema: &schemaDecl{Kind: kindScalar, GoTypeHint: "bad type"},
				}},
			},
			want: "emitter:",
		},
		{
			name: "invalid operation declaration",
			op:   &operationDef{Name: "bad-name", Method: "GET", PathTemplate: "/x"},
			want: "emitter:",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &source{need: map[string]bool{}}
			emitOp(s, tc.op, map[string]bool{})
			if _, err := s.format("sdk"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("format() error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestOperationSSEAndHTTPBranches(t *testing.T) {
	strDecl := &schemaDecl{Kind: kindScalar, GoTypeHint: "string"}
	payloadDecl := &schemaDecl{Name: "Payload", ComponentName: "Payload", Kind: kindObject}
	errDecl := &schemaDecl{Name: "APIError", ComponentName: "APIError", Kind: kindObject}
	inDecl := &schemaDecl{Name: "FindInput", ComponentName: "FindInput", Kind: kindObject}

	for _, tc := range []struct {
		name     string
		op       *operationDef
		contains []string
	}{
		{
			name: "GET SSE text and JSON events with docs",
			op: &operationDef{
				Name:         "WatchEvents",
				Method:       "GET",
				PathTemplate: "/events",
				Description:  "Line one\nLine two",
				Mixed2xxNote: "Mixed 2xx note",
				ErrorSchema:  errDecl,
				SSEEvents: []sseEvent{
					{Name: "ping", Schema: strDecl},
					{Name: "update", Schema: payloadDecl},
				},
			},
			contains: []string{
				"// Line one",
				"// Line two",
				"// Mixed 2xx note",
				"// Errors decode into APIError",
				`sse.GET[struct{}, WatchEventsEvent]("/events"`,
				`OnText("ping"`,
				`OnJSON("update"`,
				`sse.WithEvents(`,
				`sse.WithMeta(map[string]any{"name": "WatchEvents"})`,
			},
		},
		{
			name: "custom method SSE uses sse.Define",
			op: &operationDef{
				Name:         "CustomStream",
				Method:       "PUT",
				PathTemplate: "/stream",
				SSEEvents:    []sseEvent{{Name: "tick", Schema: strDecl}},
			},
			contains: []string{
				`sse.Define[struct{}, CustomStreamEvent]("PUT", "/stream"`,
				`OnText("tick"`,
				`sse.WithMeta(map[string]any{"name": "CustomStream"})`,
			},
		},
		{
			name: "standard HTTP operation uses WithMeta without WithBuilder",
			op: &operationDef{
				Name:         "Find",
				Method:       "GET",
				PathTemplate: "/items/:id",
				InputSchema:  inDecl,
				OutputSchema: payloadDecl,
			},
			contains: []string{
				`var Find = defgo.GET[FindInput, Payload]("/items/:id", defgo.WithMeta(map[string]any{"name": "Find"}))`,
			},
		},
		{
			name: "custom HTTP method uses defgo.Define",
			op: &operationDef{
				Name:         "CustomOptions",
				Method:       "OPTIONS",
				PathTemplate: "/ping",
			},
			contains: []string{
				`var CustomOptions = defgo.Define[struct{}, struct{}]("OPTIONS", "/ping", defgo.WithMeta(map[string]any{"name": "CustomOptions"}))`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &source{need: map[string]bool{}}
			emitOp(s, tc.op, map[string]bool{})
			formatted, err := s.format("sdk")
			if err != nil {
				t.Fatalf("format() error = %v", err)
			}
			code := string(formatted)
			if strings.Contains(code, "WithBuilder") || strings.Contains(code, "WithName") {
				t.Fatalf("unexpected legacy option in:\n%s", code)
			}
			for _, want := range tc.contains {
				if !strings.Contains(code, want) {
					t.Fatalf("generated code missing %q:\n%s", want, code)
				}
			}
		})
	}
}

func TestSchemaInspectionEdges(t *testing.T) {
	plain := &schemaDecl{Kind: kindObject}
	strict := &schemaDecl{Kind: kindObject, StrictRequired: true, RequiredKeys: []string{"id"}}
	binary := &schemaDecl{Kind: kindScalar, GoTypeHint: "[]byte"}
	cycle := &schemaDecl{Kind: kindAlias}
	cycle.Alias = cycle
	for _, tc := range []struct {
		name string
		decl *schemaDecl
		want bool
	}{
		{"nil", nil, false}, {"plain", plain, false}, {"strict", strict, true}, {"scalar", binary, false},
		{"union", &schemaDecl{Kind: kindUnion}, true}, {"discriminated", &schemaDecl{Kind: kindDiscriminatedUnion}, true},
		{"empty alias", &schemaDecl{Kind: kindAlias}, false}, {"alias", &schemaDecl{Kind: kindAlias, Alias: strict}, true},
		{"cycle", cycle, true},
		{"empty intersection", &schemaDecl{Kind: kindIntersection}, false},
		{"plain intersection", &schemaDecl{Kind: kindIntersection, Members: []intersectionMember{{Schema: plain}}}, false},
		{"strict intersection", &schemaDecl{Kind: kindIntersection, Members: []intersectionMember{{Schema: strict}}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasJSONMethods(tc.decl, map[*schemaDecl]bool{}); got != tc.want {
				t.Fatalf("hasJSONMethods = %v, want %v", got, tc.want)
			}
		})
	}
}

func BenchmarkEmitFixtures(b *testing.B) {
	var bundles []*irBundle
	for _, name := range []string{"swagger", "openapi30", "openapi31", "openapi32"} {
		bundle, ds, fatal := loadAndLower(b.Context(), genConfig{
			Input:            "testdata/" + name + ".yaml",
			StrictRequired:   true,
			ErrorStrategy:    errorStrategyUnion,
			Mixed2xxStrategy: mixed2xxSplit,
		})
		if bundle == nil || fatal {
			b.Fatal(ds)
		}
		bundles = append(bundles, bundle)
	}
	b.ResetTimer()
	for b.Loop() {
		for _, bundle := range bundles {
			if _, err := emit(bundle, "sdk"); err != nil {
				b.Fatal(err)
			}
		}
	}
}
