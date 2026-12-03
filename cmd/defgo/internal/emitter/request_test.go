package emitter

import (
	"go/token"
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/ir"
	"github.com/ecospec/defgo/cmd/defgo/internal/loader"
)

func TestOperationsDoNotEmitUtils(t *testing.T) {
	spec := &loader.Spec{Paths: []loader.Path{{Path: "/things/{id}", Operations: []loader.Operation{{Method: "GET", OperationID: "find", Parameters: []loader.Parameter{{Name: "q", In: "query", Schema: &loader.Schema{Types: []string{"string"}}}}}}}}}
	bundle, _ := ir.Lower(spec, ir.LoweringOptions{})
	files, err := Emit(bundle, Options{Package: "sdk"})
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

func TestRefType(t *testing.T) {
	for _, tc := range []struct {
		name string
		ref  *ir.SchemaRef
		want string
	}{
		{"nil", nil, "struct{}"},
		{"empty ref", &ir.SchemaRef{}, "jsontext.Value"},
		{"scalar", &ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "string"}}, "string"},
		{"component", &ir.SchemaRef{Decl: &ir.SchemaDecl{Name: "Item", ComponentName: "Item", Kind: ir.KindObject}}, "Item"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := refType(tc.ref); got != tc.want {
				t.Fatalf("refType() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOperationErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   *ir.Operation
		want string
	}{
		{
			name: "invalid SSE interface name",
			op:   &ir.Operation{Name: "bad-name", Method: "GET", PathTemplate: "/events", SSE: &ir.SSEOperation{}},
			want: "emitter:",
		},
		{
			name: "invalid SSE event struct",
			op: &ir.Operation{
				Name:         "Stream",
				Method:       "GET",
				PathTemplate: "/events",
				SSE: &ir.SSEOperation{Events: []ir.SSEEvent{{
					Name:   "msg",
					Schema: ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "bad type"}},
				}}},
			},
			want: "emitter:",
		},
		{
			name: "invalid operation declaration",
			op:   &ir.Operation{Name: "bad-name", Method: "GET", PathTemplate: "/x"},
			want: "emitter:",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := emission{used: map[string]bool{}}
			s := &source{fset: token.NewFileSet()}
			if err := e.operation(s, tc.op); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("operation() error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestOperationSSEAndHTTPBranches(t *testing.T) {
	strRef := ir.SchemaRef{Decl: &ir.SchemaDecl{Kind: ir.KindScalar, GoTypeHint: "string"}}
	payloadRef := ir.SchemaRef{Decl: &ir.SchemaDecl{Name: "Payload", ComponentName: "Payload", Kind: ir.KindObject}}
	errRef := &ir.SchemaRef{Decl: &ir.SchemaDecl{Name: "APIError", ComponentName: "APIError", Kind: ir.KindObject}}
	inRef := &ir.SchemaRef{Decl: &ir.SchemaDecl{Name: "FindInput", ComponentName: "FindInput", Kind: ir.KindObject}}

	for _, tc := range []struct {
		name     string
		op       *ir.Operation
		contains []string
	}{
		{
			name: "GET SSE text and JSON events with docs",
			op: &ir.Operation{
				Name:         "WatchEvents",
				Method:       "GET",
				PathTemplate: "/events",
				Description:  "Line one\nLine two",
				Mixed2xxNote: "Mixed 2xx note",
				ErrorSchema:  errRef,
				SSE: &ir.SSEOperation{Events: []ir.SSEEvent{
					{Name: "ping", Schema: strRef},
					{Name: "update", Schema: payloadRef},
				}},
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
			op: &ir.Operation{
				Name:         "CustomStream",
				Method:       "PUT",
				PathTemplate: "/stream",
				SSE:          &ir.SSEOperation{Events: []ir.SSEEvent{{Name: "tick", Schema: strRef}}},
			},
			contains: []string{
				`sse.Define[struct{}, CustomStreamEvent]("PUT", "/stream"`,
				`OnText("tick"`,
				`sse.WithMeta(map[string]any{"name": "CustomStream"})`,
			},
		},
		{
			name: "standard HTTP operation uses WithMeta without WithBuilder",
			op: &ir.Operation{
				Name:         "Find",
				Method:       "GET",
				PathTemplate: "/items/:id",
				InputSchema:  inRef,
				OutputSchema: &payloadRef,
			},
			contains: []string{
				`var Find = defgo.GET[FindInput, Payload]("/items/:id", defgo.WithMeta(map[string]any{"name": "Find"}))`,
			},
		},
		{
			name: "custom HTTP method uses defgo.Define",
			op: &ir.Operation{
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
			e := emission{used: map[string]bool{}}
			s := &source{fset: token.NewFileSet()}
			if err := e.operation(s, tc.op); err != nil {
				t.Fatalf("operation() error = %v", err)
			}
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
