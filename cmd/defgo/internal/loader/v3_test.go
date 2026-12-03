package loader

import (
	"strings"
	"testing"
)

func TestVersionsAndProvenance(t *testing.T) {
	for _, v := range []string{"openapi30", "openapi31", "openapi32"} {
		t.Run(v, func(t *testing.T) {
			s := fixture(t, v)
			if len(s.Schemas) == 0 || s.Schemas[0].Pos.Line == 0 || s.Paths[0].Operations[0].Pos.Column == 0 {
				t.Fatalf("%+v", s)
			}
			if v == "openapi32" {
				m := s.Paths[0].Operations[0].Responses[0].Content[0]
				if m.ItemSchema == nil || len(m.ItemSchema.OneOf) != 2 || m.Schema.Types[0] != "string" || s.Paths[1].Operations[0].Method != "QUERY" {
					t.Fatal(s.Paths)
				}
			}
			if v == "openapi31" {
				p := s.Schemas[0].Properties
				if !p[0].Schema.Nullable || !p[1].Schema.HasConst || p[1].Schema.Const != "ready" || !p[2].Schema.Nullable || len(p[4].Schema.PrefixItems) != 2 {
					t.Fatal(p)
				}
				if strings.Join(p[5].Schema.Constraints, ",") != "exclusiveMinimum: 1.5,exclusiveMaximum: 9.5" {
					t.Fatal(p[5])
				}
			}
		})
	}
}

func TestOpenAPI30WebhooksOperationsAndResponses(t *testing.T) {
	s := fixture(t, "openapi30")
	if !s.HasWebhooks || s.Version != "3.0.3" {
		t.Fatalf("expected webhooks on 3.0.3: %+v", s)
	}
	post := s.Paths[0].Operations[0]
	if post.OperationID != "getOrderID" || len(post.Tags) != 1 || post.Tags[0] != "Order API" {
		t.Fatalf("operation metadata: %+v", post)
	}
	if post.RequestBody == nil || !post.RequestBody.Required || len(post.Responses) != 3 {
		t.Fatalf("request/responses: %+v", post)
	}
}

func TestOpenAPI31ComponentOnlyAndDefaultResponse(t *testing.T) {
	componentOnly := "openapi: 3.1.0\ninfo: {title: T, version: '1'}\ncomponents:\n  schemas:\n    Item: {type: string}\n"
	s, ds := Load(t.Context(), LoadOptions{Inline: []byte(componentOnly)})
	if s == nil || len(ds) > 0 || len(s.Paths) != 0 || len(s.Schemas) != 1 || s.Schemas[0].ComponentName != "Item" {
		t.Fatalf("component-only spec: %+v, %v", s, ds)
	}

	withDefault := `openapi: 3.1.0
info: {title: T, version: '1'}
paths:
  /ping:
    get:
      responses:
        default:
          description: fallback
          content:
            application/json:
              schema: {type: string}
`
	s2, ds2 := Load(t.Context(), LoadOptions{Inline: []byte(withDefault)})
	if s2 == nil || len(ds2) > 0 || len(s2.Paths[0].Operations[0].Responses) != 1 || s2.Paths[0].Operations[0].Responses[0].Status != "default" {
		t.Fatalf("default response: %+v, %v", s2, ds2)
	}
}
