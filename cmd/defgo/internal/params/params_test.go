package params

import (
	"github.com/defjs/defgo/cmd/defgo/internal/diag"
	"reflect"
	"strings"
	"testing"
)

func TestPathsAndNames(t *testing.T) {
	got, ds := ConvertPath("/orders/{order_id}/items/{item-id}", diag.SourcePos{})
	if got != "/orders/:orderId/items/:itemId" || len(ds) != 0 {
		t.Fatal(got, ds)
	}
	for _, path := range []string{"/{?q}", "/{+path}", "/{}", "/{{a}}", "/{x", "/x}", "/{a-b}/{a_b}", "/v{version}", "/{id}.json"} {
		_, ds := ConvertPath(path, diag.SourcePos{Line: 2, Column: 5})
		if len(ds) != 1 || ds[0].Code != diag.CLI_UNSUPPORTED_PATH_TEMPLATE || ds[0].Pos.Line != 2 {
			t.Fatal(path, ds)
		}
	}
	for input, want := range map[string]string{"get_order_id": "GetOrderID", "getURL": "GetURL", "HTTP_api": "HTTPAPI", "123": "N123", "": "Value"} {
		if got := GoName(input); got != want {
			t.Errorf("%s: %s", input, got)
		}
	}
}
func TestMinimalHelpers(t *testing.T) {
	_, p, ds := Plan("/{id}", []Parameter{{Name: "id", In: "path", Shape: Scalar}, {Name: "q", In: "query", Shape: Scalar}, {Name: "tags", In: "query", Shape: Array}, {Name: "Accept", In: "header", Shape: Scalar}}, false, false, diag.SourcePos{})
	if len(ds) > 0 || p.NeedsCustomQuery || len(CollectBundleHelpers([]*BuilderPlan{p})) != 0 || len(ResolveHelperClosure(nil)) != 0 {
		t.Fatalf("%+v %v", p, ds)
	}
	if !p.QueryFields[0].Explode {
		t.Fatal("query form must default to explode")
	}
}
func TestImplicitPathParameters(t *testing.T) {
	for _, tc := range []struct {
		name, path, wrapper string
		parameters          []Parameter
		want                []PathParamPlan
	}{
		{name: "undeclared", path: "/orders/{order_id}", want: []PathParamPlan{{TemplateName: "orderId", RawName: "order_id", PropName: "OrderID", Style: "simple"}}},
		{name: "repeated", path: "/{id}/{id}", want: []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID", Style: "simple"}}},
		{name: "query is not path", path: "/{id}", parameters: []Parameter{{Name: "id", In: "query"}}, want: []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID", Style: "simple"}}},
		{name: "explicit preserved", path: "/{id}/{id}", parameters: []Parameter{{Name: "id", In: "path", Style: "label"}}, want: []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID", Style: "label", NeedsSerializer: true}}},
		{name: "wrapper", path: "/{query}/{headers}/{body}/{path}", wrapper: "Path", want: []PathParamPlan{
			{TemplateName: "query", RawName: "query", PropName: "Query", Style: "simple"},
			{TemplateName: "headers", RawName: "headers", PropName: "Headers", Style: "simple"},
			{TemplateName: "body", RawName: "body", PropName: "Body", Style: "simple"},
			{TemplateName: "path", RawName: "path", PropName: "Path", Style: "simple"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, plan, ds := Plan(tc.path, tc.parameters, false, false, diag.SourcePos{})
			if len(ds) != 0 || plan.PathWrapperProp != tc.wrapper || !reflect.DeepEqual(plan.PathParams, tc.want) {
				t.Fatalf("plan: %+v, diagnostics: %v", plan, ds)
			}
		})
	}
	_, plan, ds := Plan("/{id}/{+invalid}", nil, false, false, diag.SourcePos{})
	if len(ds) != 1 || len(plan.PathParams) != 0 {
		t.Fatalf("invalid template synthesized parameters: %+v, %v", plan, ds)
	}
}
func TestStylesAndClosure(t *testing.T) {
	in := []Parameter{{Name: "path", In: "path", Style: "simple", Shape: Object}, {Name: "label", In: "path", Style: "label"}, {Name: "matrix", In: "path", Style: "matrix"}, {Name: "head", In: "header", Shape: Array, Required: true, Nullable: true}}
	for _, style := range []string{"form", "spaceDelimited", "pipeDelimited", "deepObject", "json"} {
		p := Parameter{Name: style, In: "query", Style: style, Shape: Object, Required: true}
		if style == "json" {
			p.Style = ""
			p.MediaType = "application/json"
		}
		in = append(in, p)
	}
	_, p, ds := Plan("/{path}/{label}/{matrix}", in, true, true, diag.SourcePos{})
	if len(ds) > 0 || p.PathWrapperProp != "Path" || !p.HeadersRequired || !p.QueryRequired || !p.BodyRequired || !p.NeedsCustomQuery {
		t.Fatalf("%+v %v", p, ds)
	}
	closure := ResolveHelperClosure(CollectBundleHelpers([]*BuilderPlan{p}))
	if len(closure) != 11 {
		t.Fatalf("closure %+v", closure)
	}
	seen := map[HelperID]bool{}
	for _, h := range closure {
		for _, dep := range h.Dependencies {
			if !seen[dep] {
				t.Fatalf("%s before %s", h.ID, dep)
			}
		}
		seen[h.ID] = true
	}
	ids := CollectBundleHelpers([]*BuilderPlan{p, p})
	if !reflect.DeepEqual(closure, ResolveHelperClosure(ids)) {
		t.Fatal("duplicate or nondeterministic helpers")
	}
	for _, where := range []string{"path", "header", "query"} {
		_, p, ds := Plan("/{x}", []Parameter{{Name: "x", In: where, MediaType: "application/json"}}, false, false, diag.SourcePos{})
		if len(ds) > 0 {
			t.Fatal(ds)
		}
		switch where {
		case "path":
			if !p.PathParams[0].IsJSONContent {
				t.Fatal(p)
			}
		case "header":
			if !p.Headers[0].IsJSONContent {
				t.Fatal(p)
			}
		case "query":
			if !p.QueryFields[0].IsJSONContent {
				t.Fatal(p)
			}
		}
	}
}
func TestUnsupportedAndQueryString(t *testing.T) {
	for _, tc := range []struct {
		media    string
		query    bool
		accepted bool
	}{{"application/x-www-form-urlencoded", false, true}, {"application/json", false, false}, {"application/x-www-form-urlencoded", true, false}} {
		in := []Parameter{{Name: "filter", In: "querystring", MediaType: tc.media, Required: true, Description: "filter"}, {Name: "session", In: "cookie"}}
		if tc.query {
			in = append(in, Parameter{Name: "q", In: "query"})
		}
		_, p, ds := Plan("/", in, false, false, diag.SourcePos{})
		if (p.QueryString != nil) != tc.accepted {
			t.Fatalf("%+v %+v", tc, p)
		}
		found := false
		for _, d := range ds {
			if d.Code == diag.CLI_UNSUPPORTED_QUERYSTRING_PARAM {
				found = true
			}
		}
		if found == tc.accepted {
			t.Fatal(ds)
		}
		if !strings.Contains(ds[len(ds)-1].String(), "COOKIE") {
			t.Fatal(ds)
		}
	}
}

func TestLegacyTabDelimiter(t *testing.T) {
	_, p, ds := Plan("/", []Parameter{{Name: "q", In: "query", Style: "tabDelimited", Shape: Array}}, false, false, diag.SourcePos{})
	if len(ds) > 0 || p.QueryFields[0].Delimiter != "\t" {
		t.Fatal(p, ds)
	}
	closure := ResolveHelperClosure(CollectBundleHelpers([]*BuilderPlan{p}))
	if len(closure) != 2 || closure[1].ID != HelperAppendDelimited {
		t.Fatal(closure)
	}
}
