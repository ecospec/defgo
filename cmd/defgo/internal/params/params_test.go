package params

import (
	"reflect"
	"strings"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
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
	for input, want := range map[string]string{"order_id": "orderId", "123": "n123", "": "value"} {
		if got := TemplateName(input); got != want {
			t.Errorf("TemplateName(%q): %s", input, got)
		}
	}
	for input, want := range map[string]string{"order_id": "order-id", "HTTP_api": "http-api", "": "shared"} {
		if got := KebabName(input, "shared"); got != want {
			t.Errorf("KebabName(%q): %s", input, got)
		}
	}
}

func TestModernPlanAndGlobalDeduplication(t *testing.T) {
	_, p, ds := Plan("/{id}", []Parameter{
		{Name: "id", In: "path", Shape: Scalar},
		{Name: "q", In: "query", Shape: Scalar},
		{Name: "tags", In: "query", Shape: Array, Required: true},
		{Name: "Accept", In: "header", Shape: Scalar, Required: true},
		{Name: "body", In: "query", Shape: Scalar},
		{Name: "q", In: "header", Shape: Scalar},
	}, true, diag.SourcePos{})
	if len(ds) > 0 {
		t.Fatalf("%+v %v", p, ds)
	}
	wantPath := []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID"}}
	wantQuery := []QueryFieldPlan{
		{PropName: "Q", WireName: "q"},
		{PropName: "Tags", WireName: "tags", Required: true},
		{PropName: "Body2", WireName: "body"},
	}
	wantHeaders := []HeaderParamPlan{
		{PropName: "Accept", WireName: "Accept", Required: true},
		{PropName: "Q2", WireName: "q"},
	}
	if !reflect.DeepEqual(p.PathParams, wantPath) || !reflect.DeepEqual(p.QueryFields, wantQuery) || !reflect.DeepEqual(p.Headers, wantHeaders) {
		t.Fatalf("plan = %+v", p)
	}
}

func TestImplicitPathParameters(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		parameters []Parameter
		want       []PathParamPlan
		wantWarn   diag.Code
	}{
		{name: "undeclared", path: "/orders/{order_id}", want: []PathParamPlan{{TemplateName: "orderId", RawName: "order_id", PropName: "OrderID"}}},
		{name: "repeated", path: "/{id}/{id}", want: []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID"}}},
		{name: "query is not path", path: "/{id}", parameters: []Parameter{{Name: "id", In: "query", Shape: Scalar}}, want: []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID2"}}},
		{name: "label fallback", path: "/{id}/{id}", parameters: []Parameter{{Name: "id", In: "path", Style: "label", Shape: Scalar}}, want: []PathParamPlan{{TemplateName: "id", RawName: "id", PropName: "ID", FallbackString: true}}, wantWarn: diag.CLI_UNSUPPORTED_PARAM_STYLE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, plan, ds := Plan(tc.path, tc.parameters, false, diag.SourcePos{})
			if tc.wantWarn == "" && len(ds) != 0 {
				t.Fatalf("unexpected diagnostics: %v", ds)
			}
			if tc.wantWarn != "" && (len(ds) != 1 || ds[0].Code != tc.wantWarn) {
				t.Fatalf("diagnostics = %v, want %s", ds, tc.wantWarn)
			}
			if !reflect.DeepEqual(plan.PathParams, tc.want) {
				t.Fatalf("plan: %+v", plan)
			}
		})
	}
	_, plan, ds := Plan("/{id}/{+invalid}", nil, false, diag.SourcePos{})
	if len(ds) != 1 || len(plan.PathParams) != 0 {
		t.Fatalf("invalid template synthesized parameters: %+v, %v", plan, ds)
	}
}

func TestLegacyStylesAndLocationsEmitWarnings(t *testing.T) {
	explodeFalse := false
	for _, tc := range []struct {
		name     string
		param    Parameter
		wantCode diag.Code
		wantPath bool
	}{
		{name: "cookie", param: Parameter{Name: "session", In: "cookie"}, wantCode: diag.CLI_UNSUPPORTED_COOKIE_PARAM},
		{name: "querystring", param: Parameter{Name: "filter", In: "querystring", MediaType: "application/x-www-form-urlencoded"}, wantCode: diag.CLI_UNSUPPORTED_QUERYSTRING_PARAM},
		{name: "pathLabel", param: Parameter{Name: "id", In: "path", Style: "label", Shape: Array}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE, wantPath: true},
		{name: "pathMatrix", param: Parameter{Name: "id", In: "path", Style: "matrix", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE, wantPath: true},
		{name: "pathJSON", param: Parameter{Name: "id", In: "path", MediaType: "application/json", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE, wantPath: true},
		{name: "queryPipe", param: Parameter{Name: "q", In: "query", Style: "pipeDelimited", Shape: Array}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "querySpace", param: Parameter{Name: "q", In: "query", Style: "spaceDelimited", Shape: Array}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "queryDeep", param: Parameter{Name: "q", In: "query", Style: "deepObject", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "queryExplodeFalse", param: Parameter{Name: "q", In: "query", Shape: Array, Explode: &explodeFalse}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "queryObject", param: Parameter{Name: "q", In: "query", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "queryJSON", param: Parameter{Name: "q", In: "query", MediaType: "application/json", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "headerStyle", param: Parameter{Name: "X", In: "header", Style: "form", Shape: Scalar}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "headerObject", param: Parameter{Name: "X", In: "header", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "headerContent", param: Parameter{Name: "X", In: "header", MediaType: "application/json", Shape: Object}, wantCode: diag.CLI_UNSUPPORTED_PARAM_STYLE},
		{name: "headerInvalidName", param: Parameter{Name: "Bad Header", In: "header", Shape: Scalar}, wantCode: diag.CLI_OPENAPI_INVALID},
		{name: "headerEmptyName", param: Parameter{Name: "", In: "header", Shape: Scalar}, wantCode: diag.CLI_OPENAPI_INVALID},
		{name: "location", param: Parameter{Name: "f", In: "fragment"}, wantCode: diag.CLI_OPENAPI_INVALID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/"
			if tc.param.In == "path" {
				path = "/{id}"
			}
			_, p, ds := Plan(path, []Parameter{tc.param}, false, diag.SourcePos{})
			if len(ds) != 1 || ds[0].Code != tc.wantCode || !strings.Contains(ds[0].Message, " ") {
				t.Fatalf("diagnostics = %v, want %s", ds, tc.wantCode)
			}
			if tc.wantPath {
				if len(p.PathParams) != 1 || !p.PathParams[0].FallbackString {
					t.Fatalf("expected fallback string path param: %+v", p.PathParams)
				}
			} else if len(p.PathParams) != 0 || len(p.Headers) != 0 || len(p.QueryFields) != 0 {
				t.Fatalf("unsupported parameter leaked into plan: %+v", p)
			}
		})
	}
}
