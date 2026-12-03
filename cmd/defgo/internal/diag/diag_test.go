package diag

import "testing"

func TestDiagnostic(t *testing.T) {
	d := Diagnostic{Code: CLI_OPENAPI_INVALID, Severity: SeverityError, Message: "bad schema", Location: "#/x", Pos: SourcePos{File: "api.yaml", Line: 7, Column: 3}}
	want := "api.yaml:7:3 #/x: error CLI_OPENAPI_INVALID: bad schema"
	if d.String() != want || d.Error() != want {
		t.Fatalf("got %q", d.String())
	}
	d.Pos = SourcePos{}
	d.Location = ""
	if d.String() != "error CLI_OPENAPI_INVALID: bad schema" {
		t.Fatal(d.String())
	}
	w := Diagnostic{Code: CLI_UNSUPPORTED_PARAM_STYLE, Severity: SeverityWarning, Message: "unsupported style"}
	if w.String() != "warning CLI_UNSUPPORTED_PARAM_STYLE: unsupported style" {
		t.Fatal(w.String())
	}
}
