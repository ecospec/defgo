// Package diag defines diagnostics shared by the loader and lowering passes.
package diag

import "fmt"

type Severity string

const (
	SeverityWarning Severity = "warning"
	SeverityError   Severity = "error"
)

type Code string

const (
	CLI_OPENAPI_LOAD                  Code = "CLI_OPENAPI_LOAD"
	CLI_OPENAPI_INVALID               Code = "CLI_OPENAPI_INVALID"
	CLI_UNSUPPORTED_NON_OBJECT_CYCLE  Code = "CLI_UNSUPPORTED_NON_OBJECT_CYCLE"
	CLI_UNSUPPORTED_WEBHOOKS          Code = "CLI_UNSUPPORTED_WEBHOOKS"
	CLI_DUPLICATE_OPERATION_NAME      Code = "CLI_DUPLICATE_OPERATION_NAME"
	CLI_UNSUPPORTED_PATH_TEMPLATE     Code = "CLI_UNSUPPORTED_PATH_TEMPLATE"
	CLI_UNSUPPORTED_COOKIE_PARAM      Code = "CLI_UNSUPPORTED_COOKIE_PARAM"
	CLI_UNSUPPORTED_QUERYSTRING_PARAM Code = "CLI_UNSUPPORTED_QUERYSTRING_PARAM"
	CLI_UNSUPPORTED_PARAM_STYLE       Code = "CLI_UNSUPPORTED_PARAM_STYLE"
	CLI_GET_HEAD_BODY_IGNORED         Code = "CLI_GET_HEAD_BODY_IGNORED"
	CLI_MIXED_2XX_RESPONSE            Code = "CLI_MIXED_2XX_RESPONSE"
)

type SourcePos struct {
	File         string
	Line, Column int
}
type Diagnostic struct {
	Code              Code
	Severity          Severity
	Message, Location string
	Pos               SourcePos
}

func (d Diagnostic) String() string {
	where := d.Pos.File
	if d.Pos.Line > 0 {
		where += fmt.Sprintf(":%d:%d", d.Pos.Line, d.Pos.Column)
	}
	if d.Location != "" {
		if where != "" {
			where += " "
		}
		where += d.Location
	}
	if where != "" {
		where += ": "
	}
	return fmt.Sprintf("%s%s %s: %s", where, d.Severity, d.Code, d.Message)
}
func (d Diagnostic) Error() string { return d.String() }
