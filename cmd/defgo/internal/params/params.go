// Package params plans OpenAPI parameters onto modern defgo wire bindings.
package params

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
)

type Shape string

const (
	Scalar Shape = "scalar"
	Array  Shape = "array"
	Object Shape = "object"
)

// Parameter is the small, schema-independent input contract for Plan.
type Parameter struct {
	Name, In, Style, MediaType, Description string
	Required, Nullable                      bool
	Explode                                 *bool
	Shape                                   Shape
	Pos                                     diag.SourcePos
}

type PathParamPlan struct {
	TemplateName, RawName, PropName string
	FallbackString                  bool
}

type QueryFieldPlan struct {
	PropName, WireName string
	Required           bool
}

type HeaderParamPlan struct {
	WireName, PropName string
	Required           bool
}

type BuilderPlan struct {
	PathParams  []PathParamPlan
	QueryFields []QueryFieldPlan
	Headers     []HeaderParamPlan
}

func words(s string) []string {
	rs := []rune(s)
	var out []string
	start := -1
	for i, r := range rs {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			if start >= 0 {
				out = append(out, string(rs[start:i]))
				start = -1
			}
			continue
		}
		if start < 0 {
			start = i
			continue
		}
		if unicode.IsUpper(r) && (unicode.IsLower(rs[i-1]) || (unicode.IsUpper(rs[i-1]) && i+1 < len(rs) && unicode.IsLower(rs[i+1]))) {
			out = append(out, string(rs[start:i]))
			start = i
		}
	}
	if start >= 0 {
		out = append(out, string(rs[start:]))
	}
	return out
}

// GoName produces an exported identifier, preserving common initialisms.
func GoName(s string) string {
	var b strings.Builder
	for _, w := range words(s) {
		upper := strings.ToUpper(w)
		switch upper {
		case "ID", "URL", "HTTP", "HTTPS", "API", "JSON", "XML", "UUID", "SSE":
			b.WriteString(upper)
		default:
			r := []rune(strings.ToLower(w))
			r[0] = unicode.ToUpper(r[0])
			b.WriteString(string(r))
		}
	}
	name := b.String()
	if name == "" {
		return "Value"
	}
	if unicode.IsDigit([]rune(name)[0]) {
		return "N" + name
	}
	return name
}

func TemplateName(s string) string {
	ws := words(s)
	if len(ws) == 0 {
		return "value"
	}
	name := strings.ToLower(ws[0])
	for _, w := range ws[1:] {
		r := []rune(strings.ToLower(w))
		r[0] = unicode.ToUpper(r[0])
		name += string(r)
	}
	if unicode.IsDigit([]rune(name)[0]) {
		name = "n" + name
	}
	return name
}

func KebabName(s, fallback string) string {
	ws := words(s)
	if len(ws) == 0 {
		return fallback
	}
	return strings.ToLower(strings.Join(ws, "-"))
}

// ConvertPath rejects URI-template operators and ambiguous normalized tokens.
func ConvertPath(path string, pos diag.SourcePos) (string, []diag.Diagnostic) {
	invalid := func() (string, []diag.Diagnostic) {
		return "", []diag.Diagnostic{{Code: diag.CLI_UNSUPPORTED_PATH_TEMPLATE, Severity: diag.SeverityWarning, Message: "unsupported or ambiguous path template", Location: path, Pos: pos}}
	}
	var b strings.Builder
	names := map[string]string{}
	for i := 0; i < len(path); {
		if path[i] == '}' || path[i] == ':' {
			return invalid()
		}
		if path[i] != '{' {
			b.WriteByte(path[i])
			i++
			continue
		}
		end := strings.IndexByte(path[i+1:], '}')
		if end < 0 {
			return invalid()
		}
		end += i + 1
		if (i > 0 && path[i-1] != '/') || (end+1 < len(path) && path[end+1] != '/') {
			return invalid()
		}
		raw := path[i+1 : end]
		if raw == "" {
			return invalid()
		}
		for _, r := range raw {
			if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '-' {
				return invalid()
			}
		}
		name := TemplateName(raw)
		if prior, ok := names[name]; ok && prior != raw {
			return invalid()
		}
		names[name] = raw
		b.WriteByte(':')
		b.WriteString(name)
		i = end + 1
	}
	return b.String(), nil
}

func validHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r <= 0x20 || r >= 0x7f || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r) {
			return false
		}
	}
	return true
}

// Plan returns a converted path and flat wire-tag plan. Legacy parameter styles
// and non-standard locations emit warnings; non-scalar or styled path params fall
// back to string so the generated path binding stays valid.
func Plan(path string, parameters []Parameter, hasBody bool, pos diag.SourcePos) (string, *BuilderPlan, []diag.Diagnostic) {
	converted, ds := ConvertPath(path, pos)
	if len(ds) == 0 {
		parameters = slices.Clone(parameters)
		for segment := range strings.SplitSeq(path, "/") {
			if raw, ok := strings.CutPrefix(segment, "{"); ok {
				raw = strings.TrimSuffix(raw, "}")
				if !slices.ContainsFunc(parameters, func(p Parameter) bool { return p.In == "path" && p.Name == raw }) {
					parameters = append(parameters, Parameter{Name: raw, In: "path", Style: "simple", Required: true, Shape: Scalar, Pos: pos})
				}
			}
		}
	}
	b := &BuilderPlan{}
	used := map[string]int{}
	if hasBody {
		used["Body"] = 1
	}
	allocProp := func(raw string) string {
		prop := GoName(raw)
		used[prop]++
		if used[prop] > 1 {
			prop += fmt.Sprint(used[prop])
		}
		return prop
	}
	for _, p := range parameters {
		warn := func(code diag.Code, msg string) {
			ds = append(ds, diag.Diagnostic{Code: code, Severity: diag.SeverityWarning, Message: msg, Location: p.In + " " + p.Name, Pos: p.Pos})
		}
		switch p.In {
		case "cookie":
			warn(diag.CLI_UNSUPPORTED_COOKIE_PARAM, "cookie parameter omitted")
		case "querystring":
			warn(diag.CLI_UNSUPPORTED_QUERYSTRING_PARAM, "querystring parameter omitted; use standard query parameters")
		case "path":
			style := p.Style
			if style == "" {
				style = "simple"
			}
			fallback := p.MediaType != "" || style != "simple" || p.Shape != Scalar
			if fallback {
				warn(diag.CLI_UNSUPPORTED_PARAM_STYLE, "legacy path parameter style or complex shape mapped to string")
			}
			b.PathParams = append(b.PathParams, PathParamPlan{
				TemplateName:   TemplateName(p.Name),
				RawName:        p.Name,
				PropName:       allocProp(p.Name),
				FallbackString: fallback,
			})
		case "header":
			if !validHeaderToken(p.Name) {
				warn(diag.CLI_OPENAPI_INVALID, "invalid header name: "+p.Name)
				continue
			}
			style := p.Style
			if style == "" {
				style = "simple"
			}
			if p.MediaType != "" || style != "simple" || p.Shape == Object {
				warn(diag.CLI_UNSUPPORTED_PARAM_STYLE, "unsupported legacy header style, content, or object parameter omitted")
				continue
			}
			b.Headers = append(b.Headers, HeaderParamPlan{WireName: p.Name, PropName: allocProp(p.Name), Required: p.Required})
		case "query":
			style := p.Style
			if style == "" {
				style = "form"
			}
			explode := style == "form"
			if p.Explode != nil {
				explode = *p.Explode
			}
			if p.MediaType != "" || style != "form" || p.Shape == Object || (p.Shape == Array && !explode) {
				warn(diag.CLI_UNSUPPORTED_PARAM_STYLE, "unsupported legacy query style, content, or complex parameter omitted")
				continue
			}
			b.QueryFields = append(b.QueryFields, QueryFieldPlan{WireName: p.Name, PropName: allocProp(p.Name), Required: p.Required})
		default:
			warn(diag.CLI_OPENAPI_INVALID, "unsupported parameter location: "+p.In)
		}
	}
	return converted, b, ds
}
