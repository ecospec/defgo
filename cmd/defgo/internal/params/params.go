// Package params plans parameter serialization without depending on schema IR.
package params

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/defjs/defgo/cmd/defgo/internal/diag"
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
	TemplateName, RawName, PropName, Style  string
	Explode, NeedsSerializer, IsJSONContent bool
}
type QueryFieldPlan struct {
	Delimiter                               string
	PropName, WireName, Style               string
	Explode, IsJSONContent, NeedsSerializer bool
}
type QueryStringPlan struct {
	PropName, MediaType string
	Required            bool
	Description         string
}
type HeaderParamPlan struct {
	WireName, PropName                                          string
	Required, Nullable, Explode, NeedsSerializer, IsJSONContent bool
}
type BuilderPlan struct {
	PathParams                                []PathParamPlan
	PathWrapperProp                           string
	HasQuery, QueryRequired, NeedsCustomQuery bool
	QueryFields                               []QueryFieldPlan
	QueryString                               *QueryStringPlan
	Headers                                   []HeaderParamPlan
	HeadersRequired, HasBody, BodyRequired    bool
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

// Plan returns a converted path and an emission plan. Unsupported parameters
// are omitted with diagnostics, so they cannot leak into generated inputs.
func Plan(path string, parameters []Parameter, hasBody, bodyRequired bool, pos diag.SourcePos) (string, *BuilderPlan, []diag.Diagnostic) {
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
	b := &BuilderPlan{HasBody: hasBody, BodyRequired: bodyRequired}
	hasQuery := false
	for _, p := range parameters {
		if p.In == "query" {
			hasQuery = true
		}
	}
	used := map[string]int{}
	for _, p := range parameters {
		warn := func(code diag.Code, msg string) {
			ds = append(ds, diag.Diagnostic{Code: code, Severity: diag.SeverityWarning, Message: msg, Location: p.In + " " + p.Name, Pos: p.Pos})
		}
		if p.In == "cookie" {
			warn(diag.CLI_UNSUPPORTED_COOKIE_PARAM, "cookie parameter omitted")
			continue
		}
		if p.In == "querystring" {
			if p.MediaType != "application/x-www-form-urlencoded" || hasQuery || b.QueryString != nil {
				warn(diag.CLI_UNSUPPORTED_QUERYSTRING_PARAM, "querystring requires form content and no query parameters")
				continue
			}
			b.QueryString = &QueryStringPlan{PropName: GoName(p.Name), MediaType: p.MediaType, Required: p.Required, Description: p.Description}
			b.HasQuery = true
			b.QueryRequired = p.Required
			continue
		}
		style := p.Style
		if style == "" {
			if p.In == "query" {
				style = "form"
			} else {
				style = "simple"
			}
		}
		explode := style == "form"
		if p.Explode != nil {
			explode = *p.Explode
		}
		isJSON := p.MediaType == "application/json" || strings.HasSuffix(p.MediaType, "+json")
		if p.MediaType != "" && !isJSON {
			warn(diag.CLI_OPENAPI_INVALID, "unsupported parameter content type: "+p.MediaType)
			continue
		}
		prop := GoName(p.Name)
		key := p.In + ":" + prop
		used[key]++
		if used[key] > 1 {
			prop += fmt.Sprint(used[key])
		}
		complex := p.Shape == Array || p.Shape == Object
		switch p.In {
		case "path":
			if style != "simple" && style != "label" && style != "matrix" {
				warn(diag.CLI_OPENAPI_INVALID, "unsupported path style: "+style)
				continue
			}
			switch prop {
			case "Query", "Headers", "Body", "Path":
				b.PathWrapperProp = "Path"
			}
			b.PathParams = append(b.PathParams, PathParamPlan{TemplateName: TemplateName(p.Name), RawName: p.Name, PropName: prop, Style: style, Explode: explode, NeedsSerializer: complex || style != "simple" || isJSON, IsJSONContent: isJSON})
		case "header":
			if style != "simple" {
				warn(diag.CLI_OPENAPI_INVALID, "unsupported header style: "+style)
				continue
			}
			b.Headers = append(b.Headers, HeaderParamPlan{WireName: p.Name, PropName: prop, Required: p.Required, Nullable: p.Nullable, Explode: explode, NeedsSerializer: complex || isJSON, IsJSONContent: isJSON})
			b.HeadersRequired = b.HeadersRequired || p.Required
		case "query":
			if isJSON {
				style = "json"
			}
			switch style {
			case "form", "spaceDelimited", "pipeDelimited", "tabDelimited", "deepObject", "json":
			default:
				warn(diag.CLI_OPENAPI_INVALID, "unsupported query style: "+style)
				continue
			}
			custom := style != "form" || !explode || p.Shape == Object
			delimiter := ""
			if style == "tabDelimited" {
				delimiter = "\t"
			}
			b.QueryFields = append(b.QueryFields, QueryFieldPlan{Delimiter: delimiter, PropName: prop, WireName: p.Name, Style: style, Explode: explode, IsJSONContent: isJSON, NeedsSerializer: custom})
			b.HasQuery = true
			b.QueryRequired = b.QueryRequired || p.Required
			b.NeedsCustomQuery = b.NeedsCustomQuery || custom
		default:
			warn(diag.CLI_OPENAPI_INVALID, "unsupported parameter location: "+p.In)
		}
	}
	return converted, b, ds
}
