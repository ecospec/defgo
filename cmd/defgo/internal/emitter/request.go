package emitter

import (
	"fmt"
	"strings"

	"github.com/ecospec/defgo/cmd/defgo/internal/ir"
)

func refType(r *ir.SchemaRef) string {
	if r == nil {
		return "struct{}"
	}
	return r.GoType()
}

func (e *emission) operation(s *source, op *ir.Operation) error {
	var b strings.Builder
	in, out := refType(op.InputSchema), refType(op.OutputSchema)
	fn := "defgo." + op.Method
	custom := false
	switch op.Method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE":
	default:
		fn = "defgo.Define"
		custom = true
	}
	eventMux := ""
	if op.SSE != nil {
		out = e.unique(op.Name + "Event")
		if err := s.add(fmt.Sprintf("type %s interface{is%s()}", out, out)); err != nil {
			return err
		}
		eventMux = "sse.NewEventMux[" + out + "]()"
		for i, event := range op.SSE.Events {
			typ := e.unique(fmt.Sprintf("%sEvent%d", op.Name, i+1))
			payload := event.Schema.GoType()
			if err := s.add(fmt.Sprintf("type %s struct { Value %s };func (%s) is%s(){}", typ, payload, typ, out)); err != nil {
				return err
			}
			if payload == "string" {
				eventMux += fmt.Sprintf(".OnText(%q,func(v string)%s{return %s{Value:v}})", event.Name, out, typ)
			} else {
				eventMux += fmt.Sprintf(".OnJSON(%q,func(v %s)%s{return %s{Value:v}})", event.Name, payload, out, typ)
			}
		}
		switch op.Method {
		case "GET", "POST":
			fn = "sse." + op.Method
			custom = false
		default:
			fn = "sse.Define"
			custom = true
		}
	}
	if op.Description != "" {
		for line := range strings.SplitSeq(op.Description, "\n") {
			fmt.Fprintln(&b, "// "+line)
		}
	}
	if op.Mixed2xxNote != "" {
		fmt.Fprintln(&b, "// "+op.Mixed2xxNote)
	}
	if op.ErrorSchema != nil {
		fmt.Fprintf(&b, "// Errors decode into %s via (*defgo.HTTPError).DecodeJSON.\n", op.ErrorSchema.GoType())
	}
	fmt.Fprintf(&b, "var %s = %s[%s,%s](", op.Name, fn, in, out)
	if custom {
		fmt.Fprintf(&b, "%q,", op.Method)
	}
	fmt.Fprintf(&b, "%q,", op.PathTemplate)
	pkgPrefix := "defgo"
	if op.SSE != nil {
		pkgPrefix = "sse"
		fmt.Fprintf(&b, "sse.WithEvents(%s),", eventMux)
	}
	fmt.Fprintf(&b, "%s.WithMeta(map[string]any{\"name\":%q}))\n", pkgPrefix, op.Name)
	return s.add(b.String())
}
