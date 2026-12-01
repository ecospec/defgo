// Package openapiexport describes typed defgo operations as OpenAPI 3.1 documents.
package openapiexport

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/bind"
	"github.com/defjs/defgo/sse"
	"github.com/defjs/defgo/ws"
)

const OpenAPIVersion = "3.1.0"
const WSExtensionKey = "x-defgo-ws"

type Server struct {
	URL         string `json:"url"`
	Description string `json:"description,omitzero"`
}

type DocumentOption func(*Document)

func WithDescription(desc string) DocumentOption { return func(d *Document) { d.description = desc } }
func WithServer(url string, description ...string) DocumentOption {
	server := Server{URL: url}
	if len(description) > 0 {
		server.Description = description[0]
	}
	return func(d *Document) { d.servers = append(d.servers, server) }
}

type operationOptions struct {
	summary, description string
	tags, subprotocols   []string
	deprecated           bool
	successStatus        int
	successSet           bool
	errorStatuses        []int
	events               []event
}
type event struct {
	name    string
	payload reflect.Type
}
type OperationOption func(*operationOptions)

func WithSummary(summary string) OperationOption {
	return func(o *operationOptions) { o.summary = summary }
}
func WithOperationDescription(desc string) OperationOption {
	return func(o *operationOptions) { o.description = desc }
}
func WithTags(tags ...string) OperationOption {
	tags = slices.Clone(tags)
	return func(o *operationOptions) { o.tags = slices.Clone(tags) }
}
func WithDeprecated(deprecated bool) OperationOption {
	return func(o *operationOptions) { o.deprecated = deprecated }
}
func WithSuccessStatus(status int) OperationOption {
	return func(o *operationOptions) { o.successStatus, o.successSet = status, true }
}
func WithErrorStatuses(statuses ...int) OperationOption {
	statuses = slices.Clone(statuses)
	return func(o *operationOptions) { o.errorStatuses = slices.Clone(statuses) }
}
func WithWSSubprotocols(protocols ...string) OperationOption {
	protocols = slices.Clone(protocols)
	return func(o *operationOptions) { o.subprotocols = slices.Clone(protocols) }
}
func SSEEvent[Payload any](name string) OperationOption {
	return func(o *operationOptions) { o.events = append(o.events, event{name, reflect.TypeFor[Payload]()}) }
}

type member struct {
	name  string
	value any
}
type orderedObject []member

func (o orderedObject) MarshalJSONTo(enc *jsontext.Encoder) error {
	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	for _, m := range o {
		if err := enc.WriteToken(jsontext.String(m.name)); err != nil {
			return err
		}
		if err := jsonv2.MarshalEncode(enc, m.value, jsonv2.Deterministic(true)); err != nil {
			return err
		}
	}
	return enc.WriteToken(jsontext.EndObject)
}

func (o orderedObject) get(name string) any {
	for _, m := range o {
		if m.name == name {
			return m.value
		}
	}
	return nil
}

// Document preserves registration order. Registration and serialization must not
// run concurrently; a failed registration leaves the document unchanged.
type Document struct {
	title, version, description string
	servers                     []Server
	paths                       orderedObject
	schemas                     *schemas
	operationIDs                map[string]bool
	websockets                  map[string]bool
}

func NewDocument(title, version string, opts ...DocumentOption) *Document {
	d := &Document{title: title, version: version, schemas: newSchemas(), operationIDs: map[string]bool{}, websockets: map[string]bool{}}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

func (d *Document) JSON() ([]byte, error) {
	if d == nil {
		return nil, errors.New("openapiexport: nil document")
	}
	return jsonv2.Marshal(d, jsontext.WithIndent("  "), jsonv2.Deterministic(true))
}

func (d *Document) WriteTo(w io.Writer) (int64, error) {
	data, err := d.JSON()
	if err != nil {
		return 0, err
	}
	if w == nil {
		return 0, errors.New("openapiexport: nil writer")
	}
	n, err := w.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return int64(n), err
}

func (d *Document) MarshalJSONTo(enc *jsontext.Encoder) error {
	if d == nil {
		return errors.New("openapiexport: nil document")
	}
	if d.title == "" || d.version == "" {
		return errors.New("openapiexport: title and version are required")
	}
	info := schema{"title": d.title, "version": d.version}
	if d.description != "" {
		info["description"] = d.description
	}
	root := orderedObject{{"openapi", OpenAPIVersion}, {"info", info}}
	if len(d.servers) > 0 {
		root = append(root, member{"servers", d.servers})
	}
	root = append(root, member{"paths", d.paths})
	if d.schemas != nil && len(d.schemas.components) > 0 {
		root = append(root, member{"components", schema{"schemas": d.schemas.components}})
	}
	return root.MarshalJSONTo(enc)
}

func AddRequest[In, Out, Err any](doc *Document, op *defgo.Request[In, Out, Err], opts ...OperationOption) error {
	if doc == nil || op == nil {
		return errors.New("openapiexport: nil document or operation")
	}
	return doc.add[In](op.Name(), op.Method(), op.Path(), op.Meta(), "http", reflect.TypeFor[Out](), reflect.TypeFor[Err](), nil, opts)
}
func AddRequest0[Out, Err any](doc *Document, op *defgo.Request0[Out, Err], opts ...OperationOption) error {
	if doc == nil || op == nil {
		return errors.New("openapiexport: nil document or operation")
	}
	return doc.add[defgo.NoBody](op.Name(), op.Method(), op.Path(), op.Meta(), "http", reflect.TypeFor[Out](), reflect.TypeFor[Err](), nil, opts)
}
func AddSSE[In, Event, Err any](doc *Document, op *sse.EventStreamOp[In, Event, Err], opts ...OperationOption) error {
	if doc == nil || op == nil {
		return errors.New("openapiexport: nil document or operation")
	}
	return doc.add[In](op.Name(), op.Method(), op.Path(), op.Meta(), "sse", reflect.TypeFor[Event](), reflect.TypeFor[Err](), nil, opts)
}
func AddSSE0[Event, Err any](doc *Document, op *sse.EventStreamOp0[Event, Err], opts ...OperationOption) error {
	if doc == nil || op == nil {
		return errors.New("openapiexport: nil document or operation")
	}
	return doc.add[defgo.NoBody](op.Name(), op.Method(), op.Path(), op.Meta(), "sse", reflect.TypeFor[Event](), reflect.TypeFor[Err](), nil, opts)
}
func AddWS[In, InMsg, OutMsg any](doc *Document, op *ws.WebSocketOp[In, InMsg, OutMsg], opts ...OperationOption) error {
	if doc == nil || op == nil {
		return errors.New("openapiexport: nil document or operation")
	}
	return doc.add[In](op.Name(), "GET", op.Path(), op.Meta(), "ws", reflect.TypeFor[OutMsg](), reflect.TypeFor[defgo.NoBody](), reflect.TypeFor[InMsg](), opts)
}
func AddWS0[InMsg, OutMsg any](doc *Document, op *ws.WebSocketOp0[InMsg, OutMsg], opts ...OperationOption) error {
	if doc == nil || op == nil {
		return errors.New("openapiexport: nil document or operation")
	}
	return doc.add[defgo.NoBody](op.Name(), "GET", op.Path(), op.Meta(), "ws", reflect.TypeFor[OutMsg](), reflect.TypeFor[defgo.NoBody](), reflect.TypeFor[InMsg](), opts)
}

func (d *Document) add[In any](name, method, path string, meta map[string]any, kind string, out, errType, incoming reflect.Type, opts []OperationOption) error {
	pt, err := defgo.CompilePathTemplate(path)
	if err != nil {
		return err
	}
	method = strings.ToUpper(method)
	switch method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE":
	default:
		return fmt.Errorf("openapiexport: unsupported HTTP method %q", method)
	}
	parts := strings.Split(path, "/")
	for i, part := range parts {
		if param, ok := strings.CutPrefix(part, ":"); ok {
			parts[i] = "{" + param + "}"
		}
	}
	normalized := "/" + strings.TrimPrefix(strings.Join(parts, "/"), "/")
	key := strings.ToLower(method)
	var item *orderedObject
	if existing := d.paths.get(normalized); existing != nil {
		item = existing.(*orderedObject)
	} else {
		item = new(orderedObject)
	}
	if kind == "ws" {
		if d.websockets[normalized] {
			return fmt.Errorf("openapiexport: duplicate WebSocket path %s", normalized)
		}
	} else if item.get(key) != nil {
		return fmt.Errorf("openapiexport: duplicate %s %s", method, normalized)
	}
	if name == "" {
		name = goName(kind + " " + method + " " + normalized)
		base := name
		for i := 2; d.operationIDs[name]; i++ {
			name = base + strconv.Itoa(i)
		}
	} else if d.operationIDs[name] {
		return fmt.Errorf("openapiexport: duplicate operationId %q", name)
	}
	o := operationOptions{}
	o.summary, _ = meta["summary"].(string)
	o.description, _ = meta["description"].(string)
	tags, _ := meta["tags"].([]string)
	o.tags = slices.Clone(tags)
	protocols, _ := meta["subprotocols"].([]string)
	o.subprotocols = slices.Clone(protocols)
	o.deprecated, _ = meta["deprecated"].(bool)
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.successSet && (o.successStatus < 200 || o.successStatus > 299) {
		return fmt.Errorf("openapiexport: invalid success status %d", o.successStatus)
	}
	for _, status := range o.errorStatuses {
		if status < 400 || status > 599 {
			return fmt.Errorf("openapiexport: invalid error status %d", status)
		}
	}
	registry := newSchemas()
	if d.schemas != nil {
		registry = d.schemas.clone()
	}
	parameters, body, err := registry.input[In](path, pt.Params(), method, kind, name)
	if err != nil {
		return err
	}
	operation := schema{"operationId": name}
	if o.summary != "" {
		operation["summary"] = o.summary
	}
	if o.description != "" {
		operation["description"] = o.description
	}
	if len(o.tags) > 0 {
		operation["tags"] = o.tags
	}
	if o.deprecated {
		operation["deprecated"] = true
	}
	if len(parameters) > 0 {
		operation["parameters"] = parameters
	}
	if body != nil {
		operation["requestBody"] = body
	}
	if kind == "ws" {
		extension := schema{"operationId": name}
		if len(o.subprotocols) > 0 {
			extension["subprotocols"] = o.subprotocols
		}
		for _, message := range []struct {
			name string
			typ  reflect.Type
		}{{"incoming", incoming}, {"outgoing", out}} {
			if message.typ == reflect.TypeFor[defgo.NoBody]() {
				continue
			}
			value, err := registry.messageSchema(message.typ)
			if err != nil {
				return err
			}
			extension[message.name] = value
		}
		operation["responses"] = schema{"101": schema{"description": "Switching Protocols"}}
		operation[WSExtensionKey] = extension
		if item.get("get") != nil {
			// Keep handshake parameters with the extension rather than changing the HTTP operation.
			if len(parameters) > 0 {
				extension["parameters"] = parameters
			}
			*item = append(*item, member{WSExtensionKey, extension})
		} else {
			*item = append(*item, member{"get", operation})
		}
	} else {
		responses, err := registry.responses(out, errType, kind, name, o)
		if err != nil {
			return err
		}
		operation["responses"] = responses
		*item = append(*item, member{key, operation})
	}
	if d.paths.get(normalized) == nil {
		d.paths = append(d.paths, member{normalized, item})
	}
	d.schemas = registry
	if d.operationIDs == nil {
		d.operationIDs = map[string]bool{}
	}
	d.operationIDs[name] = true
	if kind == "ws" {
		if d.websockets == nil {
			d.websockets = map[string]bool{}
		}
		d.websockets[normalized] = true
	}
	return nil
}

func optionalBody(t reflect.Type) bool {
	_, patch := patchType(t)
	return t.Kind() == reflect.Pointer || patch
}
func optionalParam(t reflect.Type) bool {
	return optionalBody(t) || t.Kind() == reflect.Slice || t.Kind() == reflect.Map
}

func hasBindTags(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	if t.Kind() == reflect.Pointer {
		return hasBindTags(t.Elem(), seen)
	}
	if t.Kind() != reflect.Struct {
		return false
	}
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Tag.Get("defgo") == "-" {
			continue
		}
		for _, tag := range []string{"path", "query", "header", "cookie", "body"} {
			if _, ok := f.Tag.Lookup(tag); ok {
				return true
			}
		}
		if f.Anonymous && hasBindTags(f.Type, seen) {
			return true
		}
	}
	return false
}

func (s *schemas) paramSchema(t reflect.Type) (schema, error) {
	var err error
	t, err = indirect(t)
	if err != nil {
		return nil, err
	}
	if inner, patch := patchType(t); patch {
		return s.paramSchema(inner)
	}
	if t.Kind() == reflect.Slice {
		item, err := s.schema(t.Elem())
		if err != nil {
			return nil, err
		}
		return schema{"type": "array", "items": item}, nil
	}
	return s.schema(t)
}

func parameter(name, location string, required bool, value schema) schema {
	return schema{"name": name, "in": location, "required": required, "schema": value}
}
func requestBody(media string, value schema, required bool) schema {
	return schema{"required": required, "content": schema{media: schema{"schema": value}}}
}

func (s *schemas) input[In any](path string, pathParams []string, method, kind, name string) ([]schema, schema, error) {
	t := reflect.TypeFor[In]()
	if t == reflect.TypeFor[defgo.NoBody]() {
		return s.unbound(t, pathParams, method, kind)
	}
	meta, err := bind.Describe[In](path)
	tagged := hasBindTags(t, map[reflect.Type]bool{})
	if err != nil {
		if tagged {
			return nil, nil, err
		}
		return s.unbound(t, pathParams, method, kind)
	}
	// JSON tags alone describe ordinary query fields on a bodyless operation.
	if !tagged && (method == "GET" || method == "HEAD" || kind == "ws") {
		return s.unbound(t, pathParams, method, kind)
	}
	var parameters []schema
	for _, param := range meta.Params {
		value, err := s.paramSchema(param.Type)
		if err != nil {
			return nil, nil, err
		}
		parameters = append(parameters, parameter(param.Name, string(param.Location), param.Location == bind.ParamPath || !param.OmitZero && !optionalParam(param.Type), value))
	}
	if meta.Body.Kind == bind.BodyNone {
		return parameters, nil, nil
	}
	if kind == "ws" {
		return nil, nil, errors.New("openapiexport: WebSocket handshake cannot have a body")
	}
	required := !meta.Body.OmitZero && !optionalBody(meta.Body.Type)
	media := "application/json"
	var value schema
	switch meta.Body.Kind {
	case bind.BodyJSON:
		if meta.Body.Projected {
			value, err = s.objectRef(meta.Body.Type, goName(name)+"Body")
		} else {
			value, err = s.schema(meta.Body.Type)
		}
	case bind.BodyMultipart:
		media, value = "multipart/form-data", formSchema()
	case bind.BodyStream:
		media, value = "application/octet-stream", binarySchema()
	case bind.BodyRaw:
		media, value, err = s.bodyMedia(meta.Body.Type)
	}
	if err != nil {
		return nil, nil, err
	}
	return parameters, requestBody(media, value, required), nil
}

func (s *schemas) unbound(t reflect.Type, pathParams []string, method, kind string) ([]schema, schema, error) {
	base, err := indirect(t)
	if err != nil {
		return nil, nil, err
	}
	var members []jsonField
	// Raw wrappers have implementation fields, not request parameters.
	raw := base == reflect.TypeFor[defgo.NoBody]() || base == reflect.TypeFor[defgo.StreamBody]() || base == reflect.TypeFor[defgo.MultipartBody]()
	if base.Kind() == reflect.Struct && !raw {
		members, _, err = fields(base)
		if err != nil {
			return nil, nil, err
		}
	}
	var parameters []schema
	matched := map[string]bool{}
	for _, name := range pathParams {
		if matched[name] {
			continue
		}
		value := schema{"type": "string"}
		for _, f := range members {
			if strings.EqualFold(f.field.Name, name) || strings.EqualFold(f.name, name) {
				value, err = s.paramSchema(f.field.Type)
				if err != nil {
					return nil, nil, err
				}
				matched[f.name] = true
				break
			}
		}
		parameters = append(parameters, parameter(name, "path", true, value))
		matched[name] = true
	}
	if base == reflect.TypeFor[defgo.NoBody]() {
		return parameters, nil, nil
	}
	if kind != "ws" && (method == "POST" || method == "PUT" || method == "PATCH" || method == "DELETE") {
		media, value, err := s.bodyMedia(t)
		if err != nil {
			return nil, nil, err
		}
		return parameters, requestBody(media, value, !optionalBody(t)), nil
	}
	for _, f := range members {
		if matched[f.name] || f.field.Tag.Get("defgo") == "-" {
			continue
		}
		value, err := s.paramSchema(f.field.Type)
		if err != nil {
			return nil, nil, err
		}
		parameters = append(parameters, parameter(f.name, "query", !f.omit && !optionalParam(f.field.Type), value))
	}
	return parameters, nil, nil
}

func binarySchema() schema { return schema{"type": "string", "format": "binary"} }
func formSchema() schema {
	return schema{"type": "object", "additionalProperties": schema{"type": "string"}}
}

func (s *schemas) bodyMedia(t reflect.Type) (string, schema, error) {
	base, err := indirect(t)
	if err != nil {
		return "", nil, err
	}
	switch base {
	case reflect.TypeFor[defgo.MultipartBody]():
		return "multipart/form-data", formSchema(), nil
	case reflect.TypeFor[url.Values]():
		return "application/x-www-form-urlencoded", formSchema(), nil
	default:
		return s.media(t)
	}
}

func (s *schemas) messageSchema(t reflect.Type) (schema, error) {
	base, err := indirect(t)
	if err != nil {
		return nil, err
	}
	if base == reflect.TypeFor[[]byte]() || base == reflect.TypeFor[defgo.Bytes]() {
		return binarySchema(), nil
	}
	return s.schema(t)
}

func (s *schemas) media(t reflect.Type) (string, schema, error) {
	base, err := indirect(t)
	if err != nil {
		return "", nil, err
	}
	switch base {
	case reflect.TypeFor[string](), reflect.TypeFor[defgo.Text]():
		return "text/plain", schema{"type": "string"}, nil
	case reflect.TypeFor[[]byte](), reflect.TypeFor[defgo.Bytes](), reflect.TypeFor[defgo.StreamBody]():
		return "application/octet-stream", binarySchema(), nil
	default:
		value, err := s.schema(t)
		return "application/json", value, err
	}
}

func (s *schemas) eventSchema(t reflect.Type, name string, events []event) (schema, error) {
	if len(events) == 0 {
		return s.schema(t)
	}
	seen := map[string]bool{}
	var variants []schema
	mapping := map[string]string{}
	for _, event := range events {
		if event.name == "" || seen[event.name] {
			return nil, fmt.Errorf("openapiexport: empty or duplicate SSE event %q", event.name)
		}
		seen[event.name] = true
		value, err := s.schema(event.payload)
		if err != nil {
			return nil, err
		}
		if len(events) == 1 {
			return value, nil
		}
		ref, ok := value["$ref"].(string)
		if !ok {
			component := s.uniqueName(goName(name) + goName(event.name) + "Event")
			s.components[component] = value
			value = reference(component)
			ref = value["$ref"].(string)
		}
		variants = append(variants, value)
		mapping[event.name] = ref
	}
	return schema{"oneOf": variants, "discriminator": schema{"propertyName": "event", "mapping": mapping}}, nil
}

func (s *schemas) responses(out, errType reflect.Type, kind, name string, o operationOptions) (schema, error) {
	responses := schema{}
	status := 200
	success := schema{"description": "OK"}
	if kind == "sse" {
		value, err := s.eventSchema(out, name, o.events)
		if err != nil {
			return nil, err
		}
		success["content"] = schema{"text/event-stream": schema{"schema": value}}
	} else if out == reflect.TypeFor[defgo.NoBody]() {
		status, success["description"] = 204, "No Content"
	} else {
		media, value, err := s.media(out)
		if err != nil {
			return nil, err
		}
		success["content"] = schema{media: schema{"schema": value}}
	}
	if o.successSet {
		status = o.successStatus
	}
	responses[strconv.Itoa(status)] = success
	base, err := indirect(errType)
	if err != nil {
		return nil, err
	}
	if base.PkgPath() == reflect.TypeFor[defgo.NoBody]().PkgPath() && strings.HasPrefix(base.Name(), "StatusFault[") {
		data, _ := base.FieldByName("Data")
		errType = data.Type
	}
	if errType == reflect.TypeFor[defgo.NoBody]() {
		return responses, nil
	}
	media, value, err := s.media(errType)
	if err != nil {
		return nil, err
	}
	failure := schema{"description": "Error", "content": schema{media: schema{"schema": value}}}
	if len(o.errorStatuses) == 0 {
		responses["default"] = failure
	}
	for _, status := range o.errorStatuses {
		responses[strconv.Itoa(status)] = failure
	}
	return responses, nil
}
