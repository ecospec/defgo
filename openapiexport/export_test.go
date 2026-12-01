package openapiexport

import (
	"bytes"
	"encoding"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/netip"
	"net/url"
	"reflect"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"
	"uuid"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/bind"
	"github.com/defjs/defgo/sse"
	"github.com/defjs/defgo/ws"
)

type Order struct {
	ID int64 `json:"id"`
}
type APIError struct {
	Message string `json:"message"`
}
type Page[T any] struct {
	Items []T `json:"items"`
}
type Node struct {
	Next     *Node  `json:"next,omitzero"`
	Children []Node `json:"children,omitempty"`
}
type MutualA struct {
	B *MutualB `json:"b,omitzero"`
}
type MutualB struct {
	A *MutualA `json:"a"`
}
type Embedded struct {
	Promoted int `json:"promoted"`
}
type RecursiveEmbed struct {
	*RecursiveEmbed
	Value string
}
type textValue struct{}

func (*textValue) MarshalText() ([]byte, error) { return []byte("text"), nil }

type appendedValue struct{}

func (appendedValue) AppendText(b []byte) ([]byte, error) { return append(b, "text"...), nil }

type pointerCycle *pointerCycle
type mapCycle map[string]mapCycle

type textChannels []chan int

func (textChannels) MarshalText() ([]byte, error) { return []byte("channels"), nil }

type model struct {
	Patch          defgo.Patch[Order] `json:"patch"`
	PatchNumber    defgo.Patch[int64] `json:"patchNumber,string"`
	Optional       *Order             `json:"optional,omitzero"`
	Nullable       *Order             `json:"nullable"`
	Count          int                `json:"count,omitzero"`
	Number         *int64             `json:"number,string"`
	OptionalNumber *int64             `json:"optionalNumber,string,omitzero"`
	Value          int64              `json:"value,string"`
	Time           time.Time          `json:"time"`
	UUID           uuid.UUID          `json:"uuid"`
	IP             netip.Addr         `json:"ip"`
	Raw            jsontext.Value     `json:"raw"`
	Hidden         chan int           `json:"-"`
	Embedded
	Extra map[string]int `json:",embed"`
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func mustError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error")
	}
}
func same(t *testing.T, got, want any) {
	t.Helper()
	a, err := jsonv2.Marshal(got, jsonv2.Deterministic(true))
	must(t, err)
	b, err := jsonv2.Marshal(want, jsonv2.Deterministic(true))
	must(t, err)
	if !bytes.Equal(a, b) {
		t.Fatalf("got %s\nwant %s", a, b)
	}
}
func decode(t *testing.T, d *Document) map[string]any {
	t.Helper()
	b, err := d.JSON()
	must(t, err)
	var v map[string]any
	must(t, jsonv2.Unmarshal(b, &v))
	verifyRefs(t, v, v)
	return v
}
func at(t *testing.T, v any, path ...string) any {
	t.Helper()
	for _, key := range path {
		object, ok := v.(map[string]any)
		if !ok {
			t.Fatalf("%s: not an object: %#v", key, v)
		}
		v = object[key]
	}
	return v
}
func verifyRefs(t *testing.T, v any, root map[string]any) {
	t.Helper()
	switch v := v.(type) {
	case map[string]any:
		if ref, ok := v["$ref"].(string); ok {
			name := strings.TrimPrefix(ref, "#/components/schemas/")
			if at(t, root, "components", "schemas", name) == nil {
				t.Fatalf("dangling reference %s", ref)
			}
		}
		for _, child := range v {
			verifyRefs(t, child, root)
		}
	case []any:
		for _, child := range v {
			verifyRefs(t, child, root)
		}
	}
}
func request[In, Out, Err any](name, method, path string) *defgo.Request[In, Out, Err] {
	return defgo.DefineRequest[In, Out, Err](name, method, path, nil)
}
func schemaOf[T any](t *testing.T) (schema, *schemas) {
	t.Helper()
	s := newSchemas()
	v, err := s.schema(reflect.TypeFor[T]())
	must(t, err)
	return v, s
}

func TestDocumentAndOrder(t *testing.T) {
	d := NewDocument("Shop", "1", nil, WithDescription("Description"), WithServer("https://example.test", "Production"), WithServer("/api"))
	same(t, decode(t, d), map[string]any{"openapi": "3.1.0", "info": map[string]any{"title": "Shop", "version": "1", "description": "Description"}, "paths": map[string]any{}, "servers": []any{map[string]any{"url": "https://example.test", "description": "Production"}, map[string]any{"url": "/api"}}})
	must(t, AddRequest(d, request[defgo.NoBody, Order, defgo.NoBody]("z", "POST", "/z")))
	must(t, AddRequest(d, request[defgo.NoBody, APIError, defgo.NoBody]("a", "DELETE", "/a")))
	must(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("zg", "GET", "/z")))
	b, err := d.JSON()
	must(t, err)
	for range 5 {
		next, err := d.JSON()
		must(t, err)
		if !bytes.Equal(b, next) {
			t.Fatal("nondeterministic serialization")
		}
	}
	text := string(b)
	if strings.Index(text, `"/z"`) > strings.Index(text, `"/a"`) || strings.Index(text, `"post"`) > strings.Index(text, `"get"`) || strings.Index(text, `"APIError": {`) > strings.Index(text, `"Order": {`) {
		t.Fatal("incorrect ordering", text)
	}
	if !strings.Contains(text, "\n  \"info\"") {
		t.Fatal("not indented")
	}
	var buf bytes.Buffer
	n, err := d.WriteTo(&buf)
	must(t, err)
	if n != int64(len(b)) || !bytes.Equal(b, buf.Bytes()) {
		t.Fatal("WriteTo mismatch")
	}
	var encoded bytes.Buffer
	must(t, d.MarshalJSONTo(jsontext.NewEncoder(&encoded)))
	var roundtrip map[string]any
	must(t, jsonv2.Unmarshal(encoded.Bytes(), &roundtrip))
	same(t, roundtrip, decode(t, d))
}

func TestHTTPBindingsAndOptions(t *testing.T) {
	type Header struct {
		Token string `header:"x-token"`
	}
	type Input struct {
		Header
		ID      uuid.UUID        `path:"id"`
		Search  string           `query:"search"`
		Limit   int              `query:"limit,omitzero"`
		Page    *int             `query:"page"`
		Filters []string         `query:"filter"`
		Patch   defgo.Patch[int] `query:"patch"`
		Cookie  string           `cookie:"session"`
		Ignore  chan int         `defgo:"-"`
		Skip    chan int         `json:"-"`
		Body    *Order           `body:"json,omitzero"`
	}
	tags := []string{"orders"}
	options := []OperationOption{WithSummary("new"), WithOperationDescription("new description"), WithTags(tags...), WithDeprecated(true), WithSuccessStatus(201), WithErrorStatuses(400, 503), nil}
	tags[0] = "mutated"
	op := defgo.DefineRequest[Input, Order, *defgo.StatusFault[APIError]]("orders.create", "POST", "v1/orders/:id", nil, defgo.WithRequestMeta(map[string]any{"summary": "old", "description": "old", "tags": []string{"old"}}))
	d := NewDocument("Shop", "1")
	must(t, AddRequest(d, op, options...))
	root := decode(t, d)
	operation := at(t, root, "paths", "/v1/orders/{id}", "post")
	same(t, at(t, operation, "summary"), "new")
	same(t, at(t, operation, "description"), "new description")
	same(t, at(t, operation, "tags"), []string{"orders"})
	same(t, at(t, operation, "deprecated"), true)
	params := at(t, operation, "parameters").([]any)
	if len(params) != 8 {
		t.Fatalf("parameters: %#v", params)
	}
	expectedRequired := map[string]bool{"X-Token": true, "id": true, "search": true, "limit": false, "page": false, "filter": false, "patch": false, "session": true}
	for _, p := range params {
		name := at(t, p, "name").(string)
		same(t, at(t, p, "required"), expectedRequired[name])
	}
	same(t, at(t, params[1], "schema"), schema{"type": "string", "format": "uuid"})
	same(t, at(t, params[6], "schema"), schema{"type": "integer", "format": "int64"})
	same(t, at(t, operation, "requestBody", "required"), false)
	same(t, at(t, operation, "requestBody", "content", "application/json", "schema"), reference("Order"))
	same(t, at(t, operation, "responses", "201", "content", "application/json", "schema"), reference("Order"))
	same(t, at(t, operation, "responses", "400"), at(t, operation, "responses", "503"))
	same(t, at(t, operation, "responses", "400", "content", "application/json", "schema"), reference("APIError"))
	if at(t, operation, "responses", "default") != nil {
		t.Fatal("unexpected default")
	}
}

func TestProjectionAndBodyKinds(t *testing.T) {
	type Projection struct {
		ID    int              `path:"id"`
		Name  string           `json:"name"`
		Count defgo.Patch[int] `json:"count,omitzero"`
	}
	d := NewDocument("Shop", "1")
	must(t, AddRequest(d, request[Projection, defgo.NoBody, defgo.StatusFault[defgo.NoBody]]("orders.create", "POST", "/orders/{id}")))
	root := decode(t, d)
	same(t, at(t, root, "paths", "/orders/{id}", "post", "requestBody", "content", "application/json", "schema"), reference("OrdersCreateBody"))
	same(t, at(t, root, "components", "schemas", "OrdersCreateBody", "required"), []string{"name"})
	same(t, at(t, root, "components", "schemas", "OrdersCreateBody", "properties", "count", "type"), []string{"integer", "null"})
	same(t, at(t, root, "paths", "/orders/{id}", "post", "responses"), schema{"204": schema{"description": "No Content"}})
	checkInput[struct {
		Body string `body:"raw"`
	}](t, "text/plain", true)
	checkInput[struct {
		Body defgo.Text `body:"raw"`
	}](t, "text/plain", true)
	checkInput[struct {
		Body []byte `body:"raw"`
	}](t, "application/octet-stream", true)
	checkInput[struct {
		Body defgo.Bytes `body:"raw"`
	}](t, "application/octet-stream", true)
	checkInput[struct {
		Body url.Values `body:"raw"`
	}](t, "application/x-www-form-urlencoded", true)
	checkInput[struct {
		Body defgo.StreamBody `body:"stream"`
	}](t, "application/octet-stream", true)
	checkInput[struct {
		Body defgo.MultipartBody `body:"multipart"`
	}](t, "multipart/form-data", true)
	checkInput[struct {
		Body defgo.Patch[Order] `body:"json"`
	}](t, "application/json", false)
	checkInput[struct {
		Body string `body:"json"`
	}](t, "application/json", true)
	checkInput[struct {
		Body []Order `body:"json"`
	}](t, "application/json", true)
	checkInput[struct {
		Body map[string]int `body:"json"`
	}](t, "application/json", true)
}
func checkInput[In any](t *testing.T, media string, required bool) {
	t.Helper()
	d := NewDocument("T", "1")
	must(t, AddRequest(d, request[In, defgo.NoBody, defgo.NoBody]("input", "POST", "/")))
	root := decode(t, d)
	body := at(t, root, "paths", "/", "post", "requestBody")
	same(t, at(t, body, "required"), required)
	if at(t, body, "content", media, "schema") == nil {
		t.Fatalf("missing media %s", media)
	}
}

func TestRawAndUntaggedInputs(t *testing.T) {
	checkInput[string](t, "text/plain", true)
	checkInput[*defgo.Text](t, "text/plain", false)
	checkInput[[]byte](t, "application/octet-stream", true)
	checkInput[defgo.Bytes](t, "application/octet-stream", true)
	checkInput[defgo.StreamBody](t, "application/octet-stream", true)
	checkInput[*defgo.StreamBody](t, "application/octet-stream", false)
	checkInput[defgo.MultipartBody](t, "multipart/form-data", true)
	checkInput[url.Values](t, "application/x-www-form-urlencoded", true)
	checkInput[jsontext.Value](t, "application/json", true)
	checkInput[map[string]int](t, "application/json", true)
	checkInput[struct{ Name string }](t, "application/json", true)
	checkInput[*struct{ Name string }](t, "application/json", false)
	type Query struct {
		ID     int
		Search string  `json:"q"`
		Limit  int     `json:"limit,omitzero"`
		Sort   *string `json:"sort,omitempty"`
		Ignore string  `json:"-"`
		Local  string  `defgo:"-"`
	}
	for _, method := range []string{"GET", "HEAD", "OPTIONS", "TRACE"} {
		d := NewDocument("T", "1")
		must(t, AddRequest(d, request[Query, defgo.NoBody, defgo.NoBody](method, method, "/items/:id")))
		operation := at(t, decode(t, d), "paths", "/items/{id}", strings.ToLower(method))
		params := at(t, operation, "parameters").([]any)
		if len(params) != 4 {
			t.Fatalf("parameters %#v", params)
		}
		same(t, at(t, params[0], "schema"), schema{"type": "integer", "format": "int64"})
		same(t, at(t, params[1], "name"), "q")
		same(t, at(t, params[2], "required"), false)
		if at(t, operation, "requestBody") != nil {
			t.Fatal("unexpected body")
		}
	}
	type JSONQuery struct {
		Name string `json:"name"`
	}
	d := NewDocument("T", "1")
	must(t, AddRequest(d, request[JSONQuery, defgo.NoBody, defgo.NoBody]("query", "GET", "/")))
	same(t, at(t, decode(t, d), "paths", "/", "get", "parameters"), []schema{parameter("name", "query", true, schema{"type": "string"})})
	for _, method := range []string{"PUT", "PATCH", "DELETE"} {
		d := NewDocument("T", "1")
		must(t, AddRequest(d, request[string, defgo.NoBody, defgo.NoBody](method, method, "")))
		if at(t, decode(t, d), "paths", "/", strings.ToLower(method), "requestBody") == nil {
			t.Fatal("missing body")
		}
	}
	d = NewDocument("T", "1")
	must(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("paths", "GET", "/:id/{id}/{other}")))
	same(t, at(t, decode(t, d), "paths", "/{id}/{id}/{other}", "get", "parameters"), []schema{parameter("id", "path", true, schema{"type": "string"}), parameter("other", "path", true, schema{"type": "string"})})
}

func TestResponsesAndMetadata(t *testing.T) {
	checkResponse[string](t, "text/plain", schema{"type": "string"})
	checkResponse[defgo.Text](t, "text/plain", schema{"type": "string"})
	checkResponse[[]byte](t, "application/octet-stream", binarySchema())
	checkResponse[defgo.Bytes](t, "application/octet-stream", binarySchema())
	checkResponse[defgo.StreamBody](t, "application/octet-stream", binarySchema())
	checkResponse[Order](t, "application/json", reference("Order"))
	checkResponse[map[string]int](t, "application/json", schema{"type": "object", "additionalProperties": schema{"type": "integer", "format": "int64"}})
	d := NewDocument("T", "1")
	op := defgo.GET0[Order, defgo.StatusFault[APIError]]("get", defgo.QuerySpec0[Order, defgo.StatusFault[APIError]]{Path: "/", Meta: map[string]any{"summary": "summary", "description": "description", "tags": []string{"tag"}, "deprecated": true}})
	must(t, AddRequest0(d, op, WithDeprecated(false)))
	operation := at(t, decode(t, d), "paths", "/", "get")
	same(t, at(t, operation, "summary"), "summary")
	same(t, at(t, operation, "description"), "description")
	same(t, at(t, operation, "tags"), []string{"tag"})
	if at(t, operation, "deprecated") != nil {
		t.Fatal("deprecated override")
	}
	same(t, at(t, operation, "responses", "default", "content", "application/json", "schema"), reference("APIError"))
	d = NewDocument("T", "1")
	must(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, *defgo.StatusFault[defgo.NoBody]]("empty", "GET", "/"), WithSuccessStatus(202)))
	same(t, at(t, decode(t, d), "paths", "/", "get", "responses"), schema{"202": schema{"description": "No Content"}})
}
func checkResponse[T any](t *testing.T, media string, want schema) {
	t.Helper()
	d := NewDocument("T", "1")
	must(t, AddRequest(d, request[defgo.NoBody, T, T]("response", "GET", "/")))
	responses := at(t, decode(t, d), "paths", "/", "get", "responses")
	same(t, at(t, responses, "200", "content", media, "schema"), want)
	same(t, at(t, responses, "default", "content", media, "schema"), want)
}

func TestSSE(t *testing.T) {
	type Input struct {
		ID    int    `path:"id"`
		Token string `header:"token"`
	}
	d := NewDocument("T", "1")
	must(t, AddSSE(d, sse.GET[Input, any, APIError]("events", sse.QuerySpec[Input, any, APIError]{Path: "/events/:id"}), SSEEvent[Order]("order"), SSEEvent[APIError]("error")))
	event := at(t, decode(t, d), "paths", "/events/{id}", "get", "responses", "200", "content", "text/event-stream", "schema")
	same(t, event, schema{"oneOf": []schema{reference("Order"), reference("APIError")}, "discriminator": schema{"propertyName": "event", "mapping": map[string]string{"order": "#/components/schemas/Order", "error": "#/components/schemas/APIError"}}})
	for _, options := range [][]OperationOption{nil, {SSEEvent[Order]("order")}, {SSEEvent[string]("text"), SSEEvent[int]("number")}} {
		d = NewDocument("T", "1")
		must(t, AddSSE0(d, sse.GET0[any, defgo.NoBody]("events", sse.QuerySpec0[any, defgo.NoBody]{Path: "/"}), options...))
		value := at(t, decode(t, d), "paths", "/", "get", "responses", "200", "content", "text/event-stream", "schema")
		if len(options) == 0 {
			same(t, value, schema{})
		}
		if len(options) == 1 {
			same(t, value, reference("Order"))
		}
		if len(options) == 2 && at(t, value, "discriminator", "mapping", "text") != "#/components/schemas/EventsTextEvent" {
			t.Fatal(value)
		}
	}
	d = NewDocument("T", "1")
	must(t, AddSSE(d, sse.POST[string, defgo.Text, defgo.NoBody]("post", sse.BodySpec[string, defgo.Text, defgo.NoBody]{Path: "/"}), WithSuccessStatus(201)))
	same(t, at(t, decode(t, d), "paths", "/", "post", "responses", "201", "content", "text/event-stream", "schema"), schema{"type": "string"})
}

func TestWebSockets(t *testing.T) {
	type Input struct {
		ID     int    `path:"id"`
		Token  string `query:"token"`
		Cookie string `cookie:"session"`
	}
	d := NewDocument("T", "1")
	must(t, AddWS(d, ws.DefineWebSocket[Input, defgo.Text, Order]("chat", ws.Spec[Input, defgo.Text, Order]{Path: "/chat/:id", Meta: map[string]any{"subprotocols": []string{"meta"}}})))
	operation := at(t, decode(t, d), "paths", "/chat/{id}", "get")
	same(t, at(t, operation, "responses"), schema{"101": schema{"description": "Switching Protocols"}})
	same(t, at(t, operation, WSExtensionKey), schema{"operationId": "chat", "subprotocols": []string{"meta"}, "incoming": schema{"type": "string"}, "outgoing": reference("Order")})
	protocols := []string{"json"}
	opt := WithWSSubprotocols(protocols...)
	protocols[0] = "bad"
	d = NewDocument("T", "1")
	must(t, AddRequest0(d, defgo.GET0[Order, defgo.NoBody]("http", defgo.QuerySpec0[Order, defgo.NoBody]{Path: "/chat/{id}"})))
	must(t, AddWS(d, ws.DefineWebSocket[Input, []byte, defgo.Bytes]("ws", ws.Spec[Input, []byte, defgo.Bytes]{Path: "/chat/:id"}), opt))
	path := at(t, decode(t, d), "paths", "/chat/{id}")
	same(t, at(t, path, "get", "operationId"), "http")
	same(t, at(t, path, WSExtensionKey, "incoming"), binarySchema())
	same(t, at(t, path, WSExtensionKey, "outgoing"), binarySchema())
	same(t, at(t, path, WSExtensionKey, "subprotocols"), []string{"json"})
	if at(t, path, WSExtensionKey, "parameters") == nil {
		t.Fatal("lost handshake parameters")
	}
	mustError(t, AddWS0(d, ws.DefineWebSocket0[defgo.NoBody, defgo.NoBody]("another", ws.Spec0[defgo.NoBody, defgo.NoBody]{Path: "/chat/:id"})))
	d = NewDocument("T", "1")
	must(t, AddWS0(d, ws.DefineWebSocket0[defgo.NoBody, defgo.NoBody]("empty", ws.Spec0[defgo.NoBody, defgo.NoBody]{Path: "/:id"})))
	same(t, at(t, decode(t, d), "paths", "/{id}", "get", WSExtensionKey), schema{"operationId": "empty"})
	type Query struct {
		Search string `json:"q"`
	}
	d = NewDocument("T", "1")
	must(t, AddWS(d, ws.DefineWebSocket[Query, any, any]("query", ws.Spec[Query, any, any]{Path: "/"})))
	same(t, at(t, decode(t, d), "paths", "/", "get", "parameters"), []schema{parameter("q", "query", true, schema{"type": "string"})})
}

func TestSchemas(t *testing.T) {
	_, s := schemaOf[model](t)
	v := s.components["model"]
	properties := v["properties"].(map[string]schema)
	same(t, properties["patch"], schema{"anyOf": []schema{reference("Order"), {"type": "null"}}})
	same(t, properties["optional"], reference("Order"))
	same(t, properties["nullable"], properties["patch"])
	same(t, properties["patchNumber"], schema{"type": []string{"string", "null"}})
	same(t, properties["number"], schema{"type": []string{"string", "null"}})
	same(t, properties["optionalNumber"], schema{"type": "string"})
	same(t, properties["value"], schema{"type": "string"})
	same(t, properties["time"], schema{"type": "string", "format": "date-time"})
	same(t, properties["uuid"], schema{"type": "string", "format": "uuid"})
	same(t, properties["ip"], schema{"type": "string"})
	same(t, properties["raw"], schema{})
	required := v["required"].([]string)
	for _, name := range []string{"patch", "optional", "count", "patchNumber", "optionalNumber"} {
		if slices.Contains(required, name) {
			t.Fatalf("required %s", name)
		}
	}
	for _, name := range []string{"nullable", "number", "value", "time", "promoted"} {
		if !slices.Contains(required, name) {
			t.Fatalf("not required %s", name)
		}
	}
	same(t, v["additionalProperties"], schema{"type": "integer", "format": "int64"})
	v, s = schemaOf[Node](t)
	same(t, v, reference("Node"))
	same(t, s.components["Node"]["properties"].(map[string]schema)["next"], v)
	_, s = schemaOf[MutualA](t)
	if len(s.components) != 2 {
		t.Fatal(s.components)
	}
	_, s = schemaOf[Page[Order]](t)
	for name := range s.components {
		if !regexp.MustCompile(`^[A-Za-z0-9._-]+$`).MatchString(name) {
			t.Fatal(name)
		}
	}
	v, s = schemaOf[RecursiveEmbed](t)
	same(t, v, reference("RecursiveEmbed"))
	same(t, s.components["RecursiveEmbed"]["required"], []string{"Value"})
	v, _ = schemaOf[struct {
		Raw jsontext.Value `json:",embed"`
	}](t)
	same(t, v["additionalProperties"], true)
}

func TestSchemaKinds(t *testing.T) {
	cases := []struct {
		value any
		want  schema
	}{
		{true, schema{"type": "boolean"}}, {"", schema{"type": "string"}}, {defgo.Text(""), schema{"type": "string"}},
		{int8(0), schema{"type": "integer", "format": "int32"}}, {int16(0), schema{"type": "integer", "format": "int32"}}, {int32(0), schema{"type": "integer", "format": "int32"}},
		{int(0), schema{"type": "integer", "format": "int64"}}, {int64(0), schema{"type": "integer", "format": "int64"}},
		{uint(0), schema{"type": "integer", "format": "int64", "minimum": 0}}, {uint8(0), schema{"type": "integer", "format": "int64", "minimum": 0}}, {uint16(0), schema{"type": "integer", "format": "int64", "minimum": 0}}, {uint32(0), schema{"type": "integer", "format": "int64", "minimum": 0}}, {uint64(0), schema{"type": "integer", "format": "int64", "minimum": 0}}, {uintptr(0), schema{"type": "integer", "format": "int64", "minimum": 0}},
		{float32(0), schema{"type": "number", "format": "float"}}, {float64(0), schema{"type": "number", "format": "double"}},
		{[]byte{}, schema{"type": "string", "format": "byte"}}, {defgo.Bytes{}, schema{"type": "string", "format": "byte"}}, {[4]byte{}, schema{"type": "string", "format": "byte"}},
		{[]bool{}, schema{"type": "array", "items": schema{"type": "boolean"}}}, {[2]bool{}, schema{"type": "array", "items": schema{"type": "boolean"}, "minItems": 2, "maxItems": 2}},
		{textValue{}, schema{"type": "string"}}, {appendedValue{}, schema{"type": "string"}},
	}
	for _, tc := range cases {
		t.Run(reflect.TypeOf(tc.value).String(), func(t *testing.T) {
			s := newSchemas()
			v, err := s.schema(reflect.TypeOf(tc.value))
			must(t, err)
			same(t, v, tc.want)
		})
	}
	for _, typ := range []reflect.Type{reflect.TypeFor[any](), reflect.TypeFor[io.Reader]()} {
		v, err := newSchemas().schema(typ)
		must(t, err)
		same(t, v, schema{})
	}
	v, err := newSchemas().schema(reflect.TypeFor[encoding.TextMarshaler]())
	must(t, err)
	same(t, v, schema{"type": "string"})
	for _, typ := range []reflect.Type{reflect.TypeFor[map[int]string](), reflect.TypeFor[map[string]string](), reflect.TypeFor[map[textValue]string](), reflect.TypeFor[map[appendedValue]string]()} {
		v, err := newSchemas().schema(typ)
		must(t, err)
		same(t, v, schema{"type": "object", "additionalProperties": schema{"type": "string"}})
	}
	v, _ = schemaOf[defgo.Patch[[]Order]](t)
	same(t, v["type"], []string{"array", "null"})
	v, _ = schemaOf[defgo.Patch[any]](t)
	same(t, v, schema{})
	same(t, nullable(schema{"type": []string{"string", "null"}}), schema{"type": []string{"string", "null"}})
}

func TestEmbeddedVisibilityAndDedup(t *testing.T) {
	type Left struct {
		X    int
		Deep string
	}
	type Right struct {
		X    string `json:"X"`
		Deep int
	}
	type Outer struct {
		Left
		Right
		Deep  bool
		Inner Embedded `json:",embed"`
	}
	v, s := schemaOf[Outer](t)
	same(t, v, reference("Outer"))
	props := s.components["Outer"]["properties"].(map[string]schema)
	same(t, props["X"], schema{"type": "string"})
	same(t, props["Deep"], schema{"type": "boolean"})
	same(t, props["promoted"], schema{"type": "integer", "format": "int64"})
	type Ambiguous struct {
		Left
		Other Left `json:",embed"`
	}
	_, s = schemaOf[Ambiguous](t)
	same(t, s.components["Ambiguous"]["properties"], map[string]schema{})
	type Hidden struct {
		x       chan int
		Visible bool
	}
	_, s = schemaOf[Hidden](t)
	same(t, s.components["Hidden"]["required"], []string{"Visible"})
	type More struct {
		Extra map[string]int `json:",embed"`
	}
	type Extra struct {
		More
		Other map[string]string `json:",embed"`
	}
	_, s = schemaOf[Extra](t)
	same(t, s.components["Extra"]["additionalProperties"], schema{"type": "string"})
	type Named struct {
		Embedded `json:"named"`
	}
	_, s = schemaOf[Named](t)
	same(t, s.components["Named"]["properties"].(map[string]schema)["named"], reference("Embedded"))
	s = newSchemas()
	first := func() reflect.Type { type Collision struct{ A int }; return reflect.TypeFor[Collision]() }()
	second := func() reflect.Type { type Collision struct{ B string }; return reflect.TypeFor[Collision]() }()
	a, err := s.schema(first)
	must(t, err)
	b, err := s.schema(second)
	must(t, err)
	again, err := s.schema(first)
	must(t, err)
	same(t, a, reference("Collision"))
	same(t, b, reference("Collision2"))
	same(t, again, a)
	for _, typ := range []reflect.Type{reflect.TypeFor[url.Error](), reflect.TypeFor[syntax.Error]()} {
		_, err := s.schema(typ)
		must(t, err)
	}
	same(t, s.registered[reflect.TypeFor[url.Error]()], "Error")
	same(t, s.registered[reflect.TypeFor[syntax.Error]()], "Error2")
	same(t, componentName("[]"), "Schema")
	same(t, goName("///"), "Operation")
}

type brokenWriter struct{ short bool }

func (w brokenWriter) Write(p []byte) (int, error) {
	if w.short {
		return len(p) / 2, nil
	}
	return 0, io.ErrClosedPipe
}

func TestErrorsAndAtomicity(t *testing.T) {
	d := NewDocument("T", "1")
	mustError(t, AddRequest[defgo.NoBody, defgo.NoBody, defgo.NoBody](d, nil))
	mustError(t, AddRequest0[defgo.NoBody, defgo.NoBody](d, nil))
	mustError(t, AddSSE[defgo.NoBody, any, defgo.NoBody](d, nil))
	mustError(t, AddSSE0[any, defgo.NoBody](d, nil))
	mustError(t, AddWS[defgo.NoBody, any, any](d, nil))
	mustError(t, AddWS0[any, any](d, nil))
	mustError(t, AddRequest(nil, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("nil", "GET", "/")))
	mustError(t, AddRequest0(nil, defgo.GET0[defgo.NoBody, defgo.NoBody]("nil", defgo.QuerySpec0[defgo.NoBody, defgo.NoBody]{})))
	mustError(t, AddSSE(nil, sse.GET[defgo.NoBody, any, defgo.NoBody]("nil", sse.QuerySpec[defgo.NoBody, any, defgo.NoBody]{})))
	mustError(t, AddSSE0(nil, sse.GET0[any, defgo.NoBody]("nil", sse.QuerySpec0[any, defgo.NoBody]{})))
	mustError(t, AddWS(nil, ws.DefineWebSocket[defgo.NoBody, any, any]("nil", ws.Spec[defgo.NoBody, any, any]{})))
	mustError(t, AddWS0(nil, ws.DefineWebSocket0[any, any]("nil", ws.Spec0[any, any]{})))
	for _, doc := range []*Document{nil, NewDocument("", "1"), NewDocument("T", "")} {
		_, err := doc.JSON()
		mustError(t, err)
		_, err = doc.WriteTo(io.Discard)
		mustError(t, err)
	}
	mustError(t, (*Document)(nil).MarshalJSONTo(jsontext.NewEncoder(io.Discard)))
	_, err := d.WriteTo(nil)
	mustError(t, err)
	for _, short := range []bool{false, true} {
		n, err := d.WriteTo(brokenWriter{short})
		mustError(t, err)
		if short && n == 0 {
			t.Fatal("missing partial byte count")
		}
		if !short && !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
	}
	for _, method := range []string{"", "QUERY", "G ET"} {
		mustError(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("method", method, "/")))
	}
	for _, path := range []string{"/:id?", "/{bad", "/../x", "/:"} {
		mustError(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("path", "GET", path)))
	}
	for _, status := range []int{0, 199, 300} {
		mustError(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("status", "GET", "/"), WithSuccessStatus(status)))
	}
	for _, status := range []int{399, 600} {
		mustError(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("status", "GET", "/"), WithErrorStatuses(status)))
	}
	must(t, AddRequest(d, request[defgo.NoBody, Order, defgo.NoBody]("unique", "GET", "/:id")))
	before, err := d.JSON()
	must(t, err)
	mustError(t, AddRequest(d, request[defgo.NoBody, Order, defgo.NoBody]("other", "GET", "/{id}")))
	mustError(t, AddRequest(d, request[defgo.NoBody, Order, defgo.NoBody]("unique", "POST", "/other")))
	type Bad struct {
		First APIError
		Bad   chan int
	}
	mustError(t, AddRequest(d, request[defgo.NoBody, Bad, defgo.NoBody]("bad", "POST", "/bad")))
	mustError(t, AddRequest(d, request[defgo.NoBody, APIError, chan int]("bad", "POST", "/bad")))
	after, err := d.JSON()
	must(t, err)
	if !bytes.Equal(before, after) {
		t.Fatal("failed registration mutated document")
	}
	must(t, AddRequest(d, request[defgo.NoBody, APIError, defgo.NoBody]("bad", "POST", "/bad")))
	anonymous := NewDocument("T", "1")
	must(t, AddRequest(anonymous, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("", "GET", "/a-b")))
	must(t, AddRequest(anonymous, request[defgo.NoBody, defgo.NoBody, defgo.NoBody]("", "GET", "/a/b")))
	root := decode(t, anonymous)
	same(t, at(t, root, "paths", "/a-b", "get", "operationId"), "HttpGETAB")
	same(t, at(t, root, "paths", "/a/b", "get", "operationId"), "HttpGETAB2")
}

func TestInvalidContracts(t *testing.T) {
	type BadBind struct {
		ID      string `path:"id"`
		Unbound int
	}
	d := NewDocument("T", "1")
	_, expected := bind.Describe[BadBind]("/:id")
	err := AddRequest(d, request[BadBind, defgo.NoBody, defgo.NoBody]("bad", "GET", "/:id"))
	mustError(t, err)
	same(t, err.Error(), expected.Error())
	type Body struct {
		Body Order `body:"json"`
	}
	mustError(t, AddWS(d, ws.DefineWebSocket[Body, any, any]("body", ws.Spec[Body, any, any]{Path: "/"})))
	type InvalidParam struct {
		Query chan int `query:"query"`
	}
	mustError(t, AddRequest(d, request[InvalidParam, defgo.NoBody, defgo.NoBody]("bad", "GET", "/")))
	type EmbeddedBad struct{ BadBind }
	mustError(t, AddRequest(d, request[EmbeddedBad, defgo.NoBody, defgo.NoBody]("bad", "GET", "/:id")))
	for _, options := range [][]OperationOption{{SSEEvent[int]("")}, {SSEEvent[int]("x"), SSEEvent[int]("x")}, {SSEEvent[chan int]("bad")}} {
		mustError(t, AddSSE0(d, sse.GET0[any, defgo.NoBody]("bad", sse.QuerySpec0[any, defgo.NoBody]{Path: "/"}), options...))
	}
	mustError(t, AddWS0(d, ws.DefineWebSocket0[chan int, any]("bad", ws.Spec0[chan int, any]{Path: "/"})))
	mustError(t, AddSSE0(d, sse.GET0[chan int, defgo.NoBody]("bad", sse.QuerySpec0[chan int, defgo.NoBody]{Path: "/"})))
	for _, typ := range []reflect.Type{reflect.TypeFor[chan int](), reflect.TypeFor[func()](), reflect.TypeFor[complex64](), reflect.TypeFor[complex128](), reflect.TypeFor[unsafe.Pointer](), reflect.TypeFor[map[bool]int](), reflect.TypeFor[[]chan int](), reflect.TypeFor[map[string]chan int](), reflect.TypeFor[defgo.Patch[chan int]](), reflect.TypeFor[pointerCycle](), reflect.TypeFor[mapCycle]()} {
		_, err := newSchemas().schema(typ)
		mustError(t, err)
	}
	for _, typ := range []reflect.Type{
		reflect.TypeFor[struct {
			Extra int `json:",embed"`
		}](),
		reflect.TypeFor[struct {
			Extra map[int]int `json:",embed"`
		}](),
		reflect.TypeFor[struct {
			Extra map[string]int `json:"named,embed"`
		}](),
		reflect.TypeFor[struct {
			A map[string]int `json:",embed"`
			B jsontext.Value `json:",embed"`
		}](),
		reflect.TypeFor[struct {
			Extra map[string]chan int `json:",embed"`
		}](),
		reflect.TypeFor[struct {
			Value textValue `json:",embed"`
		}](),
		reflect.TypeFor[struct{ Value pointerCycle }](),
		reflect.StructOf([]reflect.StructField{{Name: "Value", Type: reflect.TypeFor[time.Time](), Tag: reflect.StructTag("json:" + strconv.Quote("x,"+"for"+"mat:date"))}}),
	} {
		_, err := newSchemas().schema(typ)
		mustError(t, err)
	}
}

func TestAdditionalErrorPropagation(t *testing.T) {
	d := NewDocument("T", "1")
	type BadQuery struct{ ID chan int }
	type BadSlice struct{ Values []chan int }
	type BadEmbed struct {
		Value int `json:",embed"`
	}
	type BadMapBody struct {
		Body map[bool]int `body:"json"`
	}
	type BadPatch struct{ Value defgo.Patch[pointerCycle] }
	mustError(t, AddRequest(d, request[BadQuery, defgo.NoBody, defgo.NoBody]("path", "GET", "/:id")))
	mustError(t, AddRequest(d, request[BadQuery, defgo.NoBody, defgo.NoBody]("query", "GET", "/")))
	mustError(t, AddRequest(d, request[BadSlice, defgo.NoBody, defgo.NoBody]("slice", "GET", "/")))
	mustError(t, AddRequest(d, request[BadEmbed, defgo.NoBody, defgo.NoBody]("embed", "GET", "/")))
	mustError(t, AddRequest(d, request[BadMapBody, defgo.NoBody, defgo.NoBody]("map", "POST", "/")))
	mustError(t, AddRequest(d, request[chan int, defgo.NoBody, defgo.NoBody]("raw", "POST", "/")))
	mustError(t, AddRequest(d, request[pointerCycle, defgo.NoBody, defgo.NoBody]("pointer", "POST", "/")))
	mustError(t, AddRequest(d, request[defgo.NoBody, pointerCycle, defgo.NoBody]("pointer", "GET", "/")))
	mustError(t, AddRequest(d, request[defgo.NoBody, defgo.NoBody, pointerCycle]("pointer", "GET", "/")))
	mustError(t, AddWS0(d, ws.DefineWebSocket0[pointerCycle, any]("pointer", ws.Spec0[pointerCycle, any]{Path: "/"})))
	_, err := newSchemas().schema(reflect.TypeFor[BadPatch]())
	mustError(t, err)
	_, err = newSchemas().paramSchema(reflect.TypeFor[pointerCycle]())
	mustError(t, err)
	_, _, err = newSchemas().bodyMedia(reflect.TypeFor[pointerCycle]())
	mustError(t, err)
	_, _, err = newSchemas().fieldSchema(jsonField{field: reflect.StructField{Type: reflect.TypeFor[pointerCycle]()}})
	mustError(t, err)
	if hasBindTags(reflect.TypeFor[RecursiveEmbed](), map[reflect.Type]bool{}) {
		t.Fatal("unexpected binding")
	}
	zero := &Document{}
	must(t, AddWS0(zero, ws.DefineWebSocket0[defgo.NoBody, defgo.NoBody]("zero", ws.Spec0[defgo.NoBody, defgo.NoBody]{Path: "/"})))
	// Encoder failures must propagate even when they occur before or between members.
	enc := jsontext.NewEncoder(io.Discard)
	must(t, enc.WriteToken(jsontext.BeginObject))
	mustError(t, (orderedObject{}).MarshalJSONTo(enc))
	huge := strings.Repeat("x", 1<<16)
	mustError(t, (orderedObject{{huge, nil}}).MarshalJSONTo(jsontext.NewEncoder(brokenWriter{})))
	mustError(t, (orderedObject{{"bad", make(chan int)}}).MarshalJSONTo(jsontext.NewEncoder(io.Discard)))
}

func TestBoundParameterSchemaError(t *testing.T) {
	type Input struct {
		Channels textChannels `query:"channels"`
	}
	// Binding accepts the text marshaler; export still inspects the slice element.
	meta, err := bind.Describe[Input]("/")
	must(t, err)
	if len(meta.Params) != 1 || meta.Params[0].Type != reflect.TypeFor[textChannels]() {
		t.Fatalf("unexpected parameter metadata: %#v", meta.Params)
	}
	d := NewDocument("T", "1")
	before, err := d.JSON()
	must(t, err)
	err = AddRequest(d, bind.GET[Input, defgo.NoBody, defgo.NoBody]("channels", "/"))
	mustError(t, err)
	same(t, err.Error(), "openapiexport: unsupported type chan int")
	after, err := d.JSON()
	must(t, err)
	if !bytes.Equal(before, after) {
		t.Fatal("failed parameter export mutated document")
	}
}

func TestOrderedObjectDuplicateName(t *testing.T) {
	err := (orderedObject{{"name", 1}, {"name", 2}}).MarshalJSONTo(jsontext.NewEncoder(io.Discard))
	mustError(t, err)
	if !strings.Contains(err.Error(), `duplicate object member name "name"`) {
		t.Fatalf("expected duplicate member error, got %v", err)
	}
}

func TestUnexportedAnonymousScalar(t *testing.T) {
	type hiddenScalar int
	type Output struct {
		hiddenScalar
		Visible string `json:"visible"`
	}
	d := NewDocument("T", "1")
	must(t, AddRequest0(d, defgo.GET0[Output, defgo.NoBody]("output", defgo.QuerySpec0[Output, defgo.NoBody]{Path: "/"})))
	same(t, at(t, decode(t, d), "components", "schemas", "Output"), schema{
		"type":       "object",
		"properties": schema{"visible": schema{"type": "string"}},
		"required":   []string{"visible"},
	})
}

type EmbedA struct {
	*EmbedB
	A string
}
type EmbedB struct {
	EmbedA
	B int
}

func TestRecursiveEmbeddingAndResponseMedia(t *testing.T) {
	_, s := schemaOf[EmbedA](t)
	same(t, s.components["EmbedA"]["required"], []string{"A", "B"})
	type Left struct {
		Extra map[string]int `json:",embed"`
	}
	type Right struct {
		Extra map[string]string `json:",embed"`
	}
	type Ambiguous struct {
		Left
		Right
	}
	_, s = schemaOf[Ambiguous](t)
	if s.components["Ambiguous"]["additionalProperties"] != nil {
		t.Fatal("ambiguous fallback should be ignored")
	}
	checkResponse[url.Values](t, "application/json", schema{"type": "object", "additionalProperties": schema{"type": "array", "items": schema{"type": "string"}}})
	d := NewDocument("T", "1")
	must(t, AddWS0(d, ws.DefineWebSocket0[url.Values, Order]("values", ws.Spec0[url.Values, Order]{Path: "/"})))
	same(t, at(t, decode(t, d), "paths", "/", "get", WSExtensionKey, "incoming"), schema{"type": "object", "additionalProperties": schema{"type": "array", "items": schema{"type": "string"}}})
}
