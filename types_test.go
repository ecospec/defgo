package defgo

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

// Struct conversions fail to compile if a field is added, removed, or changed.
var _ = QueryPlacement(struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
}{})
var _ = WSPlacement(struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
}{})
var _ = BodyPlacement(struct {
	Path    map[string]string
	Query   url.Values
	Headers http.Header
	Body    any
}{})
var _ http.RoundTripper = RoundTripperFunc(nil)

func TestPatchStates(t *testing.T) {
	tests := []struct {
		name      string
		patch     Patch[string]
		json      string
		set, null bool
	}{
		{"omit", PatchOmit[string](), `{}`, false, false},
		{"null", PatchNull[string](), `{"value":null}`, true, true},
		{"empty", PatchValue(""), `{"value":""}`, true, false},
		{"value", PatchValue("hello"), `{"value":"hello"}`, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.patch.IsSet() != tt.set || tt.patch.IsNull() != tt.null || tt.patch.IsZero() != !tt.set {
				t.Fatal("bad state")
			}
			value, ok := tt.patch.Value()
			if ok != (tt.set && !tt.null) {
				t.Fatal("bad Value state")
			}
			type document struct {
				Value Patch[string] `json:"value,omitzero"`
			}
			data, err := jsonv2.Marshal(document{Value: tt.patch})
			if err != nil || string(data) != tt.json {
				t.Fatalf("Marshal: %s, %v", data, err)
			}
			var out document
			if err := jsonv2.Unmarshal(data, &out); err != nil {
				t.Fatal(err)
			}
			got, gotOK := out.Value.Value()
			if got != value || gotOK != ok || out.Value.IsSet() != tt.set || out.Value.IsNull() != tt.null {
				t.Fatalf("round trip: %+v", out)
			}
		})
	}
	data, err := jsonv2.Marshal(PatchOmit[int]())
	if err != nil || string(data) != "null" {
		t.Fatalf("standalone omit: %s %v", data, err)
	}
	type patch struct {
		Name        *string       `json:"name,omitzero"`
		Count       Patch[int]    `json:"count,omitzero"`
		Enabled     Patch[bool]   `json:"enabled,omitzero"`
		Description Patch[string] `json:"description,omitzero"`
	}
	in := patch{Name: new("val"), Count: PatchValue(0), Enabled: PatchValue(false), Description: PatchNull[string]()}
	data, err = jsonv2.Marshal(in)
	if err != nil || string(data) != `{"name":"val","count":0,"enabled":false,"description":null}` {
		t.Fatalf("zero values: %s %v", data, err)
	}
	var out patch
	if err := jsonv2.Unmarshal(data, &out); err != nil || !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip: %+v %v", out, err)
	}
	data, err = jsonv2.Marshal(patch{})
	if err != nil || string(data) != "{}" {
		t.Fatalf("omit: %s %v", data, err)
	}
}

func TestPatchDecodeFailurePreservesState(t *testing.T) {
	for _, input := range []string{"", "?", "nul", "[", "{bad", `"wrong type"`} {
		for _, original := range []Patch[int]{PatchOmit[int](), PatchNull[int](), PatchValue(7)} {
			p := original
			err := p.UnmarshalJSONFrom(jsontext.NewDecoder(strings.NewReader(input)))
			if err == nil || p != original {
				t.Fatalf("input %q: state %+v -> %+v, error %v", input, original, p, err)
			}
		}
	}
	p := PatchValue(map[string]int{"old": 1})
	if err := p.UnmarshalJSONFrom(jsontext.NewDecoder(strings.NewReader(`{"new":2,"bad":"x"}`))); err == nil {
		t.Fatal("expected semantic error")
	}
	value, _ := p.Value()
	if !reflect.DeepEqual(value, map[string]int{"old": 1}) {
		t.Fatal("failed decoding mutated map")
	}
	if err := p.UnmarshalJSONFrom(jsontext.NewDecoder(strings.NewReader("null"))); err != nil || !p.IsNull() {
		t.Fatalf("null: %+v %v", p, err)
	}
	if value, ok := p.Value(); value != nil || ok {
		t.Fatal("null did not clear previous value")
	}
	boom := errors.New("read failed")
	q := PatchOmit[int]()
	if err := q.UnmarshalJSONFrom(jsontext.NewDecoder(failingJSONReader{boom})); !errors.Is(err, boom) || q.IsSet() {
		t.Fatalf("cached IO error: %v", err)
	}
}

type failingJSONReader struct{ err error }

func (r failingJSONReader) Read([]byte) (int, error) { return 0, r.err }

func TestBodyMarkersAndRoundTripper(t *testing.T) {
	_ = NoBody{}
	if string(Text("text")) != "text" || string(Bytes("bytes")) != "bytes" {
		t.Fatal("body marker conversion")
	}
	stream := StreamBody{Reader: io.NopCloser(strings.NewReader("body")), ContentType: "text/plain", ContentLength: 4}
	defer stream.Reader.Close()
	called := false
	body := MultipartBody{Build: func(w *multipart.Writer) error { called = true; return w.WriteField("name", "value") }}
	w := multipart.NewWriter(io.Discard)
	if err := body.Build(w); err != nil || !called {
		t.Fatalf("multipart: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "GET", "https://api.test/", nil)
	if err != nil {
		t.Fatal(err)
	}
	want := &http.Response{StatusCode: 204}
	boom := errors.New("transport")
	transport := RoundTripperFunc(func(got *http.Request) (*http.Response, error) {
		if got != req {
			t.Fatal("request not forwarded")
		}
		return want, boom
	})
	got, err := transport.RoundTrip(req)
	if got != want || !errors.Is(err, boom) {
		t.Fatal("response or error not forwarded")
	}
}
