package loader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ecospec/defgo/cmd/defgo/internal/diag"
	"github.com/pb33f/libopenapi/index"
)

const minimal = "openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: {}\n"

type handlerTransport func(http.ResponseWriter, *http.Request)

func (h handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	h(recorder, req)
	return recorder.Result(), nil
}

func fixture(t *testing.T, name string) *Spec {
	t.Helper()
	s, ds := Load(t.Context(), LoadOptions{Input: "testdata/" + name + ".yaml"})
	if len(ds) > 0 || s == nil {
		t.Fatalf("load %s: %v", name, ds)
	}
	return s
}

func TestOnlyCircularErrorLeaves(t *testing.T) {
	circular := &index.ResolvingError{CircularReference: &index.CircularReferenceResult{}}
	missing := errors.New("missing reference")
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, true},
		{circular, true},
		{fmt.Errorf("wrapped: %w", circular), true},
		{errors.Join(circular, circular), true},
		{errors.Join(circular, missing), false},
		{fmt.Errorf("wrapped: %w", missing), false},
		{&index.ResolvingError{}, false},
	} {
		if got := onlyCircular(tc.err); got != tc.want {
			t.Fatalf("onlyCircular(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestInputsAndLimits(t *testing.T) {
	const source = "http://spec.example.test"
	var hits atomic.Int32
	transport := handlerTransport(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/bad" {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, minimal)
	})
	client := &http.Client{Transport: transport}
	s, ds := Load(t.Context(), LoadOptions{Input: source, HTTPClient: client})
	if s == nil || len(ds) > 0 || hits.Load() != 1 {
		t.Fatal(ds)
	}
	for _, opts := range []LoadOptions{
		{Input: source + "/bad", HTTPClient: client},
		{Input: source, RoundTripper: transport, MaxBytes: 5},
		{Inline: []byte(minimal), MaxBytes: 5},
		{Input: "missing.yaml"},
		{Inline: []byte(minimal), MaxBytes: -1},
		{Inline: []byte(minimal), MaxBytes: math.MaxInt64},
	} {
		s, ds := Load(t.Context(), opts)
		if s != nil || len(ds) == 0 || ds[0].Code != diag.CLI_OPENAPI_LOAD {
			t.Fatalf("%+v %v", opts, ds)
		}
	}
	s, ds = Load(t.Context(), LoadOptions{Inline: []byte(minimal), Input: "label.yaml", MaxBytes: int64(len(minimal))})
	if s == nil || len(ds) > 0 {
		t.Fatal(ds)
	}
	for _, ext := range []string{"yaml", "yml", "json"} {
		t.Run(ext, func(t *testing.T) {
			data := []byte(minimal)
			if ext == "json" {
				data = []byte(`{"openapi":"3.1.0","info":{"title":"T","version":"1"},"paths":{}}`)
			}
			path := filepath.Join(t.TempDir(), "spec."+ext)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if s, ds := Load(t.Context(), LoadOptions{Input: path}); s == nil || len(ds) > 0 {
				t.Fatal(ds)
			}
		})
	}
}

func TestRemoteReferences(t *testing.T) {
	const source = "https://spec.example.test"
	var hits atomic.Int32
	transport := handlerTransport(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/pet.yaml" {
			fmt.Fprint(w, "Pet: {type: string}\n")
			return
		}
		fmt.Fprint(w, minimal+"components:\n  schemas:\n    Pet: {$ref: './pet.yaml#/Pet'}\n")
	})
	_, ds := Load(t.Context(), LoadOptions{Input: source + "/spec.yaml", HTTPClient: &http.Client{Transport: transport}})
	if len(ds) == 0 || hits.Load() != 1 {
		t.Fatalf("remote disabled: %d %v", hits.Load(), ds)
	}
	s, ds := Load(t.Context(), LoadOptions{Input: source + "/spec.yaml", RoundTripper: transport, AllowRemoteRefs: true})
	if s == nil || len(ds) > 0 || s.Schemas[0].Types[0] != "string" || hits.Load() != 3 {
		t.Fatal(ds)
	}
}

func TestInvalidPositions(t *testing.T) {
	cases := []struct {
		source string
		line   int
	}{
		{"openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths: []\n", 3},
		{"openapi: 4.0.0\ninfo: {}\n", 1},
		{"openapi: 3.1.0\ninfo: {title: T, version: '1'}\npaths:\n  /x: [}\n", 4},
		{`{"openapi":"3.1.0",`, 1},
		{"{\n  \"openapi\": \"3.1.0\",\n", 3},
		{"hello", 1},
		{"openapi: 3.0.3\ninfo: {title: T, version: '1'}", 1},
		{"openapi: 3.1.0\ninfo: {title: T}\npaths: {}\n", 1},
	}
	for _, tt := range cases {
		s, ds := Load(t.Context(), LoadOptions{Inline: []byte(tt.source), Input: "bad.yaml"})
		if s != nil || len(ds) == 0 || ds[0].Pos.Line != tt.line || ds[0].Pos.Column < 1 {
			t.Fatalf("%q: %v", tt.source, ds)
		}
		if (strings.Contains(tt.source, "paths: []") || strings.Contains(tt.source, "/x: [}")) && ds[0].Pos.Column != 8 {
			t.Fatalf("wrong source column: %v", ds)
		}
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("read failed")
}

func TestBoundedReader(t *testing.T) {
	if got, err := readBounded(bytes.NewBufferString("1234"), 4); err != nil || string(got) != "1234" {
		t.Fatalf("exact limit: %q, %v", got, err)
	}
	if _, err := readBounded(bytes.NewBufferString("12345"), 4); err == nil {
		t.Fatal("expected overflow")
	}
	if _, err := readBounded(failingReader{}, 4); err == nil {
		t.Fatal("expected reader error")
	}
}

func TestReferenceLimitsAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if s, ds := Load(ctx, LoadOptions{Input: "http://localhost/canceled"}); s != nil || len(ds) == 0 {
		t.Fatal("canceled request accepted")
	}
	transport := handlerTransport(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, strings.Repeat(" ", 1024)) })
	spec := minimal + "components:\n  schemas:\n    X: {$ref: 'https://spec.example.test/x.yaml#/X'}\n"
	if s, ds := Load(t.Context(), LoadOptions{Inline: []byte(spec), RoundTripper: transport, AllowRemoteRefs: true, MaxBytes: 512}); s != nil || len(ds) == 0 {
		t.Fatal("oversized remote reference accepted")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x.yaml"), []byte(strings.Repeat(" ", 1024)), 0600); err != nil {
		t.Fatal(err)
	}
	spec = minimal + "components:\n  schemas:\n    X: {$ref: './x.yaml#/X'}\n"
	if s, ds := Load(t.Context(), LoadOptions{Inline: []byte(spec), BaseDir: dir, MaxBytes: 512}); s != nil || len(ds) == 0 {
		t.Fatal("oversized file reference accepted")
	}
}
