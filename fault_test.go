package defgo

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestFaultCodes(t *testing.T) {
	tests := []struct {
		code         FaultCode
		value, class string
	}{
		{FaultHTTPStatus, "HTTP_STATUS", "HTTP"},
		{FaultReqInputInvalid, "REQ_INPUT_INVALID", "REQ"},
		{FaultReqBuildFailed, "REQ_BUILD_FAILED", "REQ"},
		{FaultNetAborted, "NET_ABORTED", "NET"},
		{FaultNetTimeout, "NET_TIMEOUT", "NET"},
		{FaultNetUnreachable, "NET_UNREACHABLE", "NET"},
		{FaultNetBodyIncomplete, "NET_BODY_INCOMPLETE", "NET"},
		{FaultResMediaTypeInvalid, "RES_MEDIA_TYPE_INVALID", "RES"},
		{FaultResDecodeFailed, "RES_DECODE_FAILED", "RES"},
		{FaultResStructMismatch, "RES_STRUCT_MISMATCH", "RES"},
		{FaultExtInterceptorFailed, "EXT_INTERCEPTOR_FAILED", "EXT"},
		{FaultExtHookFailed, "EXT_HOOK_FAILED", "EXT"},
		{FaultExtObserverFailed, "EXT_OBSERVER_FAILED", "EXT"},
		{FaultCapBufferExceeded, "CAP_BUFFER_EXCEEDED", "CAP"},
		{FaultEnvUnsupported, "ENV_UNSUPPORTED", "ENV"},
	}
	for _, tt := range tests {
		if string(tt.code) != tt.value || tt.code.Class() != tt.class {
			t.Errorf("%q: class %q", tt.code, tt.code.Class())
		}
	}
	if FaultCode("CUSTOM").Class() != "CUSTOM" || FaultCode("").Class() != "" {
		t.Fatal("class without underscore")
	}
}

func TestFaultMetadata(t *testing.T) {
	meta := ResponseMeta{Status: 503, Headers: http.Header{"Retry-After": {"5"}}, URL: "https://api.test/v1/orders", Endpoint: "https://api.test/v1/", Attempt: 2, CorrelationID: "request-1"}
	f := NewFault(FaultNetTimeout, "timed out", context.DeadlineExceeded)
	if f.WithMeta(meta) != f || !reflect.DeepEqual(f.Meta(), meta) {
		t.Fatal("metadata not assigned")
	}
	meta.Headers["Retry-After"][0] = "10"
	if f.Headers.Get("Retry-After") != "5" {
		t.Fatal("input headers aliased")
	}
	out := f.Meta()
	out.Headers["Retry-After"][0] = "20"
	if f.Headers.Get("Retry-After") != "5" {
		t.Fatal("output headers aliased")
	}
	for _, text := range []string{"NET_TIMEOUT", "503", "timed out", context.DeadlineExceeded.Error()} {
		if !strings.Contains(f.Error(), text) {
			t.Errorf("Error %q missing %q", f.Error(), text)
		}
	}
	if f.Unwrap() != context.DeadlineExceeded {
		t.Fatal("wrong cause")
	}
	f.WithMeta(ResponseMeta{})
	if f.Headers != nil || !reflect.DeepEqual(f.Meta(), ResponseMeta{}) {
		t.Fatal("metadata not cleared")
	}
	if got := NewFault(FaultNetTimeout, "", nil).Error(); got != "NET_TIMEOUT" {
		t.Fatal(got)
	}
}

type OrderErr struct{ Reason string }

func TestWrappedFaults(t *testing.T) {
	meta := ResponseMeta{Status: 422, Headers: http.Header{"X-Test": {"yes"}}, URL: "https://api.test/orders", Endpoint: "https://api.test/", Attempt: 3, CorrelationID: "id"}
	sf := NewStatusFault(meta, OrderErr{Reason: "invalid order"}, context.DeadlineExceeded)
	if sf.Data.Reason != "invalid order" || !reflect.DeepEqual(sf.Meta(), meta) || !strings.Contains(sf.Error(), "HTTP status 422") {
		t.Fatalf("bad status fault: %+v", sf)
	}
	if sf.Unwrap() != sf.Fault {
		t.Fatal("status must unwrap to Fault")
	}
	for _, f := range []*Fault{NewFault(FaultNetTimeout, "timeout", context.DeadlineExceeded), sf.Fault} {
		err := fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", f))
		got, ok := AsFault(err)
		if !ok || got != f || CodeOf(err) != f.Code || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("broken fault chain: %v", err)
		}
	}
	err := fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", sf))
	got, ok := AsStatus[OrderErr](err)
	f, fok := AsFault(err)
	var direct *Fault
	var status *StatusFault[OrderErr]
	if !ok || got != sf || !fok || f != sf.Fault || CodeOf(err) != FaultHTTPStatus || !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &direct) || direct != sf.Fault || !errors.As(err, &status) || status != sf {
		t.Fatalf("broken status chain: %v", err)
	}
	if _, ok := AsStatus[string](err); ok {
		t.Fatal("matched wrong data type")
	}
	sf.Fault.Code = FaultNetTimeout
	if CodeOf(sf) != FaultNetTimeout {
		t.Fatal("explicit code ignored")
	}
	sf.Fault.Code = ""
	if CodeOf(sf) != FaultHTTPStatus {
		t.Fatal("missing fallback code")
	}
}

func TestNilFaults(t *testing.T) {
	var f *Fault
	var sf *StatusFault[OrderErr]
	if f.Error() != "<nil>" || f.Unwrap() != nil || f.WithMeta(ResponseMeta{}) != nil || !reflect.DeepEqual(f.Meta(), ResponseMeta{}) || CodeOf(f) != "" {
		t.Fatal("nil Fault")
	}
	for _, value := range []*StatusFault[OrderErr]{sf, {}} {
		if value.Error() != "<nil>" || value.Unwrap() != nil || CodeOf(value) != FaultHTTPStatus {
			t.Fatal("nil status fault")
		}
	}
	for _, err := range []error{nil, errors.New("x")} {
		if CodeOf(err) != "" {
			t.Fatal("unexpected code")
		}
		if value, ok := AsFault(err); ok || value != nil {
			t.Fatal("unexpected Fault")
		}
		if value, ok := AsStatus[OrderErr](err); ok || value != nil {
			t.Fatal("unexpected StatusFault")
		}
	}
}

func TestJoinedFaults(t *testing.T) {
	status := NewStatusFault(ResponseMeta{Status: 503}, OrderErr{Reason: "busy"}, context.DeadlineExceeded)
	err := errors.Join(errors.New("unrelated"), fmt.Errorf("branch: %w", errors.Join(status, ErrStreamNotSeekable)))
	if CodeOf(err) != FaultHTTPStatus || !errors.Is(err, ErrStreamNotSeekable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if got, ok := AsFault(err); !ok || got != status.Fault {
		t.Fatal(got, ok)
	}
	if got, ok := AsStatus[OrderErr](err); !ok || got != status {
		t.Fatal(got, ok)
	}
	first := NewFault(FaultNetTimeout, "first", nil)
	tree := errors.Join(first, err)
	if CodeOf(tree) != first.Code {
		t.Fatal("did not preserve depth-first error order")
	}
	if got, ok := AsFault(tree); !ok || got != first {
		t.Fatal(got, ok)
	}
	if got, ok := AsStatus[OrderErr](tree); !ok || got != status {
		t.Fatal(got, ok)
	}
	var typedNil *StatusFault[OrderErr]
	if CodeOf(errors.Join(errors.New("other"), typedNil)) != FaultHTTPStatus {
		t.Fatal("typed-nil status lost its code")
	}
}
