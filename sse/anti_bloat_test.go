package sse_test

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/ecospec/defgo/sse"
)

func TestEventStreamLayout(t *testing.T) {
	if reflect.TypeFor[sse.EventStreamOp[int, string]]().Comparable() {
		t.Fatal("SSE descriptors must not be comparable")
	}
	if got, want := unsafe.Sizeof(sse.EventStreamOp[string, error]{}), unsafe.Sizeof(uintptr(0)); got != want {
		t.Fatalf("EventStreamOp size = %d, want %d", got, want)
	}
}
