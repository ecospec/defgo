package defgo

import (
	"reflect"
	"testing"
	"unsafe"
)

func TestRequestLayout(t *testing.T) {
	if reflect.TypeFor[Request[int, string]]().Comparable() {
		t.Fatal("request descriptors must not be comparable")
	}
	if got, want := unsafe.Sizeof(Request[string, string]{}), unsafe.Sizeof(uintptr(0)); got != want {
		t.Fatalf("Request size = %d, want %d", got, want)
	}
}

func checkRequestTypes[In, Out any](t *testing.T, seen map[reflect.Type]bool) {
	t.Helper()
	type input struct {
		Val In `defgo:"-"`
	}
	typ := reflect.TypeOf(*GET[input, Out]("/", WithMeta(map[string]any{"name": "get"})))
	if typ.Comparable() || seen[typ] {
		t.Fatalf("comparable or repeated type: %v", typ)
	}
	seen[typ] = true
}

func checkRequestOutputs[In any](t *testing.T, seen map[reflect.Type]bool) {
	for _, fn := range []func(){
		func() { checkRequestTypes[In, [0]byte](t, seen) },
		func() { checkRequestTypes[In, [1]byte](t, seen) },
		func() { checkRequestTypes[In, [2]byte](t, seen) },
		func() { checkRequestTypes[In, [3]byte](t, seen) },
		func() { checkRequestTypes[In, [4]byte](t, seen) },
		func() { checkRequestTypes[In, [5]byte](t, seen) },
		func() { checkRequestTypes[In, [6]byte](t, seen) },
		func() { checkRequestTypes[In, [7]byte](t, seen) },
		func() { checkRequestTypes[In, [8]byte](t, seen) },
		func() { checkRequestTypes[In, [9]byte](t, seen) },
		func() { checkRequestTypes[In, [10]byte](t, seen) },
		func() { checkRequestTypes[In, [11]byte](t, seen) },
		func() { checkRequestTypes[In, [12]byte](t, seen) },
		func() { checkRequestTypes[In, [13]byte](t, seen) },
		func() { checkRequestTypes[In, [14]byte](t, seen) },
		func() { checkRequestTypes[In, [15]byte](t, seen) },
		func() { checkRequestTypes[In, [16]byte](t, seen) },
		func() { checkRequestTypes[In, [17]byte](t, seen) },
		func() { checkRequestTypes[In, [18]byte](t, seen) },
		func() { checkRequestTypes[In, [19]byte](t, seen) },
	} {
		fn()
	}
}

func TestTwoHundredRequestTypes(t *testing.T) {
	seen := make(map[reflect.Type]bool)
	checkRequestOutputs[[0]byte](t, seen)
	checkRequestOutputs[[1]byte](t, seen)
	checkRequestOutputs[[2]byte](t, seen)
	checkRequestOutputs[[3]byte](t, seen)
	checkRequestOutputs[[4]byte](t, seen)
	checkRequestOutputs[[5]byte](t, seen)
	checkRequestOutputs[[6]byte](t, seen)
	checkRequestOutputs[[7]byte](t, seen)
	checkRequestOutputs[[8]byte](t, seen)
	checkRequestOutputs[[9]byte](t, seen)
	if len(seen) != 200 {
		t.Fatalf("got %d types, want 200 Request types", len(seen))
	}
}
