package ws_test

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/ecospec/defgo/ws"
)

func TestWebSocketLayout(t *testing.T) {
	if reflect.TypeFor[ws.WebSocketOp[int, string, string]]().Comparable() {
		t.Fatal("WebSocket descriptors must not be comparable")
	}
	if got, want := unsafe.Sizeof(ws.WebSocketOp[int, string, string]{}), unsafe.Sizeof(uintptr(0)); got != want {
		t.Fatalf("WebSocketOp size = %d, want %d", got, want)
	}
}
