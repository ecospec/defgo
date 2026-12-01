package ws

import (
	"context"
	"slices"
	"testing"
)

func FuzzWSFrame(f *testing.F) {
	for _, seed := range [][]byte{
		nil, {0x81}, serverFrame(1, true, []byte("hello")), serverFrame(2, true, []byte{0xff, 0}),
		serverFrame(9, true, []byte("ping")), serverFrame(10, true, nil),
		serverFrame(8, true, nil), serverFrame(8, true, []byte{3, 232, 'b', 'y', 'e'}),
		slices.Concat(serverFrame(1, false, []byte{0xe7}), serverFrame(9, true, []byte("ping")), serverFrame(0, true, []byte{0x95, 0x8c})),
		slices.Concat(serverFrame(2, false, nil), serverFrame(0, true, []byte{0xff})),
		serverFrame(1, true, []byte{0xff}), serverFrame(8, true, []byte{3, 232, 0xff}),
		{0x82, 126, 0x10, 1}, {0x82, 127, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
	} {
		f.Add(seed)
	}
	for _, seed := range malformedFrames() {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input []byte) {
		// Finite input plus nonblocking output bounds all I/O without fuzz-worker goroutines.
		c, wire := memoryConn(input, 4096)
		defer c.CloseNow()
		for messages := 0; ; messages++ {
			if messages > len(input)/2 {
				t.Fatal("parser failed to make progress")
			}
			_, data, err := c.Read(context.Background())
			if len(data) > 4096 {
				t.Fatalf("read limit bypassed: %d", len(data))
			}
			if err != nil {
				break
			}
		}
		for wire.output.Len() > 0 {
			frame, err := decodeClientFrame(&wire.output)
			if err != nil {
				t.Fatal(err)
			}
			if frame.opcode != 8 && frame.opcode != 10 {
				t.Fatalf("unexpected client opcode %x", frame.opcode)
			}
		}
	})
}
