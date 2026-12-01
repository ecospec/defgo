package sse

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/defjs/defgo"
)

type chunkedReader struct {
	*bytes.Reader
	chunkSize int
}

func (r *chunkedReader) Read(p []byte) (int, error) {
	return r.Reader.Read(p[:min(len(p), r.chunkSize)])
}

func FuzzSSEParser(f *testing.F) {
	for _, seed := range []string{
		"", "\r", "\n", "\r\n", "data: a\r\n\r\n",
		"\xef\xbb\xbfdata: bom\n\n", "data: one\ndata: two\n\n", "data:\n\n",
		"id: good\n\nid: bad\x00id\ndata: x\n\n", "id: only\n\n",
		"retry: 25\ndata: x\n\n", ": comment\n:\n\n",
		"data: " + strings.Repeat("x", 4097) + "\n\n",
		strings.Repeat("data: abcdefgh\n", 600) + "\n",
	} {
		// One-byte reads split both CRLF and the UTF-8 BOM across reads.
		f.Add([]byte(seed), uint8(0), uint16(0))
		f.Add([]byte(seed), uint8(63), uint16(4080))
	}
	f.Fuzz(func(t *testing.T, data []byte, chunk uint8, buffer uint16) {
		chunkSize := 1 + int(chunk)%64
		maxBuf := 16 + int(buffer)%4081
		r := NewReader(&chunkedReader{Reader: bytes.NewReader(data), chunkSize: chunkSize}, maxBuf)
		maxEvents := len(data) + 16
		for range maxEvents {
			ev, err := r.Next()
			if strings.ContainsRune(ev.ID, '\x00') || len(ev.Data) > maxBuf {
				t.Fatalf("invalid event: ID=%q, data bytes=%d, limit=%d", ev.ID, len(ev.Data), maxBuf)
			}
			if err != nil {
				if fault, ok := errors.AsType[*defgo.Fault](err); ok {
					if fault.Code != defgo.FaultCapBufferExceeded {
						t.Fatalf("unexpected parser fault: %v", err)
					}
				} else if !errors.Is(err, io.EOF) {
					t.Fatalf("unexpected reader error: %v", err)
				}
				return
			}
		}
		t.Fatalf("parser did not terminate after %d events for %d bytes", maxEvents, len(data))
	})
}
