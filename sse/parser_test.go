package sse

import (
	"cmp"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ecospec/defgo"
)

type parserChunks struct {
	parts []string
	tail  error
}

func (c *parserChunks) Read(p []byte) (int, error) {
	for len(c.parts) > 0 && c.parts[0] == "" {
		c.parts = c.parts[1:]
	}
	if len(c.parts) == 0 {
		return 0, cmp.Or(c.tail, io.EOF)
	}
	n := copy(p, c.parts[0])
	c.parts[0] = c.parts[0][n:]
	return n, nil
}

func TestParserWHATWG(t *testing.T) {
	tests := []struct {
		name, input string
		events      []RawEvent
		id          string
	}{
		{"LF", "data: one\ndata: two\n\n", []RawEvent{{Event: "message", Data: "one\ntwo"}}, ""},
		{"CR", "data: one\rdata: two\r\r", []RawEvent{{Event: "message", Data: "one\ntwo"}}, ""},
		{"CRLF", "data: one\r\ndata: two\r\n\r\n", []RawEvent{{Event: "message", Data: "one\ntwo"}}, ""},
		{"BOM", "\xef\xbb\xbfdata: first\n\n\xef\xbb\xbfdata: ignored\n\ndata: last\n\n", []RawEvent{{Event: "message", Data: "first"}, {Event: "message", Data: "last"}}, ""},
		{"empty data", "data:\n\ndata\n\n", []RawEvent{{Event: "message"}, {Event: "message"}}, ""},
		{"fields", ": comment\nevent: custom\nid: abc\ndata:  two spaces\nunknown: x\n\ndata: next\n\n", []RawEvent{{ID: "abc", Event: "custom", Data: " two spaces"}, {ID: "abc", Event: "message", Data: "next"}}, "abc"},
		{"ID NUL clear", "id: good\n\nid: bad\x00id\ndata: a\n\nid:\ndata: b\n\n", []RawEvent{{ID: "good", Event: "message", Data: "a"}, {Event: "message", Data: "b"}}, ""},
		{"ID only", "id: committed\n\nid: pending\n", nil, "committed"},
		{"discard trailing", "id: pending\ndata: lost\n", nil, ""},
		{"discard no newline", "data: lost", nil, ""},
		{"reset event without data", "event: custom\n\ndata: x\n\n", []RawEvent{{Event: "message", Data: "x"}}, ""},
		{"retry", "retry: 123\n\ndata: a\n\nretry: +1\nretry: １\nretry: 1x\nretry:\ndata: b\n\nretry: 0\ndata: c\n\n", []RawEvent{{Event: "message", Data: "a", Retry: 123 * time.Millisecond, HasRetry: true}, {Event: "message", Data: "b", Retry: 123 * time.Millisecond, HasRetry: true}, {Event: "message", Data: "c", HasRetry: true}}, ""},
		{"retry overflow", "retry: 999999999999999999999999999999999999\ndata: x\n\n", []RawEvent{{Event: "message", Data: "x", Retry: time.Duration(math.MaxInt64/int64(time.Millisecond)) * time.Millisecond, HasRetry: true}}, ""},
		{"invalid utf8", "data: a\xffb\n\n", []RawEvent{{Event: "message", Data: "a\ufffdb"}}, ""},
		{"split utf8 and long unknown", "longunknown: x\nlongunknown\ndata: café\n\n", []RawEvent{{Event: "message", Data: "café"}}, ""},
		{"leading newline before BOM", "\n\xef\xbb\xbfdata: ignored\n\ndata: kept\n\n", []RawEvent{{Event: "message", Data: "kept"}}, ""},
		{"BOM only first line", "\xef\xbb\xbf\n\ndata: kept\n\n", []RawEvent{{Event: "message", Data: "kept"}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for split := 0; split <= len(tt.input); split++ {
				r := newReader(&parserChunks{parts: []string{tt.input[:split], tt.input[split:]}}, 0)
				var got []RawEvent
				for {
					event, err := r.next()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, event)
				}
				if !reflect.DeepEqual(got, tt.events) || r.lastEventID() != tt.id {
					t.Fatalf("split %d: got %#v id %q; want %#v id %q", split, got, r.lastEventID(), tt.events, tt.id)
				}
			}
			var parts []string
			for i := range len(tt.input) {
				parts = append(parts, tt.input[i:i+1])
			}
			r := newReader(&parserChunks{parts: parts}, -1)
			for _, want := range tt.events {
				got, err := r.next()
				if err != nil || got != want {
					t.Fatalf("byte chunks: %#v %v", got, err)
				}
			}
			if _, err := r.next(); !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
		})
	}
}

func TestParserLimitsAndErrors(t *testing.T) {
	for _, input := range []string{strings.Repeat("x", 10000), "data: 12345\ndata: 12345\ndata: x\n\n"} {
		r := newReader(strings.NewReader(input), 11)
		_, err := r.next()
		if !errors.Is(err, defgo.ErrBodyTooLarge) {
			t.Fatal(err)
		}
		_, err = r.next()
		if !errors.Is(err, defgo.ErrBodyTooLarge) {
			t.Fatal(err)
		}
	}
	r := newReader(strings.NewReader("data: 12345\n\n"), 11)
	got, err := r.next()
	if err != nil || got.Data != "12345" {
		t.Fatalf("%+v %v", got, err)
	}
	sentinel := errors.New("read failure")
	r = newReader(&parserChunks{parts: []string{"data: complete\n\ndata: partial"}, tail: sentinel}, 0)
	if _, err = r.next(); err != nil {
		t.Fatal(err)
	}
	if _, err = r.next(); err != sentinel {
		t.Fatal(err)
	}
	if defaultMaxBufferSize != 64*1024 {
		t.Fatal("wrong default")
	}

	// Data + non-nil error returned on the same Read delivers complete events before error.
	r = newReader(dataWithErrReader{data: []byte("data: ok\n\ndata: tail"), err: sentinel}, 0)
	if ev, err := r.next(); err != nil || ev.Data != "ok" {
		t.Fatalf("got %+v %v", ev, err)
	}
	if _, err := r.next(); !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel, got %v", err)
	}

	// 100 consecutive empty (0, nil) reads yield io.ErrNoProgress.
	r = newReader(&emptyReadsReader{empty: 100}, 0)
	if _, err := r.next(); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("expected ErrNoProgress, got %v", err)
	}
	// Fewer than 100 empty reads recover cleanly once data arrives.
	r = newReader(&emptyReadsReader{empty: 3, data: "data: recovered\n\n"}, 0)
	if ev, err := r.next(); err != nil || ev.Data != "recovered" {
		t.Fatalf("got %+v %v", ev, err)
	}
	rLarge := newReader(strings.NewReader("data: "+strings.Repeat("x", 9000)+"\n\n"), 16384)
	if ev, err := rLarge.next(); err != nil || len(ev.Data) != 9000 {
		t.Fatalf("large line got len=%d err=%v", len(ev.Data), err)
	}
	releaseReader(rLarge)
}

type dataWithErrReader struct {
	data []byte
	err  error
}

func (r dataWithErrReader) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	return n, r.err
}

type emptyReadsReader struct {
	empty int
	data  string
}

func (r *emptyReadsReader) Read(p []byte) (int, error) {
	if r.empty > 0 {
		r.empty--
		return 0, nil
	}
	if r.data == "" {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}
