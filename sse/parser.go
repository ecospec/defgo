package sse

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/ecospec/defgo"
)

const defaultMaxBufferSize = 64 * 1024

// RawEvent is a parsed SSE event before decoding by an EventMux.
type RawEvent struct {
	ID       string
	Event    string
	Data     string
	Retry    time.Duration
	HasRetry bool
}

// reader parses one SSE connection. It is consumed by a single goroutine.
type reader struct {
	onID                     func(string)
	input                    *bufio.Reader
	max                      int
	first                    bool
	skipLF                   bool
	lastID, pendingID, event string
	data                     []byte
	hasData                  bool
	retry                    time.Duration
	hasRetry                 bool
	terminal                 error
}

func newReader(r io.Reader, maxBufferSize int) *reader {
	if maxBufferSize <= 0 {
		maxBufferSize = defaultMaxBufferSize
	}
	return &reader{input: bufio.NewReader(r), max: maxBufferSize, first: true}
}

func (r *reader) lastEventID() string { return r.lastID }

func bufferFault() error {
	return fmt.Errorf("%w: SSE buffer limit exceeded", defgo.ErrBodyTooLarge)
}

func (r *reader) line() (string, error) {
	var line []byte
	for {
		b, err := r.input.ReadByte()
		if err != nil {
			return "", err
		}
		if r.skipLF {
			r.skipLF = false
			if b == '\n' {
				continue
			}
		}
		if b == '\r' || b == '\n' {
			r.skipLF = b == '\r'
			if r.first {
				line = bytes.TrimPrefix(line, []byte{0xef, 0xbb, 0xbf})
				r.first = false
			}
			return string(bytes.Runes(line)), nil
		}
		if len(line) >= r.max {
			return "", bufferFault()
		}
		line = append(line, b)
	}
}

func (r *reader) next() (RawEvent, error) {
	for {
		if r.terminal != nil {
			return RawEvent{}, r.terminal
		}
		line, err := r.line()
		if err != nil {
			r.terminal = err
			return RawEvent{}, err
		}
		if line == "" {
			r.lastID = r.pendingID
			if r.onID != nil {
				r.onID(r.lastID)
			}
			raw := RawEvent{ID: r.lastID, Event: r.event, Data: string(r.data), Retry: r.retry, HasRetry: r.hasRetry}
			if raw.Event == "" {
				raw.Event = "message"
			}
			emit := r.hasData
			r.data, r.hasData, r.event = r.data[:0], false, ""
			if emit {
				return raw, nil
			}
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "data":
			extra := len(value)
			if r.hasData {
				extra++
			}
			if extra > r.max-len(r.data) {
				r.terminal = bufferFault()
				return RawEvent{}, r.terminal
			}
			if r.hasData {
				r.data = append(r.data, '\n')
			}
			r.data = append(r.data, value...)
			r.hasData = true
		case "event":
			r.event = value
		case "id":
			if !strings.ContainsRune(value, '\x00') {
				r.pendingID = value
			}
		case "retry":
			if value == "" {
				continue
			}
			const maxMS = int64(math.MaxInt64) / int64(time.Millisecond)
			var ms int64
			valid := true
			for i := range len(value) {
				if value[i] < '0' || value[i] > '9' {
					valid = false
					break
				}
				digit := int64(value[i] - '0')
				if ms > (maxMS-digit)/10 {
					ms = maxMS
				} else {
					ms = ms*10 + digit
				}
			}
			if valid {
				r.retry, r.hasRetry = time.Duration(ms)*time.Millisecond, true
			}
		}
	}
}
