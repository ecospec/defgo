package sse

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/ecospec/defgo"
)

const defaultMaxBufferSize = 64 * 1024

var errBufferFault = fmt.Errorf("%w: SSE buffer limit exceeded", defgo.ErrBodyTooLarge)

// RawEvent is a parsed SSE event before decoding by an EventMux.
type RawEvent struct {
	ID, Event, Data string
	Retry           time.Duration
	HasRetry        bool
}

type reader struct {
	onID                                                 func([]byte)
	src                                                  io.Reader
	buf                                                  [4096]byte
	pos, end, max                                        int
	eofErr                                               error
	first, skipLF, hasData, hasRetry, bufValid, bufHasCR bool
	event, prevEv                                        string
	data, lineBuf, lastID, pendingID                     []byte
	retry                                                time.Duration
	terminal                                             error
}

func newReader(r io.Reader, maxBufferSize int) *reader {
	if maxBufferSize <= 0 {
		maxBufferSize = defaultMaxBufferSize
	}
	return &reader{src: r, max: maxBufferSize, first: true}
}

func (r *reader) lastEventID() string { return string(r.lastID) }

func (r *reader) truncated() bool {
	return len(r.lineBuf) > 0 || r.hasData || r.event != ""
}

func (r *reader) setID(id string) {
	if id != "" {
		r.lastID = append(r.lastID[:0], id...)
		r.pendingID = append(r.pendingID[:0], id...)
	}
}

func (r *reader) refill() error {
	if r.eofErr != nil {
		r.pos, r.end = 0, 0
		return r.eofErr
	}
	for range 100 {
		n, err := r.src.Read(r.buf[:])
		if n > 0 {
			chunk := r.buf[:n]
			r.pos, r.end, r.eofErr = 0, n, err
			r.bufValid = utf8.Valid(chunk)
			r.bufHasCR = bytes.IndexByte(chunk, '\r') >= 0
			return nil
		}
		if err != nil {
			r.pos, r.end = 0, 0
			return err
		}
	}
	r.pos, r.end = 0, 0
	return io.ErrNoProgress
}

func (r *reader) readLine() ([]byte, bool, error) {
	r.lineBuf = r.lineBuf[:0]
	lineValid := true
	for {
		if r.pos == r.end {
			if err := r.refill(); err != nil {
				return nil, false, err
			}
		}
		avail := r.buf[r.pos:r.end]
		if r.skipLF && avail[0] == '\n' {
			r.skipLF = false
			r.pos++
			continue
		}
		r.skipLF = false
		nl := bytes.IndexByte(avail, '\n')
		if r.bufHasCR {
			scan := avail
			if nl >= 0 {
				scan = avail[:nl]
			}
			if cr := bytes.IndexByte(scan, '\r'); cr >= 0 {
				nl, r.skipLF = cr, true
			}
		}
		n := len(avail)
		if nl >= 0 {
			n = nl
		}
		if len(r.lineBuf)+n > r.max {
			return nil, false, errBufferFault
		}
		if nl < 0 {
			lineValid = lineValid && r.bufValid
			r.lineBuf = append(r.lineBuf, avail...)
			r.pos = r.end
			continue
		}
		r.pos += n + 1
		if len(r.lineBuf) == 0 {
			return avail[:n], r.bufValid, nil
		}
		r.lineBuf = append(r.lineBuf, avail[:n]...)
		return r.lineBuf, lineValid && r.bufValid, nil
	}
}

func (r *reader) next() (RawEvent, error) {
	ev, err := r.nextRaw()
	if err == nil {
		ev.ID, ev.Data = string(r.lastID), string(r.data)
	}
	return ev, err
}

func findColon(line []byte) int {
	limit := min(len(line), 8)
	for i := range limit {
		if line[i] == ':' {
			return i
		}
	}
	if len(line) > 8 {
		return findColonSlow(line)
	}
	return -1
}

func findColonSlow(line []byte) int {
	if j := bytes.IndexByte(line[8:], ':'); j >= 0 {
		return 8 + j
	}
	return -1
}

func hasNUL(b []byte) bool {
	if len(b) <= 8 {
		return slices.Contains(b, 0)
	}
	return bytes.IndexByte(b, 0) >= 0
}

func (r *reader) nextRaw() (RawEvent, error) {
	if r.terminal != nil {
		return RawEvent{}, r.terminal
	}
	r.data = r.data[:0]
	for {
		var line []byte
		var valid bool
		if r.pos < r.end && !r.skipLF && !r.bufHasCR {
			avail := r.buf[r.pos:r.end]
			if avail[0] == '\n' {
				r.pos++
				r.first = false
				goto emptyLine
			}
			if nl := bytes.IndexByte(avail, '\n'); nl >= 0 && nl <= r.max {
				r.pos += nl + 1
				line, valid = avail[:nl], r.bufValid
				goto parseLine
			}
		}
		{
			var err error
			if line, valid, err = r.readLine(); err != nil {
				r.terminal = err
				return RawEvent{}, err
			}
		}
	parseLine:
		if r.first {
			r.first = false
			if len(line) >= 3 && line[0] == 0xef && line[1] == 0xbb && line[2] == 0xbf {
				line = line[3:]
			}
		}
		if len(line) > 0 {
			if line[0] == ':' {
				continue
			}
			if !valid && !utf8.Valid(line) {
				line = []byte(string(bytes.Runes(line)))
			}
			var field, value []byte
			if colon := findColon(line); colon > 0 {
				field, value = line[:colon], line[colon+1:]
				if len(value) > 0 && value[0] == ' ' {
					value = value[1:]
				}
			} else {
				field = line
			}
			switch string(field) {
			case "data":
				if rem := r.max - len(r.data); len(value) > rem || (r.hasData && len(value) == rem) {
					r.terminal = errBufferFault
					return RawEvent{}, r.terminal
				}
				if r.hasData {
					r.data = append(r.data, '\n')
				}
				r.data, r.hasData = append(r.data, value...), true
			case "event":
				if string(value) != r.prevEv {
					r.prevEv = string(value)
				}
				r.event = r.prevEv
			case "id":
				if !hasNUL(value) {
					r.pendingID = append(r.pendingID[:0], value...)
				}
			case "retry":
				const maxMS = math.MaxInt64 / int64(time.Millisecond)
				var ms int64
				for _, c := range value {
					if c < '0' || c > '9' {
						ms = -1
						break
					}
					d := int64(c - '0')
					if ms > (maxMS-d)/10 {
						ms = maxMS
					} else {
						ms = ms*10 + d
					}
				}
				if len(value) > 0 && ms >= 0 {
					r.retry, r.hasRetry = time.Duration(ms)*time.Millisecond, true
				}
			}
			continue
		}
	emptyLine:
		if !bytes.Equal(r.pendingID, r.lastID) {
			r.lastID = append(r.lastID[:0], r.pendingID...)
			if r.onID != nil {
				r.onID(r.lastID)
			}
		}
		ev, emit := cmp.Or(r.event, "message"), r.hasData
		r.hasData, r.event = false, ""
		if emit {
			return RawEvent{Event: ev, Retry: r.retry, HasRetry: r.hasRetry}, nil
		}
	}
}
