package ws

import (
	"bufio"
	"cmp"
	"context"
	crand "crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

func isValidWireCloseCode(code int) bool {
	return code >= 1000 && code <= 1003 || code >= 1007 && code <= 1014 || code >= 3000 && code <= 4999
}

type defaultDialer struct{ cr *wire.ClientRuntime }

func (d defaultDialer) Dial(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
	var result DialResponse
	parsed, err := url.Parse(u)
	if err != nil {
		return result, err
	}
	if parsed.Scheme == "ws" || parsed.Scheme == "wss" {
		parsed.Scheme = "http" + parsed.Scheme[2:]
	} else if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return result, errors.New("ws: unsupported websocket URL scheme")
	}
	if err = validateProtocols(o.Subprotocols); err != nil {
		return result, err
	}
	if o.HTTPClient != nil && o.HTTPClient.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, o.HTTPClient.Timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return result, err
	}
	var nonce [16]byte
	_, _ = crand.Read(nonce[:])
	key := base64.StdEncoding.EncodeToString(nonce[:])
	h := make(http.Header, len(o.Headers)+4)
	wire.MergeHeaders(h, o.Headers)
	req.Host = h.Get("Host")
	h.Del("Host")
	h.Del("Sec-WebSocket-Protocol")
	h.Del("Sec-WebSocket-Extensions")
	h.Set("Connection", "Upgrade")
	h.Set("Upgrade", "websocket")
	h.Set("Sec-WebSocket-Version", "13")
	h.Set("Sec-WebSocket-Key", key)
	if len(o.Subprotocols) > 0 {
		h.Set("Sec-WebSocket-Protocol", strings.Join(o.Subprotocols, ", "))
	}
	req.Header = h
	cr := d.cr
	if cr == nil {
		cr = &wire.ClientRuntime{MaxResponseBytes: 64 << 20, MaxDrainBytes: 4096}
	}
	rt := cr.Transport
	if o.HTTPClient != nil && o.HTTPClient.Transport != nil {
		rt = o.HTTPClient.Transport
	} else if rt == nil {
		rt = http.DefaultTransport
	}
	if t, ok := rt.(*http.Transport); ok {
		c := t.Clone()
		c.Protocols = new(http.Protocols)
		c.Protocols.SetHTTP1(true)
		if tc := c.TLSClientConfig; tc != nil && len(tc.NextProtos) > 0 {
			if tc.NextProtos = slices.DeleteFunc(slices.Clone(tc.NextProtos), func(p string) bool { return p == "h2" }); len(tc.NextProtos) == 0 {
				tc.NextProtos = []string{"http/1.1"}
			}
		}
		rt = c
		defer c.CloseIdleConnections()
	}
	resp, err := wire.ApplyMiddlewares(rt, cr.AttemptMiddleware).RoundTrip(req)
	if err != nil {
		if resp != nil {
			_ = wire.DrainAndClose(resp.Body, 0)
		}
		return result, cmp.Or(context.Cause(ctx), err)
	}
	if resp == nil {
		return result, errors.New("ws: websocket transport returned nil response")
	}
	if result.Status, result.Headers = resp.StatusCode, resp.Header.Clone(); resp.StatusCode != http.StatusSwitchingProtocols {
		var body []byte
		if limit := cr.MaxDrainBytes; limit > 0 {
			if cr.MaxResponseBytes > 0 && cr.MaxResponseBytes < limit {
				limit = cr.MaxResponseBytes
			}
			body, _ = io.ReadAll(io.LimitReader(resp.Body, limit))
		}
		_ = resp.Body.Close()
		return result, &defgo.HTTPError{StatusCode: result.Status, Header: result.Headers.Clone(), Body: body, Method: http.MethodGet, URL: u}
	}
	fail := func(msg string) (DialResponse, error) {
		_ = wire.DrainAndClose(resp.Body, 0)
		return result, errors.New(msg)
	}
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept, exts, ps := resp.Header.Values("Sec-WebSocket-Accept"), resp.Header.Values("Sec-WebSocket-Extensions"), resp.Header.Values("Sec-WebSocket-Protocol")
	if !headerContainsToken(resp.Header, "Connection", "upgrade") || !headerContainsToken(resp.Header, "Upgrade", "websocket") ||
		len(accept) != 1 || accept[0] != base64.StdEncoding.EncodeToString(sum[:]) ||
		slices.ContainsFunc(exts, func(s string) bool { return s != "" }) || len(ps) > 1 {
		return fail("ws: invalid websocket upgrade response")
	}
	if len(ps) == 1 && ps[0] != "" {
		if !wire.ValidToken(ps[0]) || !slices.Contains(o.Subprotocols, ps[0]) {
			return fail("ws: invalid Sec-WebSocket-Protocol")
		}
		result.Subprotocol = ps[0]
	}
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if !ok || isNil(rwc) {
		return fail("websocket upgrade body is not an io.ReadWriteCloser")
	}
	result.Conn = &rfc6455Conn{rwc: rwc, reader: bufio.NewReaderSize(rwc, 4096), readLimit: cmp.Or(cr.MaxResponseBytes, 64<<20)}
	return result, nil
}
func headerContainsToken(h http.Header, key, token string) bool {
	for _, value := range h.Values(key) {
		for part := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

const (
	maxMessageFragments  = 4096
	maxEmptyOrCtrlFrames = 1024
)

type rfc6455Conn struct {
	rwc                     io.ReadWriteCloser
	reader                  *bufio.Reader
	readLimit               int64
	readHdr                 [8]byte
	writeBuf                []byte
	onPong                  func([]byte)
	onCancelOnce            sync.Once
	onCancel                func()
	readMu, writeMu         sync.Mutex
	closeOnce, closeNowOnce sync.Once
	closing, closed         atomic.Bool
	closeErr, closeNowErr   error
}

var _ Conn = (*rfc6455Conn)(nil)

func (c *rfc6455Conn) setOnPong(fn func([]byte)) {
	c.onPong = fn
}

func (c *rfc6455Conn) interruptIO(ctx context.Context) func() bool {
	if ctx.Done() == nil {
		return nil
	}
	c.onCancelOnce.Do(func() { c.onCancel = func() { _ = c.CloseNow() } })
	return context.AfterFunc(ctx, c.onCancel)
}
func validateWrite(typ MessageType, data []byte) error {
	if typ != MessageText && typ != MessageBinary {
		return errors.New("invalid websocket message type")
	}
	if typ == MessageText && !utf8.Valid(data) {
		return errors.New("invalid UTF-8 in outgoing websocket text")
	}
	return nil
}
func (c *rfc6455Conn) writeNoWatch(typ MessageType, data []byte) error {
	if err := validateWrite(typ, data); err != nil {
		return err
	}
	return c.writeFrame(byte(typ), data)
}
func (c *rfc6455Conn) writeControlOrData(ctx context.Context, opcode byte, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if stop := c.interruptIO(ctx); stop != nil {
		defer stop()
	}
	err := c.writeFrame(opcode, data)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
func (c *rfc6455Conn) Write(ctx context.Context, typ MessageType, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateWrite(typ, data); err != nil {
		return err
	}
	return c.writeControlOrData(ctx, byte(typ), data)
}

// Ping sends an RFC 6455 Ping control frame with payload (at most 125 bytes).
func (c *rfc6455Conn) Ping(ctx context.Context, payload []byte) error {
	if len(payload) > 125 {
		return errors.New("ws: ping payload exceeds 125 bytes")
	}
	return c.writeControlOrData(ctx, 9, payload)
}
func (c *rfc6455Conn) pingNoWatch(payload []byte) error {
	return c.writeFrame(9, payload)
}
func (c *rfc6455Conn) writeFrame(opcode byte, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() || c.closing.Load() && opcode != 8 {
		return io.ErrClosedPipe
	}
	n, buf := len(data), c.writeBuf
	total := 14 + n
	if cap(buf) < total {
		buf = make([]byte, total)
		if total <= 64<<10 {
			c.writeBuf = buf
		}
	} else {
		buf = buf[:total]
	}
	off := 0
	if n <= 125 {
		off, buf[9] = 8, 0x80|byte(n)
	} else if n <= 65535 {
		off, buf[7] = 6, 0x80|126
		binary.BigEndian.PutUint16(buf[8:10], uint16(n))
	} else {
		buf[1] = 0x80 | 127
		binary.BigEndian.PutUint64(buf[2:10], uint64(n))
	}
	buf[off] = 0x80 | opcode
	mask := rand.Uint32()
	key := buf[10:14]
	binary.NativeEndian.PutUint32(key, mask)
	dst, i := buf[14:], 0
	if n >= 8 {
		mask64, sp, dp := uint64(mask)<<32|uint64(mask), unsafe.Pointer(unsafe.SliceData(data)), unsafe.Pointer(unsafe.SliceData(dst))
		for ; i+8 <= n; i += 8 {
			*(*uint64)(unsafe.Add(dp, i)) = *(*uint64)(unsafe.Add(sp, i)) ^ mask64
		}
	}
	for ; i < n; i++ {
		dst[i] = data[i] ^ key[i&3]
	}
	if err := writeFull(c.rwc, buf[off:]); err != nil {
		_ = c.CloseNow()
		return err
	}
	return nil
}
func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
func (c *rfc6455Conn) Read(ctx context.Context) (MessageType, []byte, error) {
	return c.read(ctx, true)
}
func (c *rfc6455Conn) readNoWatch(ctx context.Context) (MessageType, []byte, error) {
	return c.read(ctx, false)
}
func (c *rfc6455Conn) read(ctx context.Context, watch bool) (typ MessageType, data []byte, err error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if watch {
		if stop := c.interruptIO(ctx); stop != nil {
			defer stop()
		}
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	defer func() {
		if err != nil {
			_ = c.CloseNow()
		}
		if ctx.Err() != nil {
			typ, data, err = 0, nil, ctx.Err()
		}
	}()
	var fragBuf []byte
	var fragType MessageType
	var fragCount, emptyOrCtrl, utf8Checked int
	for {
		if c.closed.Load() {
			return 0, nil, io.ErrClosedPipe
		}
		if _, err := io.ReadFull(c.reader, c.readHdr[:2]); err != nil {
			return 0, nil, err
		}
		h0, h1 := c.readHdr[0], c.readHdr[1]
		fin, opcode, control := h0&0x80 != 0, h0&0xf, h0&8 != 0
		if h0&0x70 != 0 || h1&0x80 != 0 || (opcode > 2 && (opcode < 8 || opcode > 10)) ||
			(control && (!fin || h1&0x7f > 125)) || (!control && (opcode == 0) == (fragType == 0)) {
			return 0, nil, c.fail(StatusProtocolError, "invalid websocket frame")
		}
		n := uint64(h1 & 0x7f)
		if n >= 126 {
			if _, err := io.ReadFull(c.reader, c.readHdr[:2+6*int(n-126)]); err != nil {
				return 0, nil, err
			}
			if n == 126 {
				if n = uint64(binary.BigEndian.Uint16(c.readHdr[:2])); n < 126 {
					return 0, nil, c.fail(StatusProtocolError, "non-minimal frame length")
				}
			} else if n = binary.BigEndian.Uint64(c.readHdr[:8]); n>>63 != 0 || n <= 65535 {
				return 0, nil, c.fail(StatusProtocolError, "invalid 64-bit frame length")
			}
		}
		if !control {
			if fragCount++; fragCount > maxMessageFragments {
				return 0, nil, c.fail(StatusPolicyViolation, "too many websocket fragments")
			}
		}
		if (!control && !fin && n == 0) || (control && opcode != 8) {
			if emptyOrCtrl++; emptyOrCtrl > maxEmptyOrCtrlFrames {
				return 0, nil, c.fail(StatusPolicyViolation, "too many empty or control frames")
			}
		}
		var acc uint64
		if !control {
			acc = uint64(len(fragBuf))
		}
		if n > uint64(int(^uint(0)>>1))-acc || c.readLimit > 0 && (n > uint64(c.readLimit) || acc+n > uint64(c.readLimit)) {
			_ = c.Close(int(StatusMessageTooBig), "message too big")
			return 0, nil, fmt.Errorf("%w: websocket message exceeded read limit", defgo.ErrBodyTooLarge)
		}
		payload := make([]byte, int(n))
		if n > 0 {
			if _, err := io.ReadFull(c.reader, payload); err != nil {
				return 0, nil, err
			}
		}
		switch opcode {
		case 8:
			code, reason := StatusNoStatusRcvd, ""
			if len(payload) == 1 {
				return 0, nil, c.fail(StatusProtocolError, "invalid close payload")
			}
			if len(payload) >= 2 {
				if code, reason = StatusCode(binary.BigEndian.Uint16(payload)), string(payload[2:]); !isValidWireCloseCode(int(code)) {
					return 0, nil, c.fail(StatusProtocolError, "invalid close code")
				} else if !utf8.ValidString(reason) {
					return 0, nil, c.fail(StatusInvalidFramePayloadData, "invalid UTF-8")
				}
			}
			return 0, nil, c.fail(code, reason)
		case 9:
			if err := c.writeFrame(10, payload); err != nil {
				return 0, nil, err
			}
			continue
		case 10:
			if c.onPong != nil {
				c.onPong(payload)
			}
			continue
		case 1, 2:
			fragType = MessageType(opcode)
		}
		if fragBuf == nil {
			fragBuf = payload
		} else {
			fragBuf = append(fragBuf, payload...)
		}
		if fragType == MessageText {
			var ok bool
			utf8Checked, ok = validUTF8Prefix(fragBuf, utf8Checked, fin)
			if !ok {
				return 0, nil, c.fail(StatusInvalidFramePayloadData, "invalid UTF-8")
			}
		}
		if fin {
			return fragType, fragBuf, nil
		}
	}
}

func validUTF8Prefix(b []byte, checked int, fin bool) (int, bool) {
	tail := b[checked:]
	if utf8.Valid(tail) {
		return len(b), true
	}
	if fin {
		return checked, false
	}
	for {
		r, size := utf8.DecodeRune(tail)
		if r == utf8.RuneError && size == 1 {
			if !utf8.FullRune(tail) {
				return len(b) - len(tail), true
			}
			return checked, false
		}
		tail = tail[size:]
	}
}
func (c *rfc6455Conn) fail(code StatusCode, reason string) error {
	_ = c.Close(int(code), reason)
	return CloseError{Code: code, Reason: reason}
}

// Close sends one close frame and releases the connection without waiting for a peer echo.
func (c *rfc6455Conn) Close(code int, reason string) error {
	if !isValidWireCloseCode(code) && !(code == int(StatusNoStatusRcvd) && reason == "") {
		return errors.New("invalid websocket close code")
	}
	if len(reason) > 123 || !utf8.ValidString(reason) {
		return errors.New("invalid websocket close reason")
	}
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		timer := time.AfterFunc(time.Second, func() { _ = c.CloseNow() })
		defer timer.Stop()
		var payload []byte
		if code != int(StatusNoStatusRcvd) {
			payload = append(binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(reason)), uint16(code)), reason...)
		}
		c.closeErr = cmp.Or(c.writeFrame(8, payload), c.CloseNow())
	})
	return c.closeErr
}

// CloseNow interrupts blocked I/O without waiting for either I/O mutex.
func (c *rfc6455Conn) CloseNow() error {
	c.closeNowOnce.Do(func() {
		c.closed.Store(true)
		c.closeNowErr = c.rwc.Close()
	})
	return c.closeNowErr
}
