package ws

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/defjs/defgo"
)

// StatusCode is a WebSocket close status, including locally reported statuses.
type StatusCode int

const (
	StatusNormalClosure           StatusCode = 1000
	StatusGoingAway               StatusCode = 1001
	StatusProtocolError           StatusCode = 1002
	StatusUnsupportedData         StatusCode = 1003
	StatusNoStatusRcvd            StatusCode = 1005
	StatusAbnormalClosure         StatusCode = 1006
	StatusInvalidFramePayloadData StatusCode = 1007
	StatusPolicyViolation         StatusCode = 1008
	StatusMessageTooBig           StatusCode = 1009
	StatusMandatoryExtension      StatusCode = 1010
	StatusInternalError           StatusCode = 1011
	StatusServiceRestart          StatusCode = 1012
	StatusTryAgainLater           StatusCode = 1013
	StatusBadGateway              StatusCode = 1014
	StatusTLSHandshake            StatusCode = 1015
)

// CloseError reports the status and reason received from a peer or a protocol failure.
type CloseError struct {
	Code   StatusCode
	Reason string
}

func (e CloseError) Error() string {
	return fmt.Sprintf("websocket closed: %d %s", e.Code, e.Reason)
}

// CloseStatus extracts a close status through wrapped errors, or returns -1.
func CloseStatus(err error) StatusCode {
	if e, ok := errors.AsType[CloseError](err); ok {
		return e.Code
	}
	if e, ok := errors.AsType[*CloseError](err); ok && e != nil {
		return e.Code
	}
	return -1
}

func isValidWireCloseCode(code int) bool {
	return code >= 1000 && code <= 1003 || code >= 1007 && code <= 1014 || code >= 3000 && code <= 4999
}

type defaultDialer struct{ client *defgo.Client }

func (d defaultDialer) Dial(ctx context.Context, u string, o DialOptions) (DialResponse, error) {
	result := DialResponse{}
	parsed, err := url.Parse(u)
	if err != nil {
		return result, err
	}
	switch parsed.Scheme {
	case "ws":
		parsed.Scheme = "http"
	case "wss":
		parsed.Scheme = "https"
	case "http", "https":
	default:
		return result, errors.New("unsupported websocket URL scheme")
	}
	if err := validateProtocols(o.Subprotocols); err != nil {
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
	req.Header = make(http.Header)
	mergeHeaders(req.Header, o.Headers)
	if host := req.Header.Get("Host"); host != "" {
		req.Host = host
	}
	req.Header.Del("Host")
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return result, err
	}
	key := base64.StdEncoding.EncodeToString(nonce[:])
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", key)
	req.Header.Del("Sec-WebSocket-Protocol")
	req.Header.Del("Sec-WebSocket-Extensions")
	if len(o.Subprotocols) > 0 {
		req.Header.Set("Sec-WebSocket-Protocol", strings.Join(o.Subprotocols, ", "))
	}
	rt := http.DefaultTransport
	if o.HTTPClient != nil && o.HTTPClient.Transport != nil {
		rt = o.HTTPClient.Transport
	} else if d.client != nil && d.client.HTTPTransport() != nil {
		rt = d.client.HTTPTransport()
	}
	if t, ok := rt.(*http.Transport); ok {
		cloned := t.Clone()
		p := new(http.Protocols)
		p.SetHTTP1(true)
		cloned.Protocols = p
		if cloned.TLSClientConfig != nil && len(cloned.TLSClientConfig.NextProtos) > 0 {
			cloned.TLSClientConfig.NextProtos = slices.DeleteFunc(slices.Clone(cloned.TLSClientConfig.NextProtos), func(p string) bool { return p == "h2" })
			if len(cloned.TLSClientConfig.NextProtos) == 0 {
				cloned.TLSClientConfig.NextProtos = []string{"http/1.1"}
			}
		}
		rt = cloned
		// Upgraded connections are detached; failed upgrades must not retain idle connections.
		defer cloned.CloseIdleConnections()
	}
	resp, err := rt.RoundTrip(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return result, networkFault(ctx, err)
	}
	if resp == nil {
		return result, errors.New("websocket transport returned nil response")
	}
	result.Status, result.Headers = resp.StatusCode, resp.Header.Clone()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		maxDrainBytes := int64(4096)
		if d.client != nil {
			maxDrainBytes = d.client.MaxDrainBytes()
		}
		if resp.Body != nil {
			_ = defgo.DrainAndClose(resp.Body, maxDrainBytes)
		}
		return result, defgo.NewFault(defgo.FaultHTTPStatus, "websocket upgrade rejected", nil).WithMeta(defgo.ResponseMeta{Status: result.Status, Headers: result.Headers})
	}
	fail := func(message string) (DialResponse, error) {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return result, errors.New(message)
	}
	if !headerContainsToken(resp.Header, "Connection", "upgrade") || !headerContainsToken(resp.Header, "Upgrade", "websocket") {
		return fail("invalid websocket Connection or Upgrade header")
	}
	digest := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := resp.Header.Values("Sec-WebSocket-Accept")
	if len(accept) != 1 || accept[0] != base64.StdEncoding.EncodeToString(digest[:]) {
		return fail("invalid Sec-WebSocket-Accept")
	}
	for _, ext := range resp.Header.Values("Sec-WebSocket-Extensions") {
		if ext != "" {
			return fail("unexpected Sec-WebSocket-Extensions")
		}
	}
	protocols := resp.Header.Values("Sec-WebSocket-Protocol")
	if len(protocols) > 1 {
		return fail("multiple Sec-WebSocket-Protocol values")
	}
	if len(protocols) == 1 && protocols[0] != "" {
		if !isHTTPToken(protocols[0]) || !slices.Contains(o.Subprotocols, protocols[0]) {
			return fail("unexpected or invalid Sec-WebSocket-Protocol")
		}
		result.Subprotocol = protocols[0]
	}
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if !ok || isNil(rwc) {
		return fail("websocket upgrade body is not an io.ReadWriteCloser")
	}
	readLimit := int64(64 << 20)
	if d.client != nil && d.client.MaxResponseBytes() > 0 {
		readLimit = d.client.MaxResponseBytes()
	}
	result.Conn = &rfc6455Conn{rwc: rwc, reader: bufio.NewReaderSize(rwc, 4096), readLimit: readLimit}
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

func isHTTPToken(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c > 126 || c <= 32 || strings.ContainsRune("()<>@,;:\\\"/[]?={}", c) {
			return false
		}
	}
	return true
}

type rfc6455Conn struct {
	rwc          io.ReadWriteCloser
	reader       *bufio.Reader
	readLimit    int64
	readMu       sync.Mutex
	writeMu      sync.Mutex
	closeOnce    sync.Once
	closeNowOnce sync.Once
	closing      atomic.Bool
	closed       atomic.Bool
	closeErr     error
	closeNowErr  error
}

var _ WSConn = (*rfc6455Conn)(nil)

// interruptIO owns cancellation only while a call is active, never for the session lifetime.
func (c *rfc6455Conn) interruptIO(ctx context.Context) func() {
	if ctx.Done() == nil {
		return func() {}
	}
	stop := context.AfterFunc(ctx, func() { _ = c.CloseNow() })
	return func() { stop() }
}

func (c *rfc6455Conn) Write(ctx context.Context, typ MessageType, data []byte) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if typ != MessageText && typ != MessageBinary {
		return errors.New("invalid websocket message type")
	}
	if typ == MessageText && !utf8.Valid(data) {
		return errors.New("invalid UTF-8 in outgoing websocket text")
	}
	stop := c.interruptIO(ctx)
	defer stop()
	err = c.writeFrame(byte(typ), data)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (c *rfc6455Conn) writeFrame(opcode byte, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() || c.closing.Load() && opcode != 8 {
		return io.ErrClosedPipe
	}
	var key [4]byte
	if _, err := rand.Read(key[:]); err != nil {
		return err
	}
	headerLen := 2
	switch {
	case len(data) > 65535:
		headerLen += 8
	case len(data) > 125:
		headerLen += 2
	}
	buf := make([]byte, headerLen+4+len(data))
	buf[0] = 0x80 | opcode
	switch headerLen {
	case 2:
		buf[1] = 0x80 | byte(len(data))
	case 4:
		buf[1] = 0x80 | 126
		binary.BigEndian.PutUint16(buf[2:4], uint16(len(data)))
	case 10:
		buf[1] = 0x80 | 127
		binary.BigEndian.PutUint64(buf[2:10], uint64(len(data)))
	}
	copy(buf[headerLen:], key[:])
	for i, b := range data {
		buf[headerLen+4+i] = b ^ key[i%4]
	}
	if err := writeFull(c.rwc, buf); err != nil {
		// A partial frame cannot be retried on this connection.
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

func (c *rfc6455Conn) Read(ctx context.Context) (typ MessageType, data []byte, err error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	stop := c.interruptIO(ctx)
	defer stop()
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
	for {
		if c.closed.Load() {
			return 0, nil, io.ErrClosedPipe
		}
		var header [2]byte
		if _, err := io.ReadFull(c.reader, header[:]); err != nil {
			return 0, nil, err
		}
		fin, opcode := header[0]&0x80 != 0, header[0]&0xf
		if header[0]&0x70 != 0 {
			return 0, nil, c.fail(StatusProtocolError, "non-zero RSV bits")
		}
		if header[1]&0x80 != 0 {
			return 0, nil, c.fail(StatusProtocolError, "server sent masked frame")
		}
		switch opcode {
		case 0, 1, 2, 8, 9, 10:
		default:
			return 0, nil, c.fail(StatusProtocolError, "reserved opcode")
		}
		control := opcode >= 8
		n := uint64(header[1] & 0x7f)
		if control && (!fin || n > 125) {
			return 0, nil, c.fail(StatusProtocolError, "invalid control frame")
		}
		if !control && (opcode == 0 && fragType == 0 || opcode != 0 && fragType != 0) {
			return 0, nil, c.fail(StatusProtocolError, "invalid fragmentation sequence")
		}
		switch n {
		case 126:
			var extended [2]byte
			if _, err := io.ReadFull(c.reader, extended[:]); err != nil {
				return 0, nil, err
			}
			n = uint64(binary.BigEndian.Uint16(extended[:]))
			if n < 126 {
				return 0, nil, c.fail(StatusProtocolError, "non-minimal frame length")
			}
		case 127:
			var extended [8]byte
			if _, err := io.ReadFull(c.reader, extended[:]); err != nil {
				return 0, nil, err
			}
			n = binary.BigEndian.Uint64(extended[:])
			if n>>63 != 0 || n <= 65535 {
				return 0, nil, c.fail(StatusProtocolError, "invalid 64-bit frame length")
			}
		}
		accumulated := uint64(0)
		if !control {
			accumulated = uint64(len(fragBuf))
		}
		if n > uint64(int(^uint(0)>>1))-accumulated || c.readLimit > 0 && (n > uint64(c.readLimit) || accumulated+n > uint64(c.readLimit)) {
			_ = c.Close(int(StatusMessageTooBig), "message too big")
			return 0, nil, defgo.NewFault(defgo.FaultCapBufferExceeded, "websocket message exceeded read limit", defgo.ErrBufferExceeded)
		}
		payload := make([]byte, int(n))
		if _, err := io.ReadFull(c.reader, payload); err != nil {
			return 0, nil, err
		}
		switch opcode {
		case 8:
			if len(payload) == 1 {
				return 0, nil, c.fail(StatusProtocolError, "one-byte close payload")
			}
			code, reason := StatusNoStatusRcvd, ""
			if len(payload) >= 2 {
				code, reason = StatusCode(binary.BigEndian.Uint16(payload)), string(payload[2:])
				if !isValidWireCloseCode(int(code)) {
					return 0, nil, c.fail(StatusProtocolError, "invalid close code")
				}
				if !utf8.ValidString(reason) {
					return 0, nil, c.fail(StatusInvalidFramePayloadData, "invalid UTF-8")
				}
			}
			_ = c.Close(int(code), reason)
			return 0, nil, CloseError{Code: code, Reason: reason}
		case 9:
			if err := c.writeFrame(10, payload); err != nil {
				return 0, nil, err
			}
			continue
		case 10:
			continue
		case 1, 2:
			fragType = MessageType(opcode)
		}
		if fragBuf == nil {
			fragBuf = payload
		} else {
			fragBuf = append(fragBuf, payload...)
		}
		if fin {
			if fragType == MessageText && !utf8.Valid(fragBuf) {
				return 0, nil, c.fail(StatusInvalidFramePayloadData, "invalid UTF-8")
			}
			return fragType, fragBuf, nil
		}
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
		// Bound the best-effort close even when a peer stops reading or a writer is blocked.
		timer := time.AfterFunc(time.Second, func() { _ = c.CloseNow() })
		defer timer.Stop()
		var payload []byte
		if code != int(StatusNoStatusRcvd) {
			payload = make([]byte, 2+len(reason))
			binary.BigEndian.PutUint16(payload, uint16(code))
			copy(payload[2:], reason)
		}
		c.closeErr = c.writeFrame(8, payload)
		if err := c.CloseNow(); c.closeErr == nil {
			c.closeErr = err
		}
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
