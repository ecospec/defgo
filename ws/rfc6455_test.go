package ws

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	internalwire "github.com/ecospec/defgo/internal/wire"
)

type testSocket struct {
	net.Conn
	reader *bufio.Reader
	mu     sync.Mutex
}

func acceptTestSocket(t *testing.T, w http.ResponseWriter, r *http.Request, protocol string) (*testSocket, error) {
	t.Helper()
	key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	if err != nil || len(key) != 16 || r.Header.Get("Sec-WebSocket-Version") != "13" {
		return nil, errors.New("invalid websocket request")
	}
	h := w.Header().Clone()
	h.Set("Connection", "Upgrade")
	h.Set("Upgrade", "websocket")
	h.Set("Sec-WebSocket-Accept", testAccept(r.Header.Get("Sec-WebSocket-Key")))
	if protocol != "" {
		h.Set("Sec-WebSocket-Protocol", protocol)
	}
	return hijackTestSocket(t, w, h)
}

func testAccept(key string) string {
	h := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(h[:])
}

func hijackTestSocket(t *testing.T, w http.ResponseWriter, h http.Header) (*testSocket, error) {
	t.Helper()
	conn, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return nil, err
	}
	// httptest.Server does not own hijacked connections.
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := h.Write(rw); err != nil {
		_ = conn.Close()
		return nil, err
	}
	_, _ = rw.WriteString("\r\n")
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &testSocket{Conn: conn, reader: rw.Reader}, nil
}

type testWireFrame struct {
	opcode byte
	fin    bool
	len7   byte
	data   []byte
	mask   [4]byte
}

// decodeClientFrame independently checks client masking and minimal length encoding.
func decodeClientFrame(r io.Reader) (testWireFrame, error) {
	var f testWireFrame
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return f, err
	}
	if h[0]&0x70 != 0 || h[1]&0x80 == 0 {
		return f, errors.New("client frame is unmasked or has RSV bits")
	}
	f.fin, f.opcode, f.len7 = h[0]&0x80 != 0, h[0]&15, h[1]&127
	n := uint64(f.len7)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
		if n < 126 {
			return f, errors.New("non-minimal client length")
		}
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		n = binary.BigEndian.Uint64(b[:])
		if n <= 65535 {
			return f, errors.New("non-minimal client length")
		}
	}
	if n > 2<<20 || f.opcode >= 8 && (!f.fin || n > 125) {
		return f, errors.New("invalid client length or control frame")
	}
	if _, err := io.ReadFull(r, f.mask[:]); err != nil {
		return f, err
	}
	f.data = make([]byte, int(n))
	if _, err := io.ReadFull(r, f.data); err != nil {
		return f, err
	}
	for i := range f.data {
		f.data[i] ^= f.mask[i%4]
	}
	return f, nil
}

func serverFrame(opcode byte, fin bool, data []byte) []byte {
	b := []byte{opcode, 0}
	if fin {
		b[0] |= 0x80
	}
	switch {
	case len(data) <= 125:
		b[1] = byte(len(data))
	case len(data) <= 65535:
		b[1] = 126
		b = binary.BigEndian.AppendUint16(b, uint16(len(data)))
	default:
		b[1] = 127
		b = binary.BigEndian.AppendUint64(b, uint64(len(data)))
	}
	return append(b, data...)
}

func (c *testSocket) Read(context.Context) (MessageType, []byte, error) {
	f, err := decodeClientFrame(c.reader)
	if err != nil {
		return 0, nil, err
	}
	if f.opcode == 8 {
		return 0, nil, io.EOF
	}
	return MessageType(f.opcode), f.data, nil
}
func (c *testSocket) Write(_ context.Context, typ MessageType, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return writeFull(c.Conn, serverFrame(byte(typ), true, data))
}
func (c *testSocket) Close(code StatusCode, reason string) error {
	data := binary.BigEndian.AppendUint16(nil, uint16(code))
	err := c.Write(context.Background(), 8, append(data, reason...))
	_ = c.Conn.Close()
	return err
}
func (c *testSocket) CloseNow() error { return c.Conn.Close() }

// memorySocket provides finite input and nonblocking output for parser and fuzz checks.
type memorySocket struct {
	input  *bytes.Reader
	output bytes.Buffer
	closed bool
}

func (s *memorySocket) Read(p []byte) (int, error)  { return s.input.Read(p) }
func (s *memorySocket) Write(p []byte) (int, error) { return s.output.Write(p) }
func (s *memorySocket) Close() error                { s.closed = true; return nil }
func memoryConn(data []byte, limit int64) (*rfc6455Conn, *memorySocket) {
	s := &memorySocket{input: bytes.NewReader(data)}
	return &rfc6455Conn{rwc: s, reader: bufio.NewReaderSize(s, 4096), readLimit: limit}, s
}

func TestCloseStatusAndCodes(t *testing.T) {
	for _, err := range []error{CloseError{Code: StatusGoingAway, Reason: "bye"}, &CloseError{Code: StatusGoingAway}} {
		if CloseStatus(fmt.Errorf("wrapped: %w", err)) != StatusGoingAway || err.Error() == "" {
			t.Fatal(err)
		}
	}
	var nilClose *CloseError
	for _, err := range []error{nil, io.EOF, nilClose} {
		if CloseStatus(err) != -1 {
			t.Fatalf("status for %T", err)
		}
	}
	for code := -1; code <= 5001; code++ {
		want := code == 1000 || code == 1001 || code == 1002 || code == 1003 || code >= 1007 && code <= 1014 || code >= 3000 && code <= 4999
		if isValidWireCloseCode(code) != want {
			t.Fatalf("wire code %d", code)
		}
	}
}

func TestFrameLengthsAndMasking(t *testing.T) {
	for _, n := range []int{0, 1, 125, 126, 65535, 65536, 100000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			payload := bytes.Repeat([]byte("x"), n)
			c, wire := memoryConn(serverFrame(2, true, payload), 1<<20)
			typ, got, err := c.Read(t.Context())
			if err != nil || typ != MessageBinary || !bytes.Equal(got, payload) {
				t.Fatalf("read %d: %v", len(got), err)
			}
			before := slices.Clone(payload)
			var keys [][4]byte
			for range 3 {
				if err := c.Write(t.Context(), MessageBinary, payload); err != nil {
					t.Fatal(err)
				}
				f, err := decodeClientFrame(&wire.output)
				if err != nil || !f.fin || f.opcode != 2 || !bytes.Equal(f.data, payload) {
					t.Fatalf("client frame %+v: %v", f, err)
				}
				keys = append(keys, f.mask)
			}
			if keys[0] == keys[1] && keys[1] == keys[2] {
				t.Fatal("mask reused")
			}
			if !bytes.Equal(before, payload) {
				t.Fatal("write mutated caller payload")
			}
		})
	}
}

func TestFragmentsAndControlFrames(t *testing.T) {
	for _, typ := range []MessageType{MessageText, MessageBinary} {
		t.Run(fmt.Sprint(typ), func(t *testing.T) {
			payload := []byte("A界B")
			if typ == MessageBinary {
				payload = []byte{0xff, 0, 0xfe, 1, 2}
			}
			input := slices.Concat(serverFrame(byte(typ), false, payload[:2]), serverFrame(9, true, []byte{0, 0xff, 3}), serverFrame(10, true, []byte("unsolicited")), serverFrame(0, true, payload[2:]))
			c, wire := memoryConn(input, 64)
			gotType, got, err := c.Read(t.Context())
			if err != nil || gotType != typ || !bytes.Equal(got, payload) {
				t.Fatalf("%d %x %v", gotType, got, err)
			}
			f, err := decodeClientFrame(&wire.output)
			if err != nil || f.opcode != 10 || !bytes.Equal(f.data, []byte{0, 0xff, 3}) || wire.output.Len() != 0 {
				t.Fatalf("pong %+v %v", f, err)
			}
		})
	}
	// Control payloads do not count toward the fragmented message's limit.
	c, _ := memoryConn(slices.Concat(serverFrame(1, false, []byte("123")), serverFrame(9, true, []byte("12345")), serverFrame(0, true, []byte("45"))), 5)
	if _, got, err := c.Read(t.Context()); err != nil || string(got) != "12345" {
		t.Fatalf("%s %v", got, err)
	}
}

func malformedFrames() map[string][]byte {
	cases := map[string][]byte{
		"masked": {0x81, 0x80}, "fragmented-ping": {9, 0}, "large-ping": {0x89, 126}, "large-pong": {0x8a, 127}, "large-close": {0x88, 126},
		"unexpected-continuation": {0x80, 0},
		"interrupted-text":        slices.Concat(serverFrame(1, false, []byte("a")), serverFrame(1, true, []byte("b"))),
		"interrupted-binary":      slices.Concat(serverFrame(2, false, nil), serverFrame(2, true, nil)),
		"nonminimal-16":           {0x82, 126, 0, 125}, "nonminimal-64": {0x82, 127, 0, 0, 0, 0, 0, 0, 0xff, 0xff},
		"length-high-bit": {0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 0}, "one-byte-close": {0x88, 1, 0},
	}
	for _, bit := range []byte{0x10, 0x20, 0x40} {
		cases[fmt.Sprintf("rsv-%x", bit)] = []byte{0x81 | bit, 0}
	}
	for _, op := range []byte{3, 4, 5, 6, 7, 11, 12, 13, 14, 15} {
		cases[fmt.Sprintf("reserved-%x", op)] = []byte{0x80 | op, 0}
	}
	for _, code := range []int{999, 1004, 1005, 1006, 1015, 2000, 2999, 5000} {
		cases[fmt.Sprintf("close-%d", code)] = serverFrame(8, true, binary.BigEndian.AppendUint16(nil, uint16(code)))
	}
	return cases
}

func TestInvalidServerFrames(t *testing.T) {
	cases := malformedFrames()
	cases["utf8-text"] = serverFrame(1, true, []byte{0xff})
	cases["utf8-fragment"] = slices.Concat(serverFrame(1, false, []byte{0xe7}), serverFrame(0, true, []byte{0xff}))
	cases["utf8-close"] = serverFrame(8, true, []byte{3, 232, 0xff})
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			c, wire := memoryConn(input, 4096)
			_, _, err := c.Read(t.Context())
			want := StatusProtocolError
			if strings.HasPrefix(name, "utf8-") {
				want = StatusInvalidFramePayloadData
			}
			if CloseStatus(err) != want || !wire.closed {
				t.Fatalf("error %v closed=%v", err, wire.closed)
			}
			f, err := decodeClientFrame(&wire.output)
			if err != nil || f.opcode != 8 || len(f.data) < 2 || StatusCode(binary.BigEndian.Uint16(f.data)) != want {
				t.Fatalf("close frame %+v %v", f, err)
			}
		})
	}
}

func TestReadLimitBeforeAllocation(t *testing.T) {
	for name, input := range map[string][]byte{
		"single":       {0x82, 126, 0x10, 0},
		"huge":         {0x82, 127, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		"fragment-sum": slices.Concat(serverFrame(1, false, []byte("123")), []byte{0x80, 3}),
		"control":      {0x89, 6},
	} {
		t.Run(name, func(t *testing.T) {
			c, wire := memoryConn(input, 5)
			_, _, err := c.Read(t.Context())
			if !errors.Is(err, defgo.ErrBodyTooLarge) || !wire.closed {
				t.Fatalf("%v closed=%v", err, wire.closed)
			}
			f, err := decodeClientFrame(&wire.output)
			if err != nil || f.opcode != 8 || binary.BigEndian.Uint16(f.data) != 1009 {
				t.Fatalf("%+v %v", f, err)
			}
		})
	}
}

func TestCloseFrames(t *testing.T) {
	for _, data := range [][]byte{nil, {3, 232}, {3, 233, 'b', 'y', 'e'}, {0x0b, 0xb8}, {0x13, 0x87}} {
		c, wire := memoryConn(slices.Concat(serverFrame(1, false, []byte("unfinished")), serverFrame(8, true, data)), 100)
		_, _, err := c.Read(t.Context())
		want := StatusNoStatusRcvd
		if len(data) >= 2 {
			want = StatusCode(binary.BigEndian.Uint16(data))
		}
		if CloseStatus(err) != want || !wire.closed {
			t.Fatalf("%v closed=%v", err, wire.closed)
		}
		f, err := decodeClientFrame(&wire.output)
		if err != nil || f.opcode != 8 || !bytes.Equal(f.data, data) {
			t.Fatalf("%+v %v", f, err)
		}
	}
	for _, tc := range []struct {
		code   int
		reason string
	}{{999, ""}, {1005, "no"}, {1000, "\xff"}, {1000, strings.Repeat("x", 124)}} {
		c, wire := memoryConn(nil, 100)
		if err := c.Close(tc.code, tc.reason); err == nil || wire.closed || wire.output.Len() != 0 {
			t.Fatalf("accepted invalid close %+v", tc)
		}
	}
	c, wire := memoryConn(nil, 100)
	for range 3 {
		if err := c.Close(1000, strings.Repeat("x", 123)); err != nil {
			t.Fatal(err)
		}
	}
	f, err := decodeClientFrame(&wire.output)
	if err != nil || len(f.data) != 125 || wire.output.Len() != 0 {
		t.Fatalf("close was not sent once: %+v %v", f, err)
	}
	if err := c.Write(t.Context(), MessageBinary, nil); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if _, _, err := c.Read(t.Context()); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

func TestHandshakeValidation(t *testing.T) {
	cases := []struct {
		name      string
		protocols []string
		change    func(http.Header)
		valid     bool
	}{
		{"valid", []string{"chat"}, func(h http.Header) { h.Set("Sec-WebSocket-Protocol", "chat") }, true},
		{"tokens", nil, func(h http.Header) {
			h["Connection"] = []string{"keep-alive", "other, uPgRaDe"}
			h["Upgrade"] = []string{"other", "WebSocket"}
		}, true},
		{"bad-accept", nil, func(h http.Header) { h.Set("Sec-WebSocket-Accept", "wrong") }, false},
		{"missing-accept", nil, func(h http.Header) { h.Del("Sec-WebSocket-Accept") }, false},
		{"duplicate-accept", nil, func(h http.Header) { h.Add("Sec-WebSocket-Accept", h.Get("Sec-WebSocket-Accept")) }, false},
		{"bad-connection", nil, func(h http.Header) { h.Set("Connection", "upgrades") }, false},
		{"bad-upgrade", nil, func(h http.Header) { h.Set("Upgrade", "websockets") }, false},
		{"extensions", nil, func(h http.Header) { h.Set("Sec-WebSocket-Extensions", "permessage-deflate") }, false},
		{"protocol-unrequested", nil, func(h http.Header) { h.Set("Sec-WebSocket-Protocol", "chat") }, false},
		{"protocol-other", []string{"chat"}, func(h http.Header) { h.Set("Sec-WebSocket-Protocol", "other") }, false},
		{"protocol-list", []string{"chat", "other"}, func(h http.Header) { h.Set("Sec-WebSocket-Protocol", "chat, other") }, false},
		{"protocol-multiple", []string{"chat"}, func(h http.Header) { h["Sec-Websocket-Protocol"] = []string{"chat", "chat"} }, false},
		{"protocol-empty-then-unrequested", nil, func(h http.Header) { h["Sec-Websocket-Protocol"] = []string{"", "chat"} }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			requests := make(chan *http.Request, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r
				h := http.Header{}
				h.Set("Connection", "Upgrade")
				h.Set("Upgrade", "websocket")
				h.Set("Sec-WebSocket-Accept", testAccept(r.Header.Get("Sec-WebSocket-Key")))
				tc.change(h)
				conn, err := hijackTestSocket(t, w, h)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.CloseNow()
				_, _ = io.Copy(io.Discard, conn.Conn)
			}))
			t.Cleanup(server.Close)
			headers := http.Header{"Host": {"custom.test"}, "X-Custom": {"keep"}, "Sec-Websocket-Protocol": {"accidental"}, "Sec-Websocket-Extensions": {"accidental"}}
			resp, err := (defaultDialer{}).Dial(testContext(t), strings.Replace(server.URL, "http:", "ws:", 1), DialOptions{Headers: headers, Subprotocols: tc.protocols})
			if (err == nil) != tc.valid || resp.Status != 101 {
				t.Fatalf("%+v %v", resp, err)
			}
			if resp.Conn != nil {
				_ = resp.Conn.CloseNow()
			}
			r := await(t, requests)
			key, keyErr := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
			if keyErr != nil || len(key) != 16 || r.Host != "custom.test" || r.Header.Get("Sec-WebSocket-Version") != "13" || r.Header.Get("X-Custom") != "keep" || r.Header.Get("Sec-WebSocket-Protocol") != strings.Join(tc.protocols, ", ") || r.Header.Get("Sec-WebSocket-Extensions") != "" {
				t.Fatalf("bad request %+v", r)
			}
			if headers.Get("Sec-WebSocket-Protocol") != "accidental" || headers.Get("Host") != "custom.test" {
				t.Fatal("mutated caller headers")
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func upgradeResponse(r *http.Request, body io.ReadCloser) *http.Response {
	h := make(http.Header)
	h.Set("Connection", "Upgrade")
	h.Set("Upgrade", "websocket")
	h.Set("Sec-WebSocket-Accept", testAccept(r.Header.Get("Sec-WebSocket-Key")))
	return &http.Response{StatusCode: 101, Header: h, Body: body}
}

type trackedBody struct {
	io.Reader
	closed bool
	read   int
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += n
	return n, err
}
func (b *trackedBody) Close() error { b.closed = true; return nil }

func TestCustomRoundTripper(t *testing.T) {
	for _, mode := range []string{"working", "readonly", "bad-header", "rejected", "roundtrip-error", "nil-response", "nil-body"} {
		t.Run(mode, func(t *testing.T) {
			body := &trackedBody{Reader: strings.NewReader(strings.Repeat("x", 10000))}
			_, socket := memoryConn(serverFrame(1, true, []byte("hello")), 100)
			rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp := upgradeResponse(r, body)
				switch mode {
				case "working":
					resp.Body = socket
				case "bad-header":
					resp.Header.Del("Upgrade")
				case "rejected":
					resp.StatusCode = 403
				case "roundtrip-error":
					return resp, io.ErrUnexpectedEOF
				case "nil-response":
					return nil, nil
				case "nil-body":
					resp.Body = nil
				}
				return resp, nil
			})
			resp, err := (defaultDialer{}).Dial(t.Context(), "http://example.test", DialOptions{HTTPClient: &http.Client{Transport: rt}})
			if mode == "working" {
				if err != nil {
					t.Fatal(err)
				}
				typ, data, err := resp.Conn.Read(t.Context())
				if err != nil || typ != MessageText || string(data) != "hello" {
					t.Fatalf("%d %s %v", typ, data, err)
				}
				_ = resp.Conn.CloseNow()
				if !socket.closed {
					t.Fatal("not closed")
				}
				return
			}
			if err == nil {
				t.Fatal("expected error")
			}
			if mode != "nil-response" && mode != "nil-body" && !body.closed {
				t.Fatal("body not closed")
			}
			if mode == "readonly" && !strings.Contains(err.Error(), "ReadWriteCloser") {
				t.Fatal(err)
			}
			if mode == "rejected" {
				httpErr, ok := errors.AsType[*defgo.HTTPError](err)
				if !ok || httpErr.StatusCode != 403 || httpErr.Header.Get("Upgrade") != "websocket" || body.read > 4096 {
					t.Fatalf("%+v read=%d err=%v", httpErr, body.read, err)
				}
			}
		})
	}
}

func TestDialTransportPrecedenceAndReadLimit(t *testing.T) {
	var calls [2]int
	makeTransport := func(i int) http.RoundTripper {
		return roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls[i]++
			_, s := memoryConn(slices.Concat(serverFrame(1, false, []byte("abc")), serverFrame(0, true, []byte("def"))), 100)
			return upgradeResponse(r, s), nil
		})
	}
	d := defaultDialer{internalwire.ExtractClient(defgo.NewClient(defgo.WithTransport(makeTransport(0)), defgo.WithMaxResponseBytes(5)))}
	for _, client := range []*http.Client{nil, {}, {Transport: makeTransport(1)}} {
		resp, err := d.Dial(t.Context(), "ws://example.test", DialOptions{HTTPClient: client})
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = resp.Conn.Read(t.Context())
		if !errors.Is(err, defgo.ErrBodyTooLarge) {
			t.Fatal(err)
		}
	}
	if calls != [2]int{2, 1} {
		t.Fatal(calls)
	}
}

func TestHandshakeTLSForcesHTTP1(t *testing.T) {
	for _, protos := range [][]string{nil, {"h2"}, {"h2", "http/1.1"}} {
		t.Run(fmt.Sprint(protos), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			seen := make(chan string, 1)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seen <- r.Proto + "/" + r.TLS.NegotiatedProtocol
				conn, err := acceptTestSocket(t, w, r, "")
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.CloseNow()
				typ, data, err := conn.Read(r.Context())
				if err == nil {
					_ = conn.Write(r.Context(), typ, data)
				}
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			t.Cleanup(server.Close)
			transport := server.Client().Transport.(*http.Transport).Clone()
			transport.ForceAttemptHTTP2 = true
			// Transport.Clone itself initializes HTTP/2 defaults; establish that stdlib baseline first.
			_ = transport.Clone()
			transport.TLSClientConfig.NextProtos = slices.Clone(protos)
			originalProtocols := transport.Protocols
			t.Cleanup(transport.CloseIdleConnections)
			resp, err := (defaultDialer{}).Dial(testContext(t), strings.Replace(server.URL, "https:", "wss:", 1), DialOptions{HTTPClient: &http.Client{Transport: transport, Timeout: time.Second}})
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Conn.CloseNow()
			proto := await(t, seen)
			if !strings.HasPrefix(proto, "HTTP/1.1/") || strings.HasSuffix(proto, "/h2") {
				t.Fatal(proto)
			}
			if !slices.Equal(transport.TLSClientConfig.NextProtos, protos) || transport.Protocols != originalProtocols {
				t.Fatal("mutated caller transport")
			}
			// Dial's handshake context has already been canceled; the upgraded socket stays usable.
			if err := resp.Conn.Write(testContext(t), MessageText, []byte("still open")); err != nil {
				t.Fatal(err)
			}
			if _, data, err := resp.Conn.Read(testContext(t)); err != nil || string(data) != "still open" {
				t.Fatalf("%s %v", data, err)
			}
		})
	}
}

func TestHandshakeTimeoutAndValidation(t *testing.T) {
	assertNoGoroutineLeaks(t)
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })
	_, err := (defaultDialer{}).Dial(t.Context(), "ws://example.test", DialOptions{HTTPClient: &http.Client{Transport: rt, Timeout: 10 * time.Millisecond}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	for _, u := range []string{"ftp://example.test", "://bad", "http://[bad"} {
		if _, err := (defaultDialer{}).Dial(t.Context(), u, DialOptions{}); err == nil {
			t.Fatal(u)
		}
	}
	for _, p := range []string{"", "a,b", "a/b", "a b", "a\t", "中文"} {
		if _, err := (defaultDialer{}).Dial(t.Context(), "ws://example.test", DialOptions{Subprotocols: []string{p}}); err == nil {
			t.Fatal(p)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (defaultDialer{}).Dial(ctx, "ws://example.test", DialOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type signaledConn struct {
	net.Conn
	entered chan struct{}
	once    sync.Once
}

func (c *signaledConn) Read(p []byte) (int, error) {
	c.once.Do(func() { close(c.entered) })
	return c.Conn.Read(p)
}
func (c *signaledConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.entered) })
	return c.Conn.Write(p)
}
func pipeConn(t *testing.T) (*rfc6455Conn, *signaledConn, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	s := &signaledConn{Conn: a, entered: make(chan struct{})}
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	return &rfc6455Conn{rwc: s, reader: bufio.NewReaderSize(s, 4096), readLimit: 4096}, s, b
}

func TestIOCancellation(t *testing.T) {
	for _, write := range []bool{false, true} {
		for _, pre := range []bool{false, true} {
			t.Run(fmt.Sprintf("write=%v/pre=%v", write, pre), func(t *testing.T) {
				assertNoGoroutineLeaks(t)
				c, s, _ := pipeConn(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if pre {
					cancel()
				}
				done := make(chan error, 1)
				go func() {
					if write {
						done <- c.Write(ctx, MessageText, []byte("blocked"))
					} else {
						_, _, err := c.Read(ctx)
						done <- err
					}
				}()
				if !pre {
					await(t, s.entered)
					cancel()
				}
				if err := await(t, done); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				if pre && c.closed.Load() {
					t.Fatal("pre-canceled operation closed an idle connection")
				}
				if !pre && !c.closed.Load() {
					t.Fatal("cancellation failed to close connection")
				}
			})
		}
	}
	for _, write := range []bool{false, true} {
		c, wire := memoryConn(serverFrame(1, true, []byte("ok")), 10)
		ctx, cancel := context.WithCancel(t.Context())
		if write {
			if err := c.Write(ctx, MessageText, []byte("ok")); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, _, err := c.Read(ctx); err != nil {
				t.Fatal(err)
			}
		}
		cancel()
		if wire.closed {
			t.Fatal("completed operation retained cancellation")
		}
	}
}

func TestConcurrentWriteClose(t *testing.T) {
	assertNoGoroutineLeaks(t)
	c, _, peer := pipeConn(t)
	var wg sync.WaitGroup
	var closes atomic.Int64
	wg.Go(func() {
		defer peer.Close()
		for {
			f, err := decodeClientFrame(peer)
			if err != nil {
				return
			}
			if f.opcode == 8 {
				closes.Add(1)
			} else if closes.Load() != 0 {
				t.Error("data written after close")
			}
		}
	})
	for range 24 {
		wg.Go(func() { _ = c.Write(t.Context(), MessageText, []byte("concurrent")) })
	}
	for range 8 {
		wg.Go(func() { _ = c.Close(1000, "") })
	}
	wg.Go(func() { _ = c.CloseNow() })
	wg.Wait()
	if closes.Load() > 1 {
		t.Fatal("duplicate close frames")
	}
}

func TestCloseInterruptsBlockedIO(t *testing.T) {
	for _, graceful := range []bool{false, true} {
		t.Run(fmt.Sprint(graceful), func(t *testing.T) {
			assertNoGoroutineLeaks(t)
			c, s, _ := pipeConn(t)
			done := make(chan error, 1)
			go func() { done <- c.Write(context.Background(), MessageText, []byte("blocked")) }()
			await(t, s.entered)
			closed := make(chan error, 1)
			go func() {
				if graceful {
					closed <- c.Close(1000, "")
				} else {
					closed <- c.CloseNow()
				}
			}()
			await(t, closed)
			if err := await(t, done); err == nil {
				t.Fatal("blocked write succeeded")
			}
		})
	}
}

func TestWriteValidationAndTruncatedFrames(t *testing.T) {
	c, wire := memoryConn(nil, 100)
	for _, tc := range []struct {
		typ  MessageType
		data []byte
	}{{0, nil}, {8, nil}, {MessageText, []byte{0xff}}} {
		if err := c.Write(t.Context(), tc.typ, tc.data); err == nil {
			t.Fatal("invalid write accepted")
		}
	}
	if wire.output.Len() != 0 || wire.closed {
		t.Fatal("invalid write changed socket")
	}
	for _, input := range [][]byte{nil, {0x81}, {0x82, 126, 0}, {0x82, 127, 0}, {0x81, 2, 'a'}} {
		c, wire := memoryConn(input, 1<<20)
		if _, _, err := c.Read(t.Context()); err == nil || !wire.closed {
			t.Fatalf("%x: %v", input, err)
		}
	}
}

type shortWriter struct {
	bytes.Buffer
	zero bool
	fail bool
}

func (w *shortWriter) Write(b []byte) (int, error) {
	if w.fail {
		return 0, io.ErrClosedPipe
	}
	if w.zero {
		return 0, nil
	}
	return w.Buffer.Write(b[:min(2, len(b))])
}
func TestWriteFull(t *testing.T) {
	w := &shortWriter{}
	if err := writeFull(w, []byte("hello")); err != nil || w.String() != "hello" {
		t.Fatal(err, w.String())
	}
	w.zero = true
	if err := writeFull(w, []byte("x")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	w.fail = true
	if err := writeFull(w, []byte("x")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

func TestDialNilContextAndEmptyToken(t *testing.T) {
	_, err := (defaultDialer{}).Dial(nil, "ws://example.test", DialOptions{})
	if err == nil || !strings.Contains(err.Error(), "nil Context") {
		t.Fatalf("nil context: %v", err)
	}
	if internalwire.ValidToken("") {
		t.Fatal("empty token accepted")
	}
}

type failedPongSocket struct{ *memorySocket }

func (*failedPongSocket) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestPingResponseWriteFailure(t *testing.T) {
	c, wire := memoryConn(serverFrame(9, true, []byte("ping")), 4096)
	c.rwc = &failedPongSocket{wire}
	defer c.CloseNow()
	typ, data, err := c.Read(t.Context())
	if !errors.Is(err, io.ErrClosedPipe) || typ != 0 || data != nil || !wire.closed {
		t.Fatalf("Read = %v, %q, %v; closed = %v", typ, data, err, wire.closed)
	}
}

func TestRFC6455PingEdges(t *testing.T) {
	c, wire := memoryConn(nil, 4096)
	defer c.CloseNow()
	if err := c.Ping(t.Context(), make([]byte, 126)); err == nil || !strings.Contains(err.Error(), "125") {
		t.Fatalf("oversize ping err = %v", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Ping(canceled, []byte("hi")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ping err = %v", err)
	}
	if wire.closed {
		t.Fatal("pre-canceled ping closed wire")
	}
}
