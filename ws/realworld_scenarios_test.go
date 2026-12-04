package ws_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	jsonv2 "encoding/json/v2"
	"errors"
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
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
	"github.com/ecospec/defgo/ws"
)

type wsWireFrame struct {
	opcode byte
	fin    bool
	data   []byte
	mask   [4]byte
}

func wsServerAccept(t *testing.T, w http.ResponseWriter, r *http.Request, protocol string, extra http.Header) (net.Conn, *bufio.Reader, error) {
	t.Helper()
	conn, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	h := make(http.Header)
	h.Set("Connection", "Upgrade")
	h.Set("Upgrade", "websocket")
	h.Set("Sec-WebSocket-Accept", accept)
	if protocol != "" {
		h.Set("Sec-WebSocket-Protocol", protocol)
	}
	for k, v := range extra {
		h[k] = slices.Clone(v)
	}
	if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\n"); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	if err := h.Write(rw); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	if _, err := rw.WriteString("\r\n"); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, rw.Reader, nil
}

func wsRawServerFrame(opcode byte, fin bool, data []byte) []byte {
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

func wsReadClientFrame(r io.Reader) (wsWireFrame, error) {
	var f wsWireFrame
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return f, err
	}
	if h[1]&0x80 == 0 {
		return f, errors.New("client frame missing MASK bit")
	}
	f.fin, f.opcode = h[0]&0x80 != 0, h[0]&0xf
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		n = binary.BigEndian.Uint64(b[:])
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

func wsHTTP1Transport(t *testing.T) *http.Transport {
	t.Helper()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	return tr
}

// TestS47_StreamS38_FragmentedMessagesAndInterleavedPingPong covers S47 (stream S38).
// References:
//   - https://github.com/coder/websocket/issues/595 (ping during close)
//   - https://github.com/coder/websocket/issues/555 (pong write handling)
//   - https://github.com/gobwas/ws/issues/30 (fragmented state & control interleaving)
func TestS47_StreamS38_FragmentedMessagesAndInterleavedPingPong(t *testing.T) {
	t.Run("S47_StreamS38_InterleavedControlFramesAndSplitUTF8", func(t *testing.T) {
		for _, isBinary := range []bool{false, true} {
			name := "text"
			if isBinary {
				name = "binary"
			}
			t.Run(name, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var handlers sync.WaitGroup
				t.Cleanup(handlers.Wait)

				pongCh := make(chan wsWireFrame, 1)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handlers.Add(1)
					defer handlers.Done()
					conn, br, err := wsServerAccept(t, w, r, "", nil)
					if err != nil {
						return
					}
					defer conn.Close()

					if !isBinary {
						_, _ = conn.Write(wsRawServerFrame(1, false, []byte{'h', 'e', 'l', 'l', 'o', ' ', 0xF0, 0x9F}))
						_, _ = conn.Write(wsRawServerFrame(9, true, []byte("mid-frag-ping")))
						_, _ = conn.Write(wsRawServerFrame(10, true, []byte("ignore-me")))
						_, _ = conn.Write(wsRawServerFrame(0, true, []byte{0x9A, 0x80, '!'}))
					} else {
						_, _ = conn.Write(wsRawServerFrame(2, false, []byte{0xFF, 0x00}))
						_, _ = conn.Write(wsRawServerFrame(9, true, []byte("mid-frag-ping")))
						_, _ = conn.Write(wsRawServerFrame(10, true, []byte("ignore-me")))
						_, _ = conn.Write(wsRawServerFrame(0, true, []byte{0xAA, 0x55}))
					}

					if pf, err := wsReadClientFrame(br); err == nil {
						pongCh <- pf
					}
					_, _ = wsReadClientFrame(br)
				}))
				t.Cleanup(srv.Close)

				c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
				sess, err := ws.Define[struct{}, []byte, string]("/").Connect(t.Context(), c, struct{}{})
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()

				var got []byte
				for msg, err := range sess.Messages() {
					if err != nil {
						t.Fatal(err)
					}
					got = msg
					break
				}
				if !isBinary && string(got) != "hello 🚀!" {
					t.Fatalf("got=%q", got)
				}
				if isBinary && !slices.Equal(got, []byte{0xFF, 0x00, 0xAA, 0x55}) {
					t.Fatalf("got=%x", got)
				}
				select {
				case pf := <-pongCh:
					if pf.opcode != 10 || string(pf.data) != "mid-frag-ping" {
						t.Fatalf("unexpected pong frame: %+v", pf)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for Pong")
				}
			})
		}
	})

	t.Run("S47_StreamS38_CloseOverlapWithPing", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		ready := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			close(ready)
			_, _ = conn.Write(wsRawServerFrame(9, true, []byte("overlap")))
			_, _ = conn.Write(wsRawServerFrame(8, true, binary.BigEndian.AppendUint16(nil, 1000)))
			_, _ = io.Copy(io.Discard, br)
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		<-ready
		_ = sess.Close()
	})
}

// TestS48_StreamS39_NonZeroRSVReservedOpcodesAndExtensions covers S48 (stream S39).
// References:
//   - https://github.com/websockets/ws/issues/1140 (RSV1 must be clear)
//   - https://github.com/websockets/ws/issues/1354 (RSV2/RSV3 must be clear)
//   - https://github.com/gobwas/ws/issues/30 (protocol failure on RSV / reserved opcode)
func TestS48_StreamS39_NonZeroRSVReservedOpcodesAndExtensions(t *testing.T) {
	t.Run("S48_StreamS39_UnexpectedExtensionsRejected", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		var sawExt atomic.Bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			if r.Header.Get("Sec-WebSocket-Extensions") != "" {
				sawExt.Store(true)
			}
			conn, _, err := wsServerAccept(t, w, r, "", http.Header{"Sec-WebSocket-Extensions": {"permessage-deflate"}})
			if err == nil {
				_ = conn.Close()
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		_, err := ws.Define[struct{}, string, string]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithHeaders(http.Header{"Sec-WebSocket-Extensions": {"permessage-deflate"}}),
		)
		if err == nil || sawExt.Load() {
			t.Fatalf("expected extension rejection and header strip, err=%v sawExt=%v", err, sawExt.Load())
		}
	})

	t.Run("S48_StreamS39_NonZeroRSVAndReservedOpcodesNoRetry", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			frame []byte
		}{
			{"RSV1", []byte{0xC1, 0x02, 'h', 'i'}},
			{"RSV2", []byte{0xA1, 0x00}},
			{"RSV3", []byte{0x91, 0x00}},
			{"ReservedData3", []byte{0x83, 0x00}},
			{"ReservedCtrlB", []byte{0x8B, 0x00}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var handlers sync.WaitGroup
				t.Cleanup(handlers.Wait)
				var conns atomic.Int32
				closeCh := make(chan wsWireFrame, 1)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handlers.Add(1)
					defer handlers.Done()
					conns.Add(1)
					conn, br, err := wsServerAccept(t, w, r, "", nil)
					if err != nil {
						return
					}
					defer conn.Close()
					_, _ = conn.Write(tc.frame)
					if cf, err := wsReadClientFrame(br); err == nil {
						closeCh <- cf
					}
				}))
				t.Cleanup(srv.Close)

				c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
				sess, err := ws.Define[struct{}, string, string]("/").Connect(
					t.Context(), c, struct{}{},
					ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()

				var gotErr error
				for _, err := range sess.Messages() {
					gotErr = err
				}
				if ws.CloseStatus(gotErr) != ws.StatusProtocolError || conns.Load() != 1 {
					t.Fatalf("err=%v conns=%d", gotErr, conns.Load())
				}
				cf := <-closeCh
				if cf.opcode != 8 || len(cf.data) < 2 || binary.BigEndian.Uint16(cf.data) != 1002 {
					t.Fatalf("closeFrame=%+v", cf)
				}
			})
		}
	})
}

// TestS49_StreamS40_InvalidUTF8FailFastAndCloseReason covers S49 (stream S40).
// References:
//   - https://github.com/websockets/ws/issues/2169 (WS_ERR_INVALID_UTF8 1007)
//   - https://github.com/coder/websocket/issues/218 (text frame UTF-8 failure)
//   - https://github.com/gobwas/ws (CheckUTF8)
func TestS49_StreamS40_InvalidUTF8FailFastAndCloseReason(t *testing.T) {
	t.Run("S49_StreamS40_IncomingInvalidUTF8AndNoReconnect", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			frames [][]byte
		}{
			{"lone-surrogate", [][]byte{wsRawServerFrame(1, true, []byte{0xED, 0xA0, 0x80})}},
			{"raw-0xff", [][]byte{wsRawServerFrame(1, true, []byte{0xFF})}},
			{"split-bad-continuation", [][]byte{
				wsRawServerFrame(1, false, []byte{'o', 'k', 0xE2, 0x82}),
				wsRawServerFrame(0, true, []byte{0x28}),
			}},
			{"close-reason-invalid-utf8", [][]byte{wsRawServerFrame(8, true, []byte{0x03, 0xE8, 0xFF})}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var handlers sync.WaitGroup
				t.Cleanup(handlers.Wait)
				var conns atomic.Int32
				closeCh := make(chan wsWireFrame, 1)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handlers.Add(1)
					defer handlers.Done()
					conns.Add(1)
					conn, br, err := wsServerAccept(t, w, r, "", nil)
					if err != nil {
						return
					}
					defer conn.Close()
					for _, fr := range tc.frames {
						_, _ = conn.Write(fr)
					}
					if cf, err := wsReadClientFrame(br); err == nil {
						closeCh <- cf
					}
				}))
				t.Cleanup(srv.Close)

				c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
				sess, err := ws.Define[struct{}, string, string]("/").Connect(
					t.Context(), c, struct{}{},
					ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()

				var gotErr error
				for _, err := range sess.Messages() {
					gotErr = err
				}
				if ws.CloseStatus(gotErr) != ws.StatusInvalidFramePayloadData || conns.Load() != 1 {
					t.Fatalf("err=%v conns=%d", gotErr, conns.Load())
				}
				cf := <-closeCh
				if cf.opcode != 8 || binary.BigEndian.Uint16(cf.data) != 1007 {
					t.Fatalf("closeFrame=%+v", cf)
				}
			})
		}
	})

	t.Run("S49_StreamS40_FailFastFragment1BeforeLargeSecondFragment", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		var serverSaw1007 atomic.Bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			// Fragment 1 has immediate invalid UTF-8 0xFF; do NOT send fragment 2 at all — client must fail fast!
			_, _ = conn.Write(wsRawServerFrame(1, false, []byte{0xFF}))
			if cf, err := wsReadClientFrame(br); err == nil && cf.opcode == 8 && binary.BigEndian.Uint16(cf.data) == 1007 {
				serverSaw1007.Store(true)
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		var gotErr error
		for _, err := range sess.Messages() {
			gotErr = err
		}
		handlers.Wait()
		if ws.CloseStatus(gotErr) != ws.StatusInvalidFramePayloadData || !serverSaw1007.Load() {
			t.Fatalf("expected immediate 1007 on frag 1, got err=%v saw1007=%v", gotErr, serverSaw1007.Load())
		}
	})

	t.Run("S49_StreamS40_OutgoingInvalidUTF8RejectedLocally", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		var wireWrites atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for {
				f, err := wsReadClientFrame(br)
				if err != nil {
					return
				}
				if f.opcode != 8 {
					wireWrites.Add(1)
				}
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		if sendErr := sess.Send(t.Context(), "\xff"); sendErr == nil {
			t.Fatal("expected local invalid UTF-8 Send error")
		}
		_ = sess.Close()
		if wireWrites.Load() != 0 {
			t.Fatalf("expected 0 data frames on wire, got %d", wireWrites.Load())
		}
	})
}

// TestS50_StreamS41_ControlLimitsNonMinimalLengthsAndFragState covers S50 (stream S41).
// References:
//   - https://github.com/websockets/ws/issues/1611 (invalid control message)
//   - https://github.com/gobwas/ws/issues/30 (malformed header / state machine)
func TestS50_StreamS41_ControlLimitsNonMinimalLengthsAndFragState(t *testing.T) {
	cases := []struct {
		name  string
		bytes []byte
	}{
		{"fragmented-ping", []byte{0x09, 0x00}},
		{"ping-126", append([]byte{0x89, 0x7E, 0x00, 0x7E}, make([]byte, 126)...)},
		{"pong-127", []byte{0x8A, 0x7F, 0, 0, 0, 0, 0, 0, 0, 0x7E}},
		{"close-126", []byte{0x88, 0x7E, 0x00, 0x7E}},
		{"nonminimal-16", []byte{0x82, 0x7E, 0x00, 0x7D}},
		{"nonminimal-64", []byte{0x82, 0x7F, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF}},
		{"len64-msb1", []byte{0x82, 0x7F, 0x80, 0, 0, 0, 0, 0, 0, 0}},
		{"unexpected-continuation", []byte{0x80, 0x02, 'h', 'i'}},
		{"interrupted-text", slices.Concat(wsRawServerFrame(1, false, []byte("a")), wsRawServerFrame(1, true, []byte("b")))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defgotest.AssertNoGoroutineLeaks(t)
			var handlers sync.WaitGroup
			t.Cleanup(handlers.Wait)
			closeCh := make(chan wsWireFrame, 1)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handlers.Add(1)
				defer handlers.Done()
				conn, br, err := wsServerAccept(t, w, r, "", nil)
				if err != nil {
					return
				}
				defer conn.Close()
				_, _ = conn.Write(tc.bytes)
				if cf, err := wsReadClientFrame(br); err == nil {
					closeCh <- cf
				}
			}))
			t.Cleanup(srv.Close)

			c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
			sess, err := ws.Define[struct{}, string, string]("/").Connect(
				t.Context(), c, struct{}{},
				ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()

			var gotErr error
			for _, err := range sess.Messages() {
				gotErr = err
			}
			if ws.CloseStatus(gotErr) != ws.StatusProtocolError {
				t.Fatalf("expected 1002, got %v", gotErr)
			}
			cf := <-closeCh
			if cf.opcode != 8 || binary.BigEndian.Uint16(cf.data) != 1002 {
				t.Fatalf("closeFrame=%+v", cf)
			}
		})
	}
}

// TestS51_StreamS42_MaskingDirectionAndAlignment covers S51 (stream S42).
// References:
//   - https://github.com/gobwas/ws/issues/30 (mask required / mask unexpected)
//   - https://github.com/websockets/ws (client masking compliance)
func TestS51_StreamS42_MaskingDirectionAndAlignment(t *testing.T) {
	t.Run("S51_StreamS42_ServerMaskedFrameRejected1002", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		closeCh := make(chan wsWireFrame, 1)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = conn.Write([]byte{0x81, 0x85, 1, 2, 3, 4, 'h' ^ 1, 'e' ^ 2, 'l' ^ 3, 'l' ^ 4, 'o' ^ 1})
			if cf, err := wsReadClientFrame(br); err == nil {
				closeCh <- cf
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		var gotErr error
		for _, err := range sess.Messages() {
			gotErr = err
		}
		cf := <-closeCh
		if ws.CloseStatus(gotErr) != ws.StatusProtocolError || binary.BigEndian.Uint16(cf.data) != 1002 {
			t.Fatalf("err=%v cf=%+v", gotErr, cf)
		}
	})

	t.Run("S51_StreamS42_ClientMaskingOddOffsetsAndSizes", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		sizes := []int{0, 1, 7, 8, 9, 15, 125, 126, 127, 65535, 65536, 65537}
		offsets := []int{1, 3, 7}
		received := make(chan wsWireFrame, len(sizes)*len(offsets))

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for {
				f, err := wsReadClientFrame(br)
				if err != nil || f.opcode == 8 {
					return
				}
				received <- f
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, []byte, []byte]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		masks := make(map[[4]byte]int)
		for _, off := range offsets {
			for _, sz := range sizes {
				backing := make([]byte, off+sz)
				for i := range backing {
					backing[i] = byte(i*17 + off)
				}
				sub := backing[off:]
				before := slices.Clone(sub)
				if err := sess.Send(t.Context(), sub); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(sub, before) {
					t.Fatal("Send mutated caller slice")
				}
				f := <-received
				if f.opcode != 2 || !bytes.Equal(f.data, before) {
					t.Fatalf("off=%d sz=%d mismatch", off, sz)
				}
				masks[f.mask]++
			}
		}
		if len(masks) < len(sizes) {
			t.Fatalf("suspicious mask reuse across %d frames: unique=%d", len(sizes)*len(offsets), len(masks))
		}
	})
}

// TestS52_StreamS43_CloseHandshakeAndSessionCloseWireOrder covers S52 (stream S43).
// References:
//   - https://github.com/coder/websocket/issues/109 (close handshake)
//   - https://github.com/coder/websocket/issues/527 (simultaneous close)
//   - https://github.com/coder/websocket/issues/575 (close code rejection)
//   - https://github.com/websockets/ws/issues/1611 (1-byte / 1005 close)
//   - https://github.com/gobwas/ws/issues/39 (close status)
func TestS52_StreamS43_CloseHandshakeAndSessionCloseWireOrder(t *testing.T) {
	t.Run("S52_StreamS43_SessionCloseSends1000FrameOverRealTCP", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		closedCh := make(chan wsWireFrame, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = conn.Write(wsRawServerFrame(1, true, []byte("hello")))
			for {
				f, err := wsReadClientFrame(br)
				if err != nil {
					closedCh <- wsWireFrame{}
					return
				}
				if f.opcode == 8 {
					closedCh <- f
					return
				}
			}
		}))
		t.Cleanup(srv.Close)

		tr := wsHTTP1Transport(t)
		for i := range 25 {
			c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(tr))
			sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
			if err != nil {
				t.Fatal(err)
			}
			if i%2 == 0 {
				for msg, err := range sess.Messages() {
					if err != nil || msg != "hello" {
						t.Fatalf("iter %d: %q %v", i, msg, err)
					}
					break
				}
			} else {
				_ = sess.Close()
			}
			cf := <-closedCh
			if cf.opcode != 8 || len(cf.data) < 2 || binary.BigEndian.Uint16(cf.data) != 1000 {
				t.Fatalf("iter %d: server did not observe Close(1000) frame: %+v", i, cf)
			}
		}
	})

	t.Run("S52_StreamS43_SimultaneousClose", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = conn.Write(wsRawServerFrame(8, true, append(binary.BigEndian.AppendUint16(nil, 1000), "bye"...)))
			_, _ = io.Copy(io.Discard, br)
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		_ = sess.Close()
	})

	t.Run("S52_StreamS43_Reserved1ByteAndEmptyClose", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			inPayload []byte
			wantReply []byte
			wantErr   ws.StatusCode
		}{
			{"1byte", []byte{0}, binary.BigEndian.AppendUint16(nil, 1002), ws.StatusProtocolError},
			{"1004", binary.BigEndian.AppendUint16(nil, 1004), binary.BigEndian.AppendUint16(nil, 1002), ws.StatusProtocolError},
			{"1005", binary.BigEndian.AppendUint16(nil, 1005), binary.BigEndian.AppendUint16(nil, 1002), ws.StatusProtocolError},
			{"1006", binary.BigEndian.AppendUint16(nil, 1006), binary.BigEndian.AppendUint16(nil, 1002), ws.StatusProtocolError},
			{"1015", binary.BigEndian.AppendUint16(nil, 1015), binary.BigEndian.AppendUint16(nil, 1002), ws.StatusProtocolError},
			{"empty-1005-clean-teardown", nil, nil, -1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var handlers sync.WaitGroup
				t.Cleanup(handlers.Wait)
				var conns atomic.Int32
				closeCh := make(chan wsWireFrame, 1)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handlers.Add(1)
					defer handlers.Done()
					conns.Add(1)
					conn, br, err := wsServerAccept(t, w, r, "", nil)
					if err != nil {
						return
					}
					defer conn.Close()
					_, _ = conn.Write(wsRawServerFrame(8, true, tc.inPayload))
					if cf, err := wsReadClientFrame(br); err == nil {
						closeCh <- cf
					}
				}))
				t.Cleanup(srv.Close)

				c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
				sess, err := ws.Define[struct{}, string, string]("/").Connect(
					t.Context(), c, struct{}{},
					ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()

				var gotErr error
				for _, err := range sess.Messages() {
					gotErr = err
				}
				if tc.wantErr == -1 {
					if gotErr != nil || conns.Load() != 1 {
						t.Fatalf("empty close should exit cleanly with nil err, got %v conns=%d", gotErr, conns.Load())
					}
				} else if ws.CloseStatus(gotErr) != tc.wantErr || conns.Load() != 1 {
					t.Fatalf("err=%v conns=%d", gotErr, conns.Load())
				}
				cf := <-closeCh
				if cf.opcode != 8 || !bytes.Equal(cf.data[:min(len(cf.data), len(tc.wantReply))], tc.wantReply) {
					t.Fatalf("reply=%+v wantPrefix=%x", cf, tc.wantReply)
				}
				if len(tc.wantReply) == 0 && len(cf.data) != 0 {
					t.Fatalf("expected empty close echo, got %x", cf.data)
				}
			})
		}
	})
}

// TestS53_StreamS44_ReadLimitBombAndZeroByteFragmentDoS covers S53 (stream S44).
// References:
//   - https://github.com/gobwas/ws/issues/223 (OOM on declared 64-bit frame length)
//   - https://github.com/websockets/ws/issues/2331 (0-byte fragment CPU DoS)
//   - https://github.com/coder/websocket/issues/382 (read limit defaults)
func TestS53_StreamS44_ReadLimitBombAndZeroByteFragmentDoS(t *testing.T) {
	t.Run("S53_StreamS44_8EiBBombAndFragSumLimit", func(t *testing.T) {
		for _, mode := range []string{"8EiB", "frag-sum"} {
			t.Run(mode, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var handlers sync.WaitGroup
				t.Cleanup(handlers.Wait)
				var conns atomic.Int32
				closeCh := make(chan wsWireFrame, 1)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handlers.Add(1)
					defer handlers.Done()
					conns.Add(1)
					conn, br, err := wsServerAccept(t, w, r, "", nil)
					if err != nil {
						return
					}
					defer conn.Close()
					if mode == "8EiB" {
						_, _ = conn.Write([]byte{0x82, 0x7F, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
					} else {
						_, _ = conn.Write(wsRawServerFrame(2, false, make([]byte, 3072)))
						_, _ = conn.Write([]byte{0x80, 0x7E, 0x08, 0x00}) // +2048 > 4096 header only
					}
					if cf, err := wsReadClientFrame(br); err == nil {
						closeCh <- cf
					}
				}))
				t.Cleanup(srv.Close)

				c := defgo.NewClient(
					defgo.WithEndpoints(srv.URL),
					defgo.WithTransport(wsHTTP1Transport(t)),
					defgo.WithMaxResponseBytes(4096),
				)
				sess, err := ws.Define[struct{}, []byte, []byte]("/").Connect(
					t.Context(), c, struct{}{},
					ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()

				var gotErr error
				for _, err := range sess.Messages() {
					gotErr = err
				}
				if !errors.Is(gotErr, defgo.ErrBodyTooLarge) || conns.Load() != 1 {
					t.Fatalf("err=%v conns=%d", gotErr, conns.Load())
				}
				cf := <-closeCh
				if cf.opcode != 8 || binary.BigEndian.Uint16(cf.data) != 1009 {
					t.Fatalf("closeFrame=%+v", cf)
				}
			})
		}
	})

	t.Run("S53_StreamS44_ZeroByteFragmentAndPongFloodCap", func(t *testing.T) {
		for _, mode := range []string{"zero-cont", "zero-pong"} {
			t.Run(mode, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var handlers sync.WaitGroup
				t.Cleanup(handlers.Wait)
				var conns atomic.Int32
				closeCh := make(chan wsWireFrame, 1)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handlers.Add(1)
					defer handlers.Done()
					conns.Add(1)
					conn, br, err := wsServerAccept(t, w, r, "", nil)
					if err != nil {
						return
					}
					defer conn.Close()
					var burst bytes.Buffer
					if mode == "zero-cont" {
						burst.Write([]byte{0x01, 0x00})
						for range 5000 {
							burst.Write([]byte{0x00, 0x00})
						}
					} else {
						for range 5000 {
							burst.Write([]byte{0x8A, 0x00})
						}
					}
					_, _ = conn.Write(burst.Bytes())
					if cf, err := wsReadClientFrame(br); err == nil {
						closeCh <- cf
					}
				}))
				t.Cleanup(srv.Close)

				c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
				sess, err := ws.Define[struct{}, string, string]("/").Connect(
					t.Context(), c, struct{}{},
					ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()

				var gotErr error
				for _, err := range sess.Messages() {
					gotErr = err
				}
				if ws.CloseStatus(gotErr) != ws.StatusPolicyViolation || conns.Load() != 1 {
					t.Fatalf("err=%v conns=%d", gotErr, conns.Load())
				}
				cf := <-closeCh
				if cf.opcode != 8 || binary.BigEndian.Uint16(cf.data) != 1008 {
					t.Fatalf("closeFrame=%+v", cf)
				}
			})
		}
	})
}

// TestS54_StreamS45_HeartbeatZombiePingPongAndTerminalEncodeError covers S54 (stream S45).
// References:
//   - https://github.com/gorilla/websocket (PongHandler / zombie 1006 detection)
//   - https://github.com/coder/websocket/issues/555 (Ping/Pong timeout)
//   - https://github.com/r3labs/sse/issues/101 (proxy idle keepalive)
func TestS54_StreamS45_HeartbeatZombiePingPongAndTerminalEncodeError(t *testing.T) {
	t.Run("S54_StreamS45_BlackholeZombieFailover", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		var reqCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			n := reqCount.Add(1)
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for {
				f, err := wsReadClientFrame(br)
				if err != nil || f.opcode == 8 {
					return
				}
				if n == 1 {
					continue // Blackhole first connection.
				}
				_, _ = conn.Write(wsRawServerFrame(1, true, []byte(`{"type":"pong"}`)))
				_, _ = conn.Write(wsRawServerFrame(1, true, []byte(`{"type":"ok"}`)))
			}
		}))
		t.Cleanup(srv.Close)

		type hbMsg struct {
			Type string `json:"type"`
		}
		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		reconnected := make(chan ws.ReconnectInfo, 1)
		sess, err := ws.Define[struct{}, hbMsg, hbMsg]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithHeartbeat(ws.HeartbeatConfig[hbMsg, hbMsg]{
				Interval: 10 * time.Millisecond,
				Timeout:  30 * time.Millisecond,
				Message:  func() hbMsg { return hbMsg{Type: "ping"} },
				IsAck:    func(m hbMsg) bool { return m.Type == "pong" },
			}),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
			ws.WithOnReconnect(func(info ws.ReconnectInfo) { reconnected <- info }),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		ri := <-reconnected
		if !strings.Contains(ri.Err.Error(), "heartbeat timeout") {
			t.Fatalf("unexpected reconnect cause: %v", ri.Err)
		}
		for msg, err := range sess.Messages() {
			if err != nil || msg.Type != "ok" {
				t.Fatalf("msg=%+v err=%v", msg, err)
			}
			break
		}
	})

	t.Run("S54_StreamS45_RFC6455PingPongKeepalive", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		var connNum atomic.Int32
		var pingsSeen atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			n := connNum.Add(1)
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for {
				f, err := wsReadClientFrame(br)
				if err != nil || f.opcode == 8 {
					return
				}
				if f.opcode != 9 {
					// Strict RFC 6455 control-only peer: reject unexpected text/binary frames!
					_, _ = conn.Write(wsRawServerFrame(8, true, binary.BigEndian.AppendUint16(nil, 1003)))
					return
				}
				pingsSeen.Add(1)
				if n == 1 {
					// Answer manual Ping once, then drop Pongs on 2nd ping to verify timeout failover.
					if len(f.data) > 0 {
						_, _ = conn.Write(wsRawServerFrame(10, true, f.data))
					}
					continue
				}
				_, _ = conn.Write(wsRawServerFrame(10, true, f.data))
				_, _ = conn.Write(wsRawServerFrame(1, true, []byte("alive")))
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		reconnected := make(chan ws.ReconnectInfo, 1)
		sess, err := ws.Define[struct{}, string, string]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithPingKeepalive(10*time.Millisecond, 25*time.Millisecond),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
			ws.WithOnReconnect(func(info ws.ReconnectInfo) { reconnected <- info }),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		if err := sess.Ping(t.Context(), []byte("probe")); err != nil {
			t.Fatal(err)
		}
		ri := <-reconnected
		if !strings.Contains(ri.Err.Error(), "heartbeat timeout") || pingsSeen.Load() < 2 {
			t.Fatalf("ri=%+v pings=%d", ri, pingsSeen.Load())
		}
		for msg, err := range sess.Messages() {
			if err != nil || msg != "alive" {
				t.Fatalf("msg=%q err=%v", msg, err)
			}
			break
		}
	})

	t.Run("S54_StreamS45_UnencodableHeartbeatIsTerminalUnderRetry", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var dials atomic.Int32
		d := ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
			dials.Add(1)
			return ws.DialResponse{Status: 101, Conn: &blockingReadConn{ch: make(chan struct{})}}, nil
		})
		c := defgo.NewClient(defgo.WithEndpoints("http://example.test"))
		sess, err := ws.Define[struct{}, string, any]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithDialer(d),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 3, BaseDelay: time.Millisecond, Jitter: -1}),
			ws.WithHeartbeat(ws.HeartbeatConfig[string, any]{
				Interval: time.Millisecond,
				Timeout:  time.Second,
				Message:  func() any { return make(chan int) },
				IsAck:    func(string) bool { return false },
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		var gotErr error
		for _, err := range sess.Messages() {
			gotErr = err
		}
		if gotErr == nil || !strings.Contains(gotErr.Error(), "heartbeat encoding failed") || dials.Load() != 1 {
			t.Fatalf("expected 1 dial and terminal encode error, got err=%v dials=%d", gotErr, dials.Load())
		}
	})
}

type blockingReadConn struct {
	ch   chan struct{}
	once sync.Once
}

func (c *blockingReadConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-c.ch:
		return 0, nil, io.EOF
	}
}
func (c *blockingReadConn) Write(context.Context, ws.MessageType, []byte) error { return nil }
func (c *blockingReadConn) Close(int, string) error                             { return c.CloseNow() }
func (c *blockingReadConn) CloseNow() error                                     { c.once.Do(func() { close(c.ch) }); return nil }

// TestS55_StreamS46_ConcurrentWritersCloseAndDeadQueue covers S55 (stream S46).
// References:
//   - https://github.com/gorilla/websocket/issues/913 (concurrent write safety)
//   - https://github.com/gorilla/websocket/issues/826 (concurrent write panic)
//   - https://github.com/coder/websocket/issues/527 (close races)
func TestS55_StreamS46_ConcurrentWritersCloseAndDeadQueue(t *testing.T) {
	t.Run("S55_StreamS46_16WritersReaderHeartbeatAndCloseStress", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		type msg struct {
			G   int `json:"g"`
			Seq int `json:"seq"`
			HB  int `json:"hb,omitempty"`
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for {
				f, err := wsReadClientFrame(br)
				if err != nil || f.opcode == 8 {
					return
				}
				var m msg
				if err := jsonv2.Unmarshal(f.data, &m); err != nil {
					t.Errorf("corrupt JSON frame from concurrent writers: %q (%v)", f.data, err)
					return
				}
				if m.HB == 1 {
					_, _ = conn.Write(wsRawServerFrame(1, true, []byte(`{"hb":2}`)))
				} else {
					_, _ = conn.Write(wsRawServerFrame(1, true, f.data))
				}
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, msg, msg]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithHeartbeat(ws.HeartbeatConfig[msg, msg]{
				Interval: 5 * time.Millisecond,
				Timeout:  500 * time.Millisecond,
				Message:  func() msg { return msg{HB: 1} },
				IsAck:    func(m msg) bool { return m.HB == 2 },
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		var wg sync.WaitGroup
		wg.Go(func() {
			for range sess.Messages() {
			}
		})
		for g := range 16 {
			wg.Go(func() {
				for seq := range 20 {
					_ = sess.Info()
					_ = sess.Send(t.Context(), msg{G: g, Seq: seq})
				}
			})
		}
		time.Sleep(15 * time.Millisecond)
		_ = sess.Close()
		wg.Wait()
	})

	t.Run("S55_StreamS46_BlockedPipeCloseAndDeadQueue", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		a, b := net.Pipe()
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })

		// Close(1000) breaks blocked Write on net.Pipe().
		d := ws.DialerFunc(func(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
			go func() {
				_, _ = io.ReadAll(io.LimitReader(b, 0))
			}()
			return ws.DialResponse{Status: 101, Conn: &pipeConnStub{c: a}}, nil
		})
		c := defgo.NewClient(defgo.WithEndpoints("http://example.test"))
		sess, err := ws.Define[struct{}, []byte, []byte]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithDialer(d),
			ws.WithMaxOutgoingQueueSize(4),
			ws.WithRetry(defgo.RetryOptions{NoRetries: true}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_ = sess.Close()
		// After terminal close with NoRetries, Send must never return nil into a dead queue.
		if sendErr := sess.Send(t.Context(), []byte("dead")); sendErr == nil {
			t.Fatal("expected error sending on closed session")
		}
	})
}

type pipeConnStub struct {
	c    net.Conn
	once sync.Once
}

func (p *pipeConnStub) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	var buf [1]byte
	_, err := p.c.Read(buf[:])
	return 0, nil, err
}
func (p *pipeConnStub) Write(_ context.Context, _ ws.MessageType, data []byte) error {
	_, err := p.c.Write(data)
	return err
}
func (p *pipeConnStub) Close(int, string) error { return p.CloseNow() }
func (p *pipeConnStub) CloseNow() error         { p.once.Do(func() { _ = p.c.Close() }); return nil }

// TestS56_StreamS47_HandshakeAuthRefreshHTTP1AndErrorBody covers S56 (stream S47).
// References:
//   - https://github.com/coder/websocket/issues/461 (handshake 401/403)
//   - https://github.com/coder/websocket/issues/528 (HTTP error payload preservation)
//   - https://github.com/golang/go/issues/49918 (HTTP/2 vs HTTP/1.1 101 upgrade)
func TestS56_StreamS47_HandshakeAuthRefreshHTTP1AndErrorBody(t *testing.T) {
	t.Run("S56_StreamS47_RefreshingBearerConnectAndReconnect", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		var tok atomic.Value
		tok.Store("old-tok")
		var phase atomic.Int32
		var refreshes atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			auth := r.Header.Get("Authorization")
			switch phase.Load() {
			case 0:
				if auth != "Bearer new-tok" {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = io.WriteString(w, `{"code":"token_expired"}`)
					return
				}
				conn, _, err := wsServerAccept(t, w, r, "", nil)
				if err != nil {
					return
				}
				phase.Store(1)
				_, _ = conn.Write(wsRawServerFrame(1, true, []byte("from-conn-1")))
				// Drop abruptly (1006) to trigger Session reconnect.
				_ = conn.Close()
			case 1:
				if auth != "Bearer tok-3" {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = io.WriteString(w, `{"code":"new_tok_expired"}`)
					return
				}
				conn, _, err := wsServerAccept(t, w, r, "", nil)
				if err != nil {
					return
				}
				defer conn.Close()
				_, _ = conn.Write(wsRawServerFrame(1, true, []byte("from-conn-2")))
				_, _ = conn.Write(wsRawServerFrame(8, true, binary.BigEndian.AppendUint16(nil, 1000)))
			}
		}))
		t.Cleanup(srv.Close)

		mw := middleware.RefreshingBearer(
			middleware.WithTokenReader(func() string { return tok.Load().(string) }),
			middleware.WithTokenRefresher(func(_ context.Context, stale string) (string, error) {
				n := refreshes.Add(1)
				next := "new-tok"
				if n >= 2 {
					next = "tok-3"
				}
				tok.Store(next)
				return next, nil
			}),
		)

		c := defgo.NewClient(
			defgo.WithEndpoints(srv.URL),
			defgo.WithTransport(wsHTTP1Transport(t)),
			defgo.WithMiddleware(mw),
		)
		sess, err := ws.Define[struct{}, string, string]("/ws").Connect(
			t.Context(), c, struct{}{},
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		var got []string
		for msg, err := range sess.Messages() {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, msg)
		}
		if !slices.Equal(got, []string{"from-conn-1", "from-conn-2"}) || refreshes.Load() != 2 {
			t.Fatalf("got=%v refreshes=%d", got, refreshes.Load())
		}
	})

	t.Run("S56_StreamS47_Non101JSONBodyPreservedAndSubprotocolOmitted", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			if r.URL.Path == "/403" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"code":"invalid_scope"}`)
				return
			}
			// Omit Sec-WebSocket-Protocol in 101 response.
			conn, _, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = conn.Write(wsRawServerFrame(8, true, binary.BigEndian.AppendUint16(nil, 1000)))
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		_, err := ws.Define[struct{}, string, string]("/403").Connect(t.Context(), c, struct{}{})
		httpErr, ok := errors.AsType[*defgo.HTTPError](err)
		if !ok || httpErr.StatusCode != 403 {
			t.Fatalf("expected 403 HTTPError, got %v", err)
		}
		var errJSON struct {
			Code string `json:"code"`
		}
		if decErr := httpErr.DecodeJSON(&errJSON); decErr != nil || errJSON.Code != "invalid_scope" {
			t.Fatalf("DecodeJSON=%+v err=%v body=%q", errJSON, decErr, httpErr.Body)
		}

		// Bounded by MaxResponseBytes when smaller than MaxDrainBytes.
		cTiny := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)), defgo.WithMaxResponseBytes(8))
		_, err = ws.Define[struct{}, string, string]("/403").Connect(t.Context(), cTiny, struct{}{})
		httpErr, ok = errors.AsType[*defgo.HTTPError](err)
		if !ok || len(httpErr.Body) != 8 {
			t.Fatalf("expected 8-byte bounded body, got %+v err=%v", httpErr, err)
		}

		sess, err := ws.Define[struct{}, string, string]("/ok").Connect(t.Context(), c, struct{}{}, ws.WithSubprotocols("chat.v1"))
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		if sess.Info().Subprotocol != "" {
			t.Fatalf("expected empty subprotocol when omitted by server, got %q", sess.Info().Subprotocol)
		}
	})

	t.Run("S56_StreamS47_TLSH2ForceHTTP1AndWrappedTransportBehavior", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		protoCh := make(chan string, 2)

		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			protoCh <- r.Proto
			conn, _, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = conn.Write(wsRawServerFrame(8, true, binary.BigEndian.AppendUint16(nil, 1000)))
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		t.Cleanup(srv.Close)

		tr := srv.Client().Transport.(*http.Transport).Clone()
		tr.ForceAttemptHTTP2 = true
		t.Cleanup(tr.CloseIdleConnections)

		// Direct *http.Transport + AttemptMiddleware negotiates HTTP/1.1 cleanly.
		cDirect := defgo.NewClient(
			defgo.WithEndpoints(srv.URL),
			defgo.WithTransport(tr),
			defgo.WithAttemptMiddleware(func(next http.RoundTripper) http.RoundTripper {
				return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
					return next.RoundTrip(r)
				})
			}),
		)
		s, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), cDirect, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
		if p := <-protoCh; p != "HTTP/1.1" {
			t.Fatalf("proto=%q", p)
		}

		// Opaque RoundTripperFunc wrapping an HTTP/2-capable *http.Transport cannot be unpacked;
		// configuring Protocols.SetHTTP1(true) on the wrapped transport succeeds cleanly.
		trH1 := tr.Clone()
		trH1.Protocols = new(http.Protocols)
		trH1.Protocols.SetHTTP1(true)
		t.Cleanup(trH1.CloseIdleConnections)
		wrapped := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			return trH1.RoundTrip(r)
		})
		s2, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wrapped)), struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		_ = s2.Close()
		if p := <-protoCh; p != "HTTP/1.1" {
			t.Fatalf("proto=%q", p)
		}
	})
}

// TestS57_StreamS48_ContextCancellationAndCleanup covers S57 (stream S48).
// References:
//   - https://github.com/coder/websocket/issues/527 (cleanup races)
//   - https://github.com/golang/go/issues/49366 (ctx cancellation propagation)
//   - https://github.com/golang/go/issues/68099 (proactive context cancel)
func TestS57_StreamS48_ContextCancellationAndCleanup(t *testing.T) {
	t.Run("S57_StreamS48_DialCancelMidHandshake", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)

		entered := make(chan struct{})
		unblocked := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			close(entered)
			<-r.Context().Done()
			close(unblocked)
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			<-entered
			cancel()
		}()
		_, err := ws.Define[struct{}, string, string]("/").Connect(ctx, c, struct{}{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		<-unblocked
	})

	t.Run("S57_StreamS48_CancelDuringReconnectBackoff", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var dials atomic.Int32
		ready := make(chan struct{})
		d := ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
			if dials.Add(1) == 1 {
				return ws.DialResponse{Status: 101, Conn: &immediateEOFConn{}}, nil
			}
			close(ready)
			return ws.DialResponse{}, io.EOF
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := defgo.NewClient(defgo.WithEndpoints("http://example.test"))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(
			ctx, c, struct{}{},
			ws.WithDialer(d),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 3, BaseDelay: time.Hour, MaxDelay: time.Hour, Jitter: -1}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		time.Sleep(15 * time.Millisecond)
		cancel()

		var msgErr error
		for _, err := range sess.Messages() {
			msgErr = err
		}
		if !errors.Is(msgErr, context.Canceled) {
			t.Fatalf("expected Canceled from Messages, got %v", msgErr)
		}
		if sendErr := sess.Send(t.Context(), "hi"); !errors.Is(sendErr, context.Canceled) {
			t.Fatalf("expected Canceled from Send, got %v", sendErr)
		}
		_ = ready
	})

	t.Run("S57_StreamS48_PerCallSendTimeoutTriggersCleanFailover", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		a, b := net.Pipe()
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })

		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = io.Copy(io.Discard, br)
		}))
		t.Cleanup(srv2.Close)

		var calls atomic.Int32
		reconnected := make(chan struct{})
		tr := wsHTTP1Transport(t)
		rt := defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
				hdr := make(http.Header)
				hdr.Set("Connection", "Upgrade")
				hdr.Set("Upgrade", "websocket")
				hdr.Set("Sec-WebSocket-Accept", base64.StdEncoding.EncodeToString(sum[:]))
				return &http.Response{
					StatusCode: http.StatusSwitchingProtocols,
					Header:     hdr,
					Body:       a,
				}, nil
			}
			resp, err := tr.RoundTrip(r)
			return resp, err
		})
		c := defgo.NewClient(defgo.WithEndpoints(srv2.URL), defgo.WithTransport(rt))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(
			t.Context(), c, struct{}{},
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
			ws.WithOnReconnect(func(ws.ReconnectInfo) {
				select {
				case <-reconnected:
				default:
					close(reconnected)
				}
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()

		// Peer stops reading from b -> Send times out on shortCtx, rfc6455Conn.interruptIO breaks stalled pipe and fails over.
		shortCtx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		if sendErr := sess.Send(shortCtx, "blocked"); !errors.Is(sendErr, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", sendErr)
		}
		<-reconnected
		if err := sess.Send(t.Context(), "recovered"); err != nil {
			t.Fatalf("expected recovery on second conn, got %v", err)
		}
	})
}

type immediateEOFConn struct{}

func (immediateEOFConn) Read(context.Context) (ws.MessageType, []byte, error) { return 0, nil, io.EOF }
func (immediateEOFConn) Write(context.Context, ws.MessageType, []byte) error  { return nil }
func (immediateEOFConn) Close(int, string) error                              { return nil }
func (immediateEOFConn) CloseNow() error                                      { return nil }
