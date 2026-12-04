package ws_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/defgotest"
	"github.com/ecospec/defgo/middleware"
	"github.com/ecospec/defgo/ws"
)

type fatalCloseConn struct {
	code   ws.StatusCode
	reason string
}

func (f *fatalCloseConn) Read(context.Context) (ws.MessageType, []byte, error) {
	return 0, nil, ws.CloseError{Code: f.code, Reason: f.reason}
}
func (f *fatalCloseConn) Write(context.Context, ws.MessageType, []byte) error { return nil }
func (f *fatalCloseConn) Close(int, string) error                             { return nil }
func (f *fatalCloseConn) CloseNow() error                                     { return nil }

func TestAdversarial_RT12_FatalCloseCodesTerminalAndNoOutlierEjection(t *testing.T) {
	for _, code := range []ws.StatusCode{
		ws.StatusProtocolError,
		ws.StatusUnsupportedData,
		ws.StatusInvalidFramePayloadData,
		ws.StatusPolicyViolation,
		ws.StatusMessageTooBig,
		ws.StatusMandatoryExtension,
	} {
		t.Run(codeErrorName(code), func(t *testing.T) {
			defgotest.AssertNoGoroutineLeaks(t)
			var dialCalls atomic.Int32
			fakeDialer := ws.DialerFunc(func(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
				if dialCalls.Add(1) > 5 {
					return ws.DialResponse{}, errors.New("stop loop")
				}
				return ws.DialResponse{
					Status: http.StatusSwitchingProtocols,
					Conn:   &fatalCloseConn{code: code, reason: "permanent"},
				}, nil
			})

			var ejCount atomic.Int32
			b := balancer.NewP2C(&balancer.P2COptions{
				Outlier: &balancer.OutlierOptions{
					ConsecutiveFailures: 2,
					BaseEjectionTime:    time.Second,
					HalfOpen:            true,
					IsFailure: func(d balancer.DoneInfo) bool {
						if d.Code != balancer.PickFaultOK {
							ejCount.Add(1)
							return true
						}
						return false
					},
				},
			})
			c := defgo.NewClient(
				defgo.WithEndpoints("https://ws1.example.test", "https://ws2.example.test"),
				defgo.WithBalancer(b),
			)
			op := ws.Define[struct{}, string, string]("/stream")
			sess, err := op.Connect(t.Context(), c, struct{}{},
				ws.WithDialer(fakeDialer),
				ws.WithRetry(defgo.RetryOptions{MaxRetries: 3, BaseDelay: time.Millisecond, Jitter: -1}),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()

			var gotErr error
			for _, err := range sess.Messages() {
				if err != nil {
					gotErr = err
				}
			}
			if ws.CloseStatus(gotErr) != code || dialCalls.Load() != 1 || ejCount.Load() != 0 {
				t.Fatalf("RT-12(%d): err=%v dials=%d ejects=%d", code, gotErr, dialCalls.Load(), ejCount.Load())
			}
		})
	}
}

func codeErrorName(code ws.StatusCode) string {
	return ws.CloseError{Code: code}.Error()
}

func TestAdversarial_RT05c_WSResolveErrorAfterPick(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	var ep1Calls, ep2Calls atomic.Int32
	fakeDialer := ws.DialerFunc(func(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
		if strings.Contains(u, "ep1.example.test") {
			if ep1Calls.Add(1) == 1 {
				return ws.DialResponse{Status: http.StatusServiceUnavailable}, &defgo.HTTPError{StatusCode: 503}
			}
			return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: &fatalCloseConn{code: ws.StatusNormalClosure}}, nil
		}
		ep2Calls.Add(1)
		return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: &fatalCloseConn{code: ws.StatusNormalClosure}}, nil
	})

	b := balancer.NewP2C(&balancer.P2COptions{
		PendingOnly: true,
		Outlier: &balancer.OutlierOptions{
			ConsecutiveFailures: 1,
			BaseEjectionTime:    15 * time.Millisecond,
			MaxPenalty:          15 * time.Millisecond,
			JitterRatio:         0,
			HalfOpen:            true,
			IsFailure:           func(d balancer.DoneInfo) bool { return d.Status >= 500 },
		},
	})
	c := defgo.NewClient(
		defgo.WithEndpoints("https://ep1.example.test", "https://ep2.example.test"),
		defgo.WithBalancer(b),
	)
	type inReq struct {
		ID string `path:"id"`
	}
	op := ws.Define[inReq, string, string]("/ws/{id}")

	for ep1Calls.Load() == 0 {
		s, err := op.Connect(t.Context(), c, inReq{ID: "good"}, ws.WithDialer(fakeDialer))
		if err == nil {
			_ = s.Close()
		}
	}
	time.Sleep(25 * time.Millisecond)

	for range 32 {
		s, err := op.Connect(t.Context(), c, inReq{ID: "a/../b"}, ws.WithDialer(fakeDialer))
		if err == nil {
			_ = s.Close()
		}
	}

	before := ep1Calls.Load()
	for range 64 {
		s, err := op.Connect(t.Context(), c, inReq{ID: "ok"}, ws.WithDialer(fakeDialer))
		if err == nil {
			_ = s.Close()
		}
	}
	if ep1Calls.Load() == before {
		t.Fatalf("RT-05c: ep1 blackholed (ep1Calls=%d, ep2Calls=%d)", ep1Calls.Load(), ep2Calls.Load())
	}

	var pickEndCount, pickDoneCount atomic.Int32
	cResolve := defgo.NewClient(
		defgo.WithEndpoints("https://ep1.example.test"),
		defgo.WithBalancer(balancer.BalancerFunc(func(info balancer.PickInfo) (balancer.PickResult, error) {
			checkDone := func(counter *atomic.Int32, d balancer.DoneInfo) {
				if d.Attempted || d.Code != balancer.PickFaultOK || d.Err == nil {
					t.Errorf("unexpected DoneInfo: %+v", d)
				}
				counter.Add(1)
			}
			return balancer.PickResult{
				Endpoint: info.Members[0].URL,
				End:      func(d balancer.DoneInfo) { checkDone(&pickEndCount, d) },
				Done:     func(d balancer.DoneInfo) { checkDone(&pickDoneCount, d) },
			}, nil
		})),
	)
	if _, err := op.Connect(t.Context(), cResolve, inReq{ID: "a/../b"}, ws.WithDialer(fakeDialer)); err == nil || pickEndCount.Load() != 1 || pickDoneCount.Load() != 1 {
		t.Fatalf("err=%v end=%d done=%d", err, pickEndCount.Load(), pickDoneCount.Load())
	}
}

type closeOrderConn struct {
	closedNow                atomic.Bool
	closeNowBeforeCloseFrame atomic.Bool
}

func (c *closeOrderConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	<-ctx.Done()
	return 0, nil, ctx.Err()
}
func (c *closeOrderConn) Write(context.Context, ws.MessageType, []byte) error { return nil }
func (c *closeOrderConn) Close(int, string) error {
	time.Sleep(time.Millisecond)
	if c.closedNow.Load() {
		c.closeNowBeforeCloseFrame.Store(true)
	}
	return nil
}
func (c *closeOrderConn) CloseNow() error {
	c.closedNow.Store(true)
	return nil
}

func TestAdversarial_RT18_SessionCloseBeforeCancel(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)
	for i := range 32 {
		c := &closeOrderConn{}
		fakeDialer := ws.DialerFunc(func(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
			return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: c}, nil
		})
		client := defgo.NewClient(defgo.WithEndpoints("https://ws.example.test"))
		op := ws.Define[struct{}, string, string]("/ws")
		sess, err := op.Connect(t.Context(), client, struct{}{}, ws.WithDialer(fakeDialer))
		if err != nil {
			t.Fatal(err)
		}
		_ = sess.Close()
		if c.closeNowBeforeCloseFrame.Load() {
			t.Fatalf("RT-18 iter %d: CloseNow raced ahead of Close(1000)", i)
		}
	}
}

func TestAdversarial_FragmentFloodAndPingKeepaliveEdges(t *testing.T) {
	t.Run("excessive 1-byte fragment flood capped with 1008", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var handlers sync.WaitGroup
		t.Cleanup(handlers.Wait)
		type closeResult struct {
			frame wsWireFrame
			err   error
		}
		closeCh := make(chan closeResult, 1)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			conn, br, err := wsServerAccept(t, w, r, "", nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				cf, readErr := wsReadClientFrame(br)
				closeCh <- closeResult{frame: cf, err: readErr}
			}()
			_, _ = conn.Write(wsRawServerFrame(2, false, []byte{1}))
			for range 4096 {
				if _, err := conn.Write(wsRawServerFrame(0, false, []byte{1})); err != nil {
					break
				}
			}
			<-readDone
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, []byte, []byte]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		var gotErr error
		for _, err := range sess.Messages() {
			gotErr = err
		}
		if ws.CloseStatus(gotErr) != ws.StatusPolicyViolation {
			t.Fatalf("expected 1008, got %v", gotErr)
		}
		res := <-closeCh
		if res.err != nil {
			t.Fatalf("read client close frame: %v", res.err)
		}
		if res.frame.opcode != 8 || binary.BigEndian.Uint16(res.frame.data) != 1008 {
			t.Fatalf("closeFrame=%+v", res.frame)
		}
	})

	t.Run("Session Ping and WithPingKeepalive validation and edge paths", func(t *testing.T) {
		defgotest.AssertNoGoroutineLeaks(t)
		var nilSess *ws.Session[string, string]
		if err := nilSess.Ping(t.Context(), nil); err == nil {
			t.Fatal("expected nil session Ping error")
		}
		c := defgo.NewClient(defgo.WithEndpoints("http://example.test"))
		op := ws.Define[struct{}, string, string]("/")
		if _, err := op.Connect(t.Context(), c, struct{}{}, ws.WithPingKeepalive(-1, time.Second)); err == nil {
			t.Fatal("expected negative ping interval error")
		}
		if _, err := op.Connect(t.Context(), c, struct{}{}, ws.WithPingKeepalive(time.Second, -1)); err == nil {
			t.Fatal("expected negative ping timeout error")
		}

		// Custom Conn with Ping vs custom Conn without Ping.
		pc := &customPingConn{blockingReadConn: blockingReadConn{ch: make(chan struct{})}}
		sCustom, err := op.Connect(t.Context(), c, struct{}{}, ws.WithDialer(ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
			return ws.DialResponse{Status: 101, Conn: pc}, nil
		})), ws.WithPingKeepalive(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		if err := sCustom.Ping(nil, nil); err == nil {
			t.Fatal("expected nil ctx error")
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := sCustom.Ping(canceled, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected Canceled, got %v", err)
		}
		if err := sCustom.Ping(t.Context(), make([]byte, 126)); err == nil {
			t.Fatal("expected >125B ping payload error")
		}
		if err := sCustom.Ping(t.Context(), []byte("ok")); err != nil || pc.pings.Load() != 1 {
			t.Fatalf("custom ping err=%v count=%d", err, pc.pings.Load())
		}
		// Trigger Ping with canceled session (terminal state).
		_ = sCustom.Close()
		if err := sCustom.Ping(t.Context(), nil); err == nil {
			t.Fatal("expected error pinging closed session")
		}

		// Ping while reconnecting (not connected) returns error, and WithPingKeepalive on non-pinger Conn terminates cleanly.
		var dialing atomic.Bool
		enterDial, releaseDial := make(chan struct{}), make(chan struct{})
		sReconn, err := op.Connect(t.Context(), c, struct{}{},
			ws.WithDialer(ws.DialerFunc(func(ctx context.Context, _ string, _ ws.DialOptions) (ws.DialResponse, error) {
				if dialing.Swap(true) {
					close(enterDial)
					select {
					case <-releaseDial:
					case <-ctx.Done():
					}
					return ws.DialResponse{}, io.EOF
				}
				return ws.DialResponse{Status: 101, Conn: &immediateEOFConn{}}, nil
			})),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 1, BaseDelay: time.Millisecond, Jitter: -1}),
		)
		if err != nil {
			t.Fatal(err)
		}
		<-enterDial
		if err := sReconn.Ping(t.Context(), nil); err == nil {
			t.Fatal("expected not-connected error during reconnect")
		}
		close(releaseDial)
		for range sReconn.Messages() {
		}

		var noPingDials atomic.Int32
		sNoPing, err := op.Connect(t.Context(), c, struct{}{},
			ws.WithDialer(ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
				noPingDials.Add(1)
				return ws.DialResponse{Status: 101, Conn: &blockingReadConn{ch: make(chan struct{})}}, nil
			})),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1}),
			ws.WithPingKeepalive(2*time.Millisecond, time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}
		var termErr error
		for _, err := range sNoPing.Messages() {
			termErr = err
		}
		if termErr == nil || !strings.Contains(termErr.Error(), "does not support RFC 6455 ping") || noPingDials.Load() != 1 {
			t.Fatalf("expected unsupported ping terminal error with 1 dial, got err=%v dials=%d", termErr, noPingDials.Load())
		}
	})

	t.Run("Ping via real *rfc6455Conn with custom context and default Dialer Conn Ping", func(t *testing.T) {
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
			for {
				f, err := wsReadClientFrame(br)
				if err != nil || f.opcode == 8 {
					return
				}
				if f.opcode == 9 {
					_, _ = conn.Write(wsRawServerFrame(10, true, f.data))
				}
			}
		}))
		t.Cleanup(srv.Close)

		c := defgo.NewClient(defgo.WithEndpoints(srv.URL), defgo.WithTransport(wsHTTP1Transport(t)))
		sess, err := ws.Define[struct{}, string, string]("/").Connect(t.Context(), c, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		subCtx, cancelSub := context.WithCancel(t.Context())
		defer cancelSub()
		if err := sess.Ping(subCtx, []byte("sub")); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("reconnect 401 middleware recovery failure paths", func(t *testing.T) {
		for _, mode := range []string{"non-refreshing-401", "refresh-fails", "post-refresh-net-err", "post-refresh-401", "outer-veto-after-conn"} {
			t.Run(mode, func(t *testing.T) {
				defgotest.AssertNoGoroutineLeaks(t)
				var tok atomic.Value
				tok.Store("t1")
				var calls atomic.Int32
				var mws []defgo.Middleware

				switch mode {
				case "non-refreshing-401":
					mws = append(mws, middleware.BasicAuth("u", "p"))
				case "refresh-fails":
					mws = append(mws, middleware.RefreshingBearer(
						middleware.WithTokenReader(func() string { return tok.Load().(string) }),
						middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
							return "", errors.New("refresh failed")
						}),
					))
				case "post-refresh-net-err", "post-refresh-401":
					mws = append(mws, middleware.RefreshingBearer(
						middleware.WithTokenReader(func() string { return tok.Load().(string) }),
						middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
							tok.Store("t2")
							return "t2", nil
						}),
					))
				case "outer-veto-after-conn":
					mws = append(mws,
						func(next http.RoundTripper) http.RoundTripper {
							return defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
								resp, err := next.RoundTrip(r)
								if calls.Load() >= 2 && err == nil {
									return resp, errors.New("late veto")
								}
								return resp, err
							})
						},
						middleware.RefreshingBearer(
							middleware.WithTokenReader(func() string { return tok.Load().(string) }),
							middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
								tok.Store("t2")
								return "t2", nil
							}),
						),
					)
				}

				d := ws.DialerFunc(func(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
					n := calls.Add(1)
					if n == 1 {
						return ws.DialResponse{Status: 101, Conn: &immediateEOFConn{}}, nil
					}
					if mode == "post-refresh-net-err" && n >= 3 {
						return ws.DialResponse{}, errors.New("dial boom")
					}
					if o.Headers.Get("Authorization") != "Bearer t2" || mode == "post-refresh-401" {
						return ws.DialResponse{Status: http.StatusUnauthorized}, &defgo.HTTPError{StatusCode: http.StatusUnauthorized}
					}
					return ws.DialResponse{Status: 101, Conn: &blockingReadConn{ch: make(chan struct{})}}, nil
				})

				c := defgo.NewClient(defgo.WithEndpoints("http://example.test"), defgo.WithMiddleware(mws...))
				sess, err := ws.Define[struct{}, string, string]("/").Connect(
					t.Context(), c, struct{}{},
					ws.WithDialer(d),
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
				if gotErr == nil {
					t.Fatal("expected error")
				}
			})
		}
	})
}

type customPingConn struct {
	blockingReadConn
	pings atomic.Int32
}

func (c *customPingConn) Ping(ctx context.Context, payload []byte) error {
	c.pings.Add(1)
	return nil
}

type blockingPingConn struct {
	blockingReadConn
	pings atomic.Int32
}

func (c *blockingPingConn) Ping(ctx context.Context, payload []byte) error {
	c.pings.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

type scriptedSeqConn struct {
	msgs     []string
	idx      int
	failErr  error
	pings    atomic.Int32
	closed   atomic.Bool
	closeErr error
}

func (c *scriptedSeqConn) Read(ctx context.Context) (ws.MessageType, []byte, error) {
	if c.idx < len(c.msgs) {
		m := c.msgs[c.idx]
		c.idx++
		return ws.MessageText, []byte(m), nil
	}
	if c.failErr != nil {
		return 0, nil, c.failErr
	}
	<-ctx.Done()
	return 0, nil, ctx.Err()
}
func (c *scriptedSeqConn) Write(context.Context, ws.MessageType, []byte) error { return nil }
func (c *scriptedSeqConn) Ping(context.Context, []byte) error {
	c.pings.Add(1)
	return nil
}
func (c *scriptedSeqConn) Close(int, string) error {
	c.closed.Store(true)
	return c.closeErr
}
func (c *scriptedSeqConn) CloseNow() error {
	c.closed.Store(true)
	return nil
}

func TestAdversarial_R2_WS01_ReconnectRefreshRetriesTransientFailures(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)

	t.Run("transient 503 after 401 refresh retries and succeeds on fallback", func(t *testing.T) {
		var tok atomic.Value
		tok.Store("t1")
		var dialNum atomic.Int32

		fakeDialer := ws.DialerFunc(func(ctx context.Context, u string, o ws.DialOptions) (ws.DialResponse, error) {
			switch dialNum.Add(1) {
			case 1:
				return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: &scriptedSeqConn{msgs: []string{"m1"}, failErr: io.ErrUnexpectedEOF}}, nil
			case 2:
				return ws.DialResponse{Status: http.StatusUnauthorized}, &defgo.HTTPError{StatusCode: http.StatusUnauthorized}
			case 3:
				if o.Headers.Get("Authorization") != "Bearer t2" {
					return ws.DialResponse{Status: http.StatusUnauthorized}, &defgo.HTTPError{StatusCode: http.StatusUnauthorized}
				}
				return ws.DialResponse{Status: http.StatusServiceUnavailable}, &defgo.HTTPError{StatusCode: http.StatusServiceUnavailable}
			default:
				return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: &scriptedSeqConn{msgs: []string{"m2"}, failErr: ws.CloseError{Code: ws.StatusNormalClosure}}}, nil
			}
		})

		c := defgo.NewClient(
			defgo.WithEndpoints("https://ws1.example.test", "https://ws2.example.test"),
			defgo.WithBalancer(balancer.NewRoundRobin()),
			defgo.WithMiddleware(middleware.RefreshingBearer(
				middleware.WithTokenReader(func() string { return tok.Load().(string) }),
				middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
					tok.Store("t2")
					return "t2", nil
				}),
			)),
		)
		sess, err := ws.Define[struct{}, string, string]("/ws").Connect(
			t.Context(), c, struct{}{},
			ws.WithDialer(fakeDialer),
			ws.WithRetry(defgo.RetryOptions{
				MaxRetries:  4,
				BaseDelay:   time.Millisecond,
				MaxDelay:    5 * time.Millisecond,
				Jitter:      -1,
				StatusCodes: []int{http.StatusServiceUnavailable},
			}),
		)
		if err != nil {
			t.Fatalf("unexpected connect error: %v", err)
		}
		defer sess.Close()

		var got []string
		var lastErr error
		for m, err := range sess.Messages() {
			if err != nil {
				lastErr = err
				break
			}
			got = append(got, m)
		}
		if lastErr != nil || len(got) != 2 || got[0] != "m1" || got[1] != "m2" || dialNum.Load() != 4 {
			t.Fatalf("dials=%d msgs=%v err=%v", dialNum.Load(), got, lastErr)
		}
	})

	t.Run("repeated 401 with 401 in StatusCodes invokes refresh once per open", func(t *testing.T) {
		var refreshes, dials atomic.Int32
		fakeDialer := ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
			if dials.Add(1) == 1 {
				return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: &immediateEOFConn{}}, nil
			}
			return ws.DialResponse{Status: http.StatusUnauthorized}, &defgo.HTTPError{StatusCode: http.StatusUnauthorized}
		})
		c := defgo.NewClient(
			defgo.WithEndpoints("https://ws.example.test"),
			defgo.WithMiddleware(middleware.RefreshingBearer(
				middleware.WithTokenReader(func() string { return "t1" }),
				middleware.WithTokenRefresher(func(context.Context, string) (string, error) {
					refreshes.Add(1)
					return "t2", nil
				}),
			)),
		)
		sess, err := ws.Define[struct{}, string, string]("/ws").Connect(
			t.Context(), c, struct{}{},
			ws.WithDialer(fakeDialer),
			ws.WithRetry(defgo.RetryOptions{MaxRetries: 2, BaseDelay: time.Millisecond, Jitter: -1, StatusCodes: []int{http.StatusUnauthorized}}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		var gotErr error
		for _, err := range sess.Messages() {
			gotErr = err
		}
		if gotErr == nil || refreshes.Load() != 1 {
			t.Fatalf("err=%v refreshes=%d", gotErr, refreshes.Load())
		}
	})
}

func TestAdversarial_R2_WS02_WithPingKeepaliveCustomPingConn(t *testing.T) {
	defgotest.AssertNoGoroutineLeaks(t)

	t.Run("healthy custom Ping-capable Conn stays alive past pingTimeout", func(t *testing.T) {
		conn := &scriptedSeqConn{msgs: []string{"hello"}}
		c := defgo.NewClient(defgo.WithEndpoints("https://ws.example.test"))
		ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
		defer cancel()
		sess, err := ws.Define[struct{}, string, string]("/ws").Connect(
			ctx, c, struct{}{},
			ws.WithDialer(ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
				return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: conn}, nil
			})),
			ws.WithPingKeepalive(8*time.Millisecond, 15*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("unexpected connect error: %v", err)
		}
		defer sess.Close()

		var got []string
		var msgErr error
		for m, err := range sess.Messages() {
			if err != nil {
				msgErr = err
				break
			}
			got = append(got, m)
		}
		if !errors.Is(msgErr, context.DeadlineExceeded) || len(got) != 1 || got[0] != "hello" || conn.pings.Load() < 2 {
			t.Fatalf("expected DeadlineExceeded after >=2 pings with hello, got pings=%d msgs=%v err=%v", conn.pings.Load(), got, msgErr)
		}
	})

	t.Run("hanging custom Ping-capable Conn still trips pingTimeout", func(t *testing.T) {
		conn := &blockingPingConn{blockingReadConn: blockingReadConn{ch: make(chan struct{})}}
		c := defgo.NewClient(defgo.WithEndpoints("https://ws.example.test"))
		sess, err := ws.Define[struct{}, string, string]("/ws").Connect(
			t.Context(), c, struct{}{},
			ws.WithDialer(ws.DialerFunc(func(context.Context, string, ws.DialOptions) (ws.DialResponse, error) {
				return ws.DialResponse{Status: http.StatusSwitchingProtocols, Conn: conn}, nil
			})),
			ws.WithPingKeepalive(8*time.Millisecond, 15*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("unexpected connect error: %v", err)
		}
		defer sess.Close()

		var msgErr error
		for _, err := range sess.Messages() {
			msgErr = err
		}
		if msgErr == nil || !strings.Contains(msgErr.Error(), "heartbeat timeout") || conn.pings.Load() != 1 {
			t.Fatalf("expected heartbeat timeout with 1 ping, got pings=%d err=%v", conn.pings.Load(), msgErr)
		}
	})
}
