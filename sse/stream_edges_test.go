package sse

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

type closingBody struct {
	io.Reader
	closes int
}

func (b *closingBody) Close() error { b.closes++; return nil }

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func testConnection(t *testing.T, reader io.Reader) (*connection, *closingBody) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	t.Cleanup(func() { cancel(nil) })
	b := &closingBody{Reader: reader}
	c := &connection{
		body:   b,
		reader: newReader(b, 0),
		cancel: cancel,
		finish: func(info balancer.DoneInfo) {
			if ctx.Err() == nil {
				t.Error("connection context not canceled")
			}
		},
	}
	t.Cleanup(func() { _ = c.close(balancer.PickFaultOK, nil) })
	return c, b
}

func TestInstallRejectsClosedOrCanceledStream(t *testing.T) {
	for _, closed := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		s := &Stream[string]{ctx: ctx, cancel: cancel, closed: closed}
		if !closed {
			cancel()
		}
		conn, body := testConnection(t, strings.NewReader(""))
		if s.install(conn, defgo.ResponseMeta{Status: 200}) || s.conn != nil || body.closes != 1 {
			t.Fatal("installed after close/cancel", body.closes)
		}
		cancel()
	}
}

func TestEventsRetryAndInstallFailures(t *testing.T) {
	for _, mode := range []string{"retry error", "reconnect error", "cancel at install"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			conn, body := testConnection(t, brokenReader{})
			cause := errors.New("retry failed")
			s := &Stream[string]{ctx: ctx, cancel: cancel, conn: conn}
			s.retry = func(context.Context, defgo.ResponseMeta, error, int, time.Duration, bool) (bool, error) {
				if mode == "retry error" {
					return false, cause
				}
				return true, nil
			}
			reconnects := 0
			var nextBody *closingBody
			s.reconnect = func(context.Context, string, int) (*connection, defgo.ResponseMeta, error) {
				reconnects++
				if mode == "reconnect error" {
					return nil, defgo.ResponseMeta{}, cause
				}
				next, b := testConnection(t, strings.NewReader(""))
				nextBody = b
				cancel()
				return next, defgo.ResponseMeta{Status: 200}, nil
			}
			count := 0
			for _, err := range s.Events() {
				count++
				if mode == "cancel at install" {
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				} else if !errors.Is(err, cause) {
					t.Fatal(err)
				}
			}
			if count != 1 || body.closes != 1 || !s.closed {
				t.Fatal(count, body.closes, s.closed)
			}
			if mode == "retry error" && reconnects != 0 || mode != "retry error" && reconnects != 1 {
				t.Fatal(reconnects)
			}
			if nextBody != nil && nextBody.closes != 1 {
				t.Fatal(nextBody.closes)
			}
		})
	}
}

func TestDialCanceledAndEndpointFailure(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		if canceled {
			cancel()
		}
		cr := wire.ExtractClient(defgo.NewClient())
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/events", nil)
		d := &dialer{cr: cr, baseReq: req}
		_, conn, meta, err := d.dialOnce(ctx, req, "")
		cancel()
		if conn != nil || meta.Attempt != 1 || err == nil {
			t.Fatal(conn, meta, err)
		}
		if canceled && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}
