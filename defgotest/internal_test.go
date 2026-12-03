package defgotest

import (
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/ecospec/defgo"
)

type trackedBody struct {
	io.Reader
	read     int64
	closed   bool
	closeErr error
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += int64(n)
	return n, err
}

func (b *trackedBody) Close() error {
	b.closed = true
	return b.closeErr
}

type failedReader struct{ err error }

func (r failedReader) Read(p []byte) (int, error) {
	return copy(p, "bad"), r.err
}

func TestRecorderBoundedAndErrorEdges(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int64
		body  string
	}{
		{"below", 4, "abc"},
		{"exact", 4, "abcd"},
		{"over", 4, "abcdef"},
		{"zero", 0, "abc"},
		{"max-int", math.MaxInt64, "abc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRecorder(tc.limit)
			body := &trackedBody{Reader: strings.NewReader(tc.body)}
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, DefaultBaseURL, body)
			req.ContentLength = int64(len(tc.body))
			rt := r.wrap(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				b, err := io.ReadAll(req.Body)
				if err != nil || string(b) != tc.body {
					t.Fatalf("handler body = %q, %v", b, err)
				}
				_ = req.Body.Close()
				return TextResponse(200, "ok").RoundTrip(req)
			}))
			resp, err := rt.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			got, ok := r.last()
			want := tc.body[:min(int64(len(tc.body)), tc.limit)]
			if !ok || string(got.Body) != want || got.Truncated != (int64(len(tc.body)) > tc.limit) || !body.closed {
				t.Fatalf("capture = %+v, closed = %v", got, body.closed)
			}
		})
	}

	readErr, closeErr := errors.New("read failed"), errors.New("close failed")
	for _, tc := range []struct {
		name   string
		reader io.Reader
		want   error
	}{
		{"read", failedReader{readErr}, readErr},
		{"close", strings.NewReader("ok"), closeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRecorder(1024)
			body := &trackedBody{Reader: tc.reader, closeErr: closeErr}
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, DefaultBaseURL, body)
			rt := r.wrap(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				t.Error("handler invoked after capture failure")
				return nil, nil
			}))
			resp, err := rt.RoundTrip(req)
			if resp != nil || !errors.Is(err, tc.want) || !errors.Is(err, closeErr) || !body.closed || r.count() != 1 {
				t.Fatalf("capture failure: %v, %v", resp, err)
			}
		})
	}
}

func TestFormatSSEStream(t *testing.T) {
	const want = "data: first\ndata: second\ndata: \n\n: raw\r\n\r\n"
	got := formatSSEStream(SSEFrame{Data: "first\r\nsecond\n"}, SSEFrame{Raw: ": raw\r\n\r\n"})
	if string(got) != want {
		t.Fatalf("SSE format = %q, want %q", got, want)
	}
}

func TestChunkBodyEdgeReadsAndClose(t *testing.T) {
	termErr := errors.New("stream drop")
	rt := sseResponse([]string{"ab", "cd"}, termErr)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, DefaultBaseURL, nil)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := resp.Body.Read(nil); n != 0 || err != nil {
		t.Fatalf("zero read = %d, %v", n, err)
	}
	buf := make([]byte, 1)
	var out strings.Builder
	for {
		n, err := resp.Body.Read(buf)
		out.Write(buf[:n])
		if errors.Is(err, termErr) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if out.String() != "abcd" {
		t.Fatalf("got %q", out.String())
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := resp.Body.Read(buf); n != 0 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("post-close read = %d, %v", n, err)
	}
}
