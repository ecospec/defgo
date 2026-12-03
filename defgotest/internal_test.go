package defgotest

import (
	"errors"
	"fmt"
	"github.com/ecospec/defgo"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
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
			body := &trackedBody{Reader: strings.NewReader(tc.body)}
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, DefaultBaseURL, body)
			req.ContentLength = int64(len(tc.body))
			m := NewMockTransport(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				b, err := io.ReadAll(req.Body)
				if err != nil || string(b) != tc.body {
					t.Fatalf("handler body = %q, %v", b, err)
				}
				_ = req.Body.Close()
				return TextResponse(200, "ok").RoundTrip(req)
			}))
			m.maxBodyBytes = tc.limit
			resp, err := m.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			got, ok := m.Last()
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
			body := &trackedBody{Reader: tc.reader, closeErr: closeErr}
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, DefaultBaseURL, body)
			m := NewMockTransport(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				t.Error("handler invoked after capture failure")
				return nil, nil
			}))
			m.maxBodyBytes = 1024
			resp, err := m.RoundTrip(req)
			if resp != nil || !errors.Is(err, tc.want) || !errors.Is(err, closeErr) || !body.closed || m.Count() != 1 {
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

func TestAssertNoGoroutineLeaks(t *testing.T) {
	AssertNoGoroutineLeaks(t)
}

func TestShortLivedGoroutine(t *testing.T) {
	started := make(chan struct{})
	go func() {
		close(started)
		time.Sleep(30 * time.Millisecond)
	}()
	<-started
	AssertNoGoroutineLeaks(t)
}

func TestLeakDetection(t *testing.T) {
	if os.Getenv("DEFGO_LEAK_TEST_CHILD") == "1" {
		stop, started, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			close(started)
			<-stop
		}()
		<-started
		defer func() { close(stop); <-done }()
		AssertNoGoroutineLeaks(t)
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLeakDetection$", "-test.count=1")
	cmd.Env = append(os.Environ(), "DEFGO_LEAK_TEST_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "leaked goroutines:") || !strings.Contains(string(out), "TestLeakDetection.func1") {
		t.Fatalf("leak was not reported: %v\n%s", err, out)
	}
}

func TestLargeStackSnapshot(t *testing.T) {
	stop, started, done := make(chan struct{}), make(chan struct{}, 400), make(chan struct{}, 400)
	for range 400 {
		go func() { started <- struct{}{}; <-stop; done <- struct{}{} }()
	}
	for range 400 {
		<-started
	}
	leaks := leakedGoroutines()
	close(stop)
	for range 400 {
		<-done
	}
	count := 0
	for _, stack := range leaks {
		if strings.Contains(stack, "TestLargeStackSnapshot.func1") {
			count++
		}
	}
	if count != 400 {
		t.Fatalf("snapshot truncated: found %d of 400 goroutines", count)
	}
	AssertNoGoroutineLeaks(t)
}

type leakReporter struct {
	testing.TB
	reports []string
}

func (r *leakReporter) Errorf(format string, args ...any) {
	r.reports = append(r.reports, fmt.Sprintf(format, args...))
}

func TestLeakFailureReport(t *testing.T) {
	stop, started, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		close(started)
		<-stop
	}()
	<-started
	defer func() { close(stop); <-done }()
	reporter := &leakReporter{TB: t}
	AssertNoGoroutineLeaks(reporter)
	if len(reporter.reports) != 1 || !strings.Contains(reporter.reports[0], "leaked goroutines:\n") || !strings.Contains(reporter.reports[0], "TestLeakFailureReport.func1") {
		t.Fatalf("missing leak report: %q", reporter.reports)
	}
}

func TestParseLeakedGoroutines(t *testing.T) {
	leak := "goroutine 7 [chan receive]:\nexample.worker()\n\tworker.go:12\ncreated by testing.tRunner in goroutine 1\n\ttesting.go:1"
	for _, short := range []string{"", "goroutine 1 [running]:", "goroutine 1 [running]:\ntruncated"} {
		if got := parseLeakedGoroutines(short); len(got) != 0 {
			t.Fatalf("short stack classified as leak: %q", got)
		}
		got := parseLeakedGoroutines(short + "\n\n" + leak)
		if len(got) != 1 || got[0] != leak {
			t.Fatalf("lost full stack after short stack: %q", got)
		}
	}
}
