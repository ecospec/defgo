package defgotest

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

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
