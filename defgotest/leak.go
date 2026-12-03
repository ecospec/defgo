package defgotest

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

// AssertNoGoroutineLeaks fails t if unexpected goroutines remain alive after a brief grace period.
func AssertNoGoroutineLeaks(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(200 * time.Millisecond)
	for {
		leaks := leakedGoroutines()
		if len(leaks) == 0 {
			return
		}
		if !time.Now().Before(deadline) {
			t.Errorf("leaked goroutines:\n%s", strings.Join(leaks, "\n\n"))
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func leakedGoroutines() []string {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, len(buf)*2)
	}
	return parseLeakedGoroutines(string(buf))
}

func parseLeakedGoroutines(snapshot string) []string {
	var leaks []string
	for stack := range strings.SplitSeq(strings.TrimSpace(snapshot), "\n\n") {
		// Classify the entry function, not callers or the "created by" annotation.
		frames, _, _ := strings.Cut(stack, "\ncreated by ")
		lines := strings.Split(frames, "\n")
		if len(lines) < 3 {
			continue
		}
		entry := lines[len(lines)-2]
		if strings.HasPrefix(entry, "testing.tRunner(") ||
			strings.HasPrefix(entry, "testing.runFuzzing.gowrap") ||
			strings.HasPrefix(entry, "testing.(*M).startAlarm.func") ||
			strings.HasPrefix(entry, "runtime.") ||
			strings.HasPrefix(entry, "os/signal.loop(") ||
			strings.HasPrefix(entry, "os/signal.signal_recv(") ||
			(strings.HasPrefix(entry, "main.main(") && strings.Contains(frames, "\ntesting.(*M).Run(")) {
			continue
		}
		leaks = append(leaks, stack)
	}
	return leaks
}
