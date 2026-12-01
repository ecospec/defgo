package testutil

import (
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
