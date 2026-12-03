package middleware_test

import (
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ecospec/defgo"
	. "github.com/ecospec/defgo/middleware"
)

func TestIdempotencyKeyDefaultsAndCustom(t *testing.T) {
	mw := IdempotencyKey("")
	for _, method := range []string{"POST", "patch", "GET"} {
		r := newHTTPReq(t.Context(), method, "https://example.test/", nil)
		_, err := mw(defgo.RoundTripperFunc(func(got *http.Request) (*http.Response, error) {
			key := got.Header.Get("Idempotency-Key")
			if method == "GET" {
				if key != "" {
					t.Fatalf("unexpected GET idempotency key: %q", key)
				}
			} else if len(key) != 36 {
				t.Fatalf("expected UUID key for %s, got %q", method, key)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		})).RoundTrip(r)
		if err != nil {
			t.Fatal(err)
		}
		if r.Header.Get("Idempotency-Key") != "" {
			t.Fatal("mutated original")
		}
	}

	var calls atomic.Int64
	custom := IdempotencyKey("X-Key", func(*http.Request) string {
		if n := calls.Add(1); n == 1 {
			return "k-1"
		}
		return ""
	})
	rt := custom(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Key") == "" && calls.Load() == 1 {
			t.Fatal("expected generated X-Key")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	}))
	if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)); err != nil {
		t.Fatal(err)
	}
	existing := newHTTPReq(t.Context(), http.MethodPost, "https://example.test/", nil)
	existing.Header.Set("X-Key", "existing")
	if _, err := custom(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Key") != "existing" {
			t.Fatal(r.Header)
		}
		return okRT().RoundTrip(r)
	})).RoundTrip(existing); err != nil {
		t.Fatal(err)
	}
	nilHeaderReq := &http.Request{Method: http.MethodPost}
	nilHeaderReq.Header = nil
	if _, err := IdempotencyKey("X-Key", func(*http.Request) string { return "gen" })(okRT()).RoundTrip(nilHeaderReq); err != nil {
		t.Fatal(err)
	}
}

func TestIdempotencyAcrossAutomaticRetries(t *testing.T) {
	var calls, keys int
	var sent []string
	c := defgo.NewClient(
		defgo.WithEndpoints("http://test"),
		defgo.WithMiddleware(IdempotencyKey("", func(*http.Request) string { keys++; return strconv.Itoa(keys) })),
		defgo.WithRetry(defgo.RetryOptions{Methods: []string{"POST"}, BaseDelay: time.Nanosecond, Jitter: -1}),
		defgo.WithTransport(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			sent = append(sent, r.Header.Get("Idempotency-Key"))
			status := 200
			if calls == 1 {
				status = 503
			}
			return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody}, nil
		})),
	)
	op := defgo.POST[struct{}, struct{}]("/", defgo.WithMeta(map[string]any{"name": "retry"}))
	if _, err := op.Do(t.Context(), c, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if keys != 1 || !slices.Equal(sent, []string{"1", "1"}) {
		t.Fatal(keys, sent)
	}
}
