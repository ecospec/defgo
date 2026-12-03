package defgo

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestSentinelErrors(t *testing.T) {
	sentinels := []struct {
		name string
		err  error
		want string
	}{
		{"ErrBodyTooLarge", ErrBodyTooLarge, "defgo: body limit exceeded"},
		{"ErrStreamNotSeekable", ErrStreamNotSeekable, "defgo: stream body is not seekable"},
		{"ErrInvalidMediaType", ErrInvalidMediaType, "defgo: unexpected media type"},
	}

	for i, tc := range sentinels {
		if tc.err == nil {
			t.Fatalf("%s is nil", tc.name)
		}
		if tc.err.Error() != tc.want {
			t.Fatalf("%s.Error() = %q, want %q", tc.name, tc.err.Error(), tc.want)
		}
		wrapped := fmt.Errorf("op failed: %w", tc.err)
		if !errors.Is(wrapped, tc.err) {
			t.Fatalf("wrapped %s did not match errors.Is", tc.name)
		}
		for j, other := range sentinels {
			if i != j && errors.Is(tc.err, other.err) {
				t.Fatalf("%s unexpectedly matched %s", tc.name, other.name)
			}
		}
	}
}

func TestHTTPErrorAndDecodeJSON(t *testing.T) {
	var nilHTTPErr *HTTPError
	if got := nilHTTPErr.Error(); !strings.Contains(got, "nil") || got != "defgo: <nil HTTPError>" {
		t.Fatalf("nil (*HTTPError).Error() = %q", got)
	}
	var dummy struct{}
	if err := nilHTTPErr.DecodeJSON(&dummy); err == nil {
		t.Fatal("nil DecodeJSON succeeded")
	}

	for _, tc := range []struct {
		name string
		err  *HTTPError
		want string
	}{
		{
			name: "with method and url",
			err:  &HTTPError{StatusCode: 404, Method: "GET", URL: "https://api.test/missing"},
			want: "defgo: GET https://api.test/missing: HTTP 404",
		},
		{
			name: "status only",
			err:  &HTTPError{StatusCode: 500},
			want: "defgo: HTTP 500",
		},
		{
			name: "method without url",
			err:  &HTTPError{StatusCode: 502, Method: "POST"},
			want: "defgo: HTTP 502",
		},
		{
			name: "url without method",
			err:  &HTTPError{StatusCode: 503, URL: "https://api.test/down"},
			want: "defgo: HTTP 503",
		},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Fatalf("%s: Error() = %q, want %q", tc.name, got, tc.want)
		}
	}

	httpErr := &HTTPError{
		StatusCode:    404,
		Header:        http.Header{"X-Request-Id": {"req-1"}},
		Body:          []byte(`{"MESSAGE":"missing"}`),
		Method:        "GET",
		URL:           "https://api.test/missing",
		Endpoint:      "https://api.test",
		CorrelationID: "corr-1",
		Attempt:       2,
	}
	var payload struct {
		Message string `json:"message"`
	}
	if err := httpErr.DecodeJSON(&payload, jsonv2.MatchCaseInsensitiveNames(true)); err != nil || payload.Message != "missing" {
		t.Fatalf("DecodeJSON = %+v, %v", payload, err)
	}

	wrapped := fmt.Errorf("request failed: %w", httpErr)
	gotErr, ok := errors.AsType[*HTTPError](wrapped)
	if !ok || gotErr.Endpoint != "https://api.test" || gotErr.CorrelationID != "corr-1" || gotErr.Attempt != 2 || gotErr.Header.Get("X-Request-Id") != "req-1" {
		t.Fatalf("errors.AsType[*HTTPError] = %+v, ok=%v", gotErr, ok)
	}

	plainErr := &HTTPError{StatusCode: 400, Body: []byte(`{"message":"bad"}`)}
	var plainPayload struct {
		Message string `json:"message"`
	}
	if err := plainErr.DecodeJSON(&plainPayload); err != nil || plainPayload.Message != "bad" {
		t.Fatalf("plain DecodeJSON = %+v, %v", plainPayload, err)
	}

	invalidErr := &HTTPError{StatusCode: 500, Body: []byte(`{`)}
	if err := invalidErr.DecodeJSON(&plainPayload); err == nil {
		t.Fatal("expected error decoding invalid JSON")
	}
}
