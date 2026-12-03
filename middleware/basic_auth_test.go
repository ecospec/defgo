package middleware_test

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/ecospec/defgo"
	. "github.com/ecospec/defgo/middleware"
)

func newHTTPReq(ctx context.Context, method, rawURL string, body io.ReadCloser) *http.Request {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		panic(err)
	}
	return req
}

func okRT() http.RoundTripper {
	return defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	})
}

type countedBody struct {
	io.Reader
	closed *atomic.Int64
}

func (b *countedBody) Close() error { b.closed.Add(1); return nil }

func TestBasicAuth(t *testing.T) {
	for _, existing := range []string{"", "custom"} {
		want := "Basic dXNlcjpwYXNz"
		if existing != "" {
			want = existing
		}
		req := newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)
		if existing != "" {
			req.Header.Set("Authorization", existing)
		}
		mw := BasicAuth("user", "pass")(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") != want {
				t.Fatal(r.Header)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		}))
		if _, err := mw.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
		if req.Header.Get("Authorization") != existing {
			t.Fatal("mutated original")
		}
	}
	reqNilHeader := &http.Request{Method: http.MethodGet}
	reqNilHeader.Header = nil
	rt := BasicAuth("u", "p")(okRT())
	if _, err := rt.RoundTrip(reqNilHeader); err != nil {
		t.Fatal(err)
	}
}
