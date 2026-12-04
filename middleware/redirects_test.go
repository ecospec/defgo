package middleware

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ecospec/defgo"
)

func TestRedirectsBehavior(t *testing.T) {
	ctx := context.Background()

	t.Run("non-3xx and missing location pass through", func(t *testing.T) {
		mw := Redirects(nil, WithMaxRedirects(3))
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/302-noloc" {
				return &http.Response{StatusCode: http.StatusFound, Header: http.Header{}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		}))
		r1, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/ok", nil))
		if err != nil || r1.StatusCode != 200 {
			t.Fatalf("unexpected 200: %v %v", r1, err)
		}
		_ = r1.Body.Close()
		r2, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/302-noloc", nil))
		if err != nil || r2.StatusCode != http.StatusFound {
			t.Fatalf("unexpected 302-noloc: %v %v", r2, err)
		}
		_ = r2.Body.Close()

		// Missing location after 1 hop sets resp.Request when nil
		rtHop := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/step1" {
				return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"/step2"}}, Body: io.NopCloser(strings.NewReader("hop"))}, nil
			}
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{}, Body: http.NoBody}, nil
		}))
		r3, err := rtHop.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/step1", nil))
		if err != nil || r3.StatusCode != http.StatusFound || r3.Request == nil || r3.Request.URL.Path != "/step2" {
			t.Fatalf("unexpected r3: %+v %v", r3, err)
		}
	})

	t.Run("max redirects and invalid targets", func(t *testing.T) {
		mw0 := Redirects(WithMaxRedirects(0))
		rt0 := mw0(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"/next"}}, Body: io.NopCloser(strings.NewReader("body"))}, nil
		}))
		if _, err := rt0.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/loop", nil)); !errors.Is(err, ErrTooManyRedirects) {
			t.Fatalf("expected ErrTooManyRedirects, got %v", err)
		}

		mw := Redirects()
		rtBad := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/badscheme":
				return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"javascript:alert(1)"}}, Body: http.NoBody}, nil
			case "/badurl":
				return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"://bad"}}, Body: http.NoBody}, nil
			default:
				return nil, errors.New("boom")
			}
		}))
		if _, err := rtBad.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/badscheme", nil)); err == nil || !strings.Contains(err.Error(), "unsupported redirect target") {
			t.Fatalf("expected unsupported redirect target error, got %v", err)
		}
		if _, err := rtBad.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/badurl", nil)); err == nil {
			t.Fatal("expected parse error for bad url")
		}
		if _, err := rtBad.RoundTrip(httptest.NewRequest(http.MethodGet, "https://api.example.com/err", nil)); err == nil {
			t.Fatal("expected transport error")
		}
	})

	t.Run("method rules and cross-origin credential stripping", func(t *testing.T) {
		mw := Redirects(WithSensitiveRedirectHeaders("X-Custom-Secret"))
		var seenHeaders http.Header
		var seenMethod string
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Hostname() {
			case "api.example.com":
				if req.URL.Path == "/301" {
					return &http.Response{
						StatusCode: http.StatusMovedPermanently,
						Header:     http.Header{"Location": {"https://api.example.com:443/same-origin"}},
						Body:       http.NoBody,
						Request:    req,
					}, nil
				}
				if req.URL.Path == "/same-origin" {
					if req.Header.Get("Authorization") != "Bearer tok" || req.Header.Get("X-Custom-Secret") != "s" {
						t.Fatalf("same-origin port normalization dropped creds: %+v", req.Header)
					}
					return &http.Response{
						StatusCode: http.StatusSeeOther,
						Header:     http.Header{"Location": {"https://cdn.example.com/final"}},
						Body:       http.NoBody,
						Request:    req,
					}, nil
				}
			case "cdn.example.com":
				seenHeaders = req.Header.Clone()
				seenMethod = req.Method
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("cdn"))}, nil
			}
			t.Fatalf("unexpected req: %s %s", req.Method, req.URL.String())
			return nil, nil
		}))
		req := httptest.NewRequest(http.MethodPost, "https://api.example.com/301", strings.NewReader("payload"))
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("Cookie", "sid=1")
		req.Header.Set("X-Api-Key", "k")
		req.Header.Set("X-Custom-Secret", "s")
		req.Header.Set("Content-Type", "text/plain")
		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if seenMethod != http.MethodGet || resp.Request == nil || resp.Request.URL.Host != "cdn.example.com" {
			t.Fatalf("unexpected method/final req: method=%s req=%+v", seenMethod, resp.Request)
		}
		for _, k := range []string{"Authorization", "Cookie", "X-Api-Key", "X-Custom-Secret", "Content-Type"} {
			if seenHeaders.Get(k) != "" {
				t.Fatalf("expected %s stripped, got %q", k, seenHeaders.Get(k))
			}
		}

		// HEAD 303 preserves HEAD and http port comparison
		rtHead := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/h1" {
				return &http.Response{StatusCode: http.StatusSeeOther, Header: http.Header{"Location": {"http://api.example.com:80/h2"}}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
		}))
		rh := httptest.NewRequest(http.MethodHead, "http://api.example.com/h1", nil)
		rh.Header.Set("Authorization", "keep")
		resH, err := rtHead.RoundTrip(rh)
		if err != nil || resH.Request.Method != http.MethodHead || resH.Request.Header.Get("Authorization") != "keep" {
			t.Fatalf("unexpected HEAD 303 result: %+v err=%v", resH, err)
		}
	})

	t.Run("307 GetBody replay and errors", func(t *testing.T) {
		mw := Redirects()
		rt := mw(defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			if req.URL.Path == "/307" {
				return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {"/target"}}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(b))}, nil
		}))
		// Replayable GetBody works
		req := httptest.NewRequest(http.MethodPost, "https://api.example.com/307", strings.NewReader("hello"))
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("hello")), nil }
		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(got) != "hello" {
			t.Fatalf("got %q, want hello", got)
		}
		// Missing GetBody fails with ErrStreamNotSeekable
		reqNoGet := httptest.NewRequest(http.MethodPost, "https://api.example.com/307", io.NopCloser(strings.NewReader("hello")))
		reqNoGet.GetBody = nil
		if _, err := rt.RoundTrip(reqNoGet); !errors.Is(err, defgo.ErrStreamNotSeekable) {
			t.Fatalf("expected ErrStreamNotSeekable, got %v", err)
		}
		// Failing GetBody propagates error
		reqErr := httptest.NewRequest(http.MethodPost, "https://api.example.com/307", io.NopCloser(strings.NewReader("hello")))
		getBodyErr := errors.New("rewind fail")
		reqErr.GetBody = func() (io.ReadCloser, error) { return nil, getBodyErr }
		if _, err := rt.RoundTrip(reqErr); !errors.Is(err, getBodyErr) {
			t.Fatalf("expected rewind fail, got %v", err)
		}
		if sameRedirectOrigin(nil, &url.URL{}) {
			t.Fatal("nil url should not be same origin")
		}
		_ = ctx
	})
}
