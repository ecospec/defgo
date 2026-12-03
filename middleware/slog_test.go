package middleware_test

import (
	"bytes"
	"context"
	"crypto/tls"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ecospec/defgo"
	. "github.com/ecospec/defgo/middleware"
)

func logRecord(t *testing.T, b *bytes.Buffer) map[string]any {
	t.Helper()
	var record map[string]any
	if err := jsonv2.Unmarshal(b.Bytes(), &record); err != nil {
		t.Fatalf("log %q: %v", b.String(), err)
	}
	return record
}

func assertNoSecrets(t *testing.T, text string) {
	t.Helper()
	for _, secret := range []string{"secret-user", "secret-pass", "secret-token", "secret-key", "secret-custom", "secret-header", "secret-cookie", "secret-meta"} {
		if strings.Contains(text, secret) {
			t.Errorf("leaked %q in %s", secret, text)
		}
	}
}

func TestSlogMiddleware(t *testing.T) {
	const target = "https://secret-user:secret-pass@example.test/feed?token=secret-token&api_key=secret-key&private=secret-custom&keep=visible"
	httpErr := &defgo.HTTPError{
		StatusCode: 503,
		Attempt:    2,
		Method:     "GET",
		URL:        target,
		Endpoint:   target,
	}
	for _, tc := range []struct {
		name  string
		err   error
		level string
	}{
		{"success", nil, "INFO"},
		{"plain error", errors.New("fetch " + target), "ERROR"},
		{"http error", httpErr, "ERROR"},
		{"canceled", context.Canceled, "ERROR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			info := defgo.CallInfo{
				Kind:          "sse",
				Method:        "GET",
				Path:          "/feed?token=secret-token",
				CorrelationID: "correlation",
				Endpoint:      target,
				Meta: map[string]any{
					"name":          "feed",
					"api_key":       "secret-meta",
					"custom_secret": "secret-meta",
					"private":       "secret-custom",
					"visible":       42,
					"link":          target,
					"nested":        map[string]any{"password": "secret-meta", "keep": "ok"},
				},
			}
			before := fmt.Sprint(info.Meta)
			ctx := defgo.WithCallInfo(t.Context(), info)
			if tc.name == "canceled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			called := false
			rt := Slog(logger, WithSlogSensitiveQueryKeys("private"))(defgo.RoundTripperFunc(func(got *http.Request) (*http.Response, error) {
				called = true
				if tc.err != nil {
					return nil, tc.err
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody, Request: got}, nil
			}))
			resp, err := rt.RoundTrip(req)
			if err != tc.err || !called {
				t.Fatal(err, called, resp)
			}
			assertNoSecrets(t, b.String())
			r := logRecord(t, &b)
			for k, want := range map[string]any{
				"msg":            "defgo.operation",
				"level":          tc.level,
				"kind":           "sse",
				"operation":      "feed",
				"method":         "GET",
				"correlation_id": "correlation",
				"path":           "/feed?token=REDACTED",
			} {
				if r[k] != want {
					t.Errorf("%s = %v, want %v", k, r[k], want)
				}
			}
			if _, ok := r["duration"].(float64); !ok {
				t.Fatal(r)
			}
			meta := r["meta"].(map[string]any)
			if meta["visible"] != float64(42) || meta["api_key"] != "REDACTED" {
				t.Fatal(meta)
			}
			if tc.err != nil && r["error"] == nil {
				t.Fatal(r)
			}
			if tc.name == "http error" {
				if r["status"] != float64(503) || r["attempt"] != float64(2) || r["url"] == nil {
					t.Fatal(r)
				}
			}
			if fmt.Sprint(info.Meta) != before {
				t.Fatal("metadata mutated")
			}
		})
	}
}

type panicLogValue struct{}

func (panicLogValue) LogValue() slog.Value { panic("must not format filtered metadata") }

func TestSlogOptionsAndFiltering(t *testing.T) {
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{Level: slog.LevelWarn}))
	info := defgo.CallInfo{Kind: "http", Meta: map[string]any{"value": panicLogValue{}}}
	ctx := defgo.WithCallInfo(t.Context(), info)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/feed", nil)
	if _, err := Slog(logger)(okRT()).RoundTrip(req); err != nil || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
	errRT := defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, context.Canceled })
	if _, err := Slog(logger, WithSlogErrorLevel(slog.LevelDebug))(errRT).RoundTrip(req); err != context.Canceled || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
	if _, err := Slog(logger, WithSlogLevel(slog.LevelWarn), WithSlogIncludeMeta(false), nil)(okRT()).RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	r := logRecord(t, &b)
	if r["level"] != "WARN" || r["meta"] != nil || r["operation"] != nil || r["endpoint"] != nil {
		t.Fatal(r)
	}
	b.Reset()
	plainReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.test/plain", nil)
	if _, err := Slog(logger, WithSlogErrorLevel(slog.LevelWarn))(errRT).RoundTrip(plainReq); err != context.Canceled {
		t.Fatal(err)
	}
	if logRecord(t, &b)["level"] != "WARN" {
		t.Fatal(b.String())
	}
	b.Reset()
	old := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(old) })
	if _, err := Slog(nil, WithSlogLevel(slog.LevelWarn))(okRT()).RoundTrip(plainReq); err != nil {
		t.Fatal(err)
	}
	if logRecord(t, &b)["msg"] != "defgo.operation" {
		t.Fatal(b.String())
	}
}

func TestHTTPTraceRealRequests(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprint(secure), func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				fmt.Fprint(w, "ok")
			})
			var server *httptest.Server
			if secure {
				server = httptest.NewTLSServer(handler)
			} else {
				server = httptest.NewServer(handler)
			}
			defer server.Close()
			transport := server.Client().Transport.(*http.Transport).Clone()
			transport.Proxy = nil
			if secure {
				transport.TLSClientConfig.ServerName = "example.com"
			}
			defer transport.CloseIdleConnections()
			endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			c := defgo.NewClient(
				defgo.WithEndpoints(endpoint),
				defgo.WithTransport(transport),
				defgo.WithAttemptMiddleware(HTTPTrace(logger)),
			)
			op := defgo.GET[struct{}, string]("/feed", defgo.WithMeta(map[string]any{"name": "trace"}))
			var oldHook atomic.Int32
			ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { oldHook.Add(1) }})
			for i := range 2 {
				b.Reset()
				if out, err := op.Do(ctx, c, struct{}{}); err != nil || out != "ok" {
					t.Fatal(out, err)
				}
				r := logRecord(t, &b)
				if r["msg"] != "defgo.http.attempt" || r["status"] != float64(200) || r["attempt"] != float64(1) || r["method"] != "GET" || r["path"] != "/feed" || r["correlation_id"] == "" {
					t.Fatal(r)
				}
				trace := r["trace"].(map[string]any)
				if trace["conn_reused"] != (i == 1) {
					t.Fatal(trace)
				}
				for _, key := range []string{"ttfb", "conn_idle_time"} {
					if _, ok := trace[key].(float64); !ok {
						t.Errorf("missing %s: %v", key, trace)
					}
				}
				if i == 0 {
					for _, key := range []string{"dns_duration", "connect_duration"} {
						if v, ok := trace[key].(float64); !ok || v < 0 {
							t.Errorf("missing %s: %v", key, trace)
						}
					}
					if secure {
						if _, ok := trace["tls_duration"].(float64); !ok {
							t.Fatal(trace)
						}
					}
				}
			}
			if oldHook.Load() != 2 {
				t.Fatal("existing trace not composed", oldHook.Load())
			}
		})
	}
}

func TestHTTPTraceRedactionAndOptions(t *testing.T) {
	for _, responseURL := range []string{"", "https://secret-user:secret-pass@example.test/response?token=secret-token&private=secret-custom&keep=visible"} {
		t.Run(responseURL, func(t *testing.T) {
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			keys := []string{"X-Private"}
			queryKeys := []string{"private"}
			headerOpt, queryOpt := WithSlogSensitiveHeaders(keys...), WithSlogSensitiveQueryKeys(queryKeys...)
			keys[0], queryKeys[0] = "changed", "changed"
			ctx := defgo.WithCallInfo(t.Context(), defgo.CallInfo{
				Endpoint:      "https://secret-user:secret-pass@example.test/base",
				Path:          "/feed?token=secret-token",
				Attempt:       3,
				CorrelationID: "correlation",
			})
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://secret-user:secret-pass@example.test/base/feed?api_key=secret-key&private=secret-custom&keep=visible", nil)
			req.Header = http.Header{
				"Authorization": {"secret-header"}, "Proxy-Authorization": {"secret-header"},
				"Cookie": {"secret-cookie"}, "Set-Cookie": {"secret-cookie"},
				"X-Api-Key": {"secret-header"}, "X-Auth-Token": {"secret-header"},
				"X-Private": {"secret-header"}, "X-Signing-Secret": {"secret-header"},
				"X-Signature": {"secret-header"}, "X-Trace": {"visible", "second"},
			}
			beforeURL := req.URL.String()
			resp := &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody}
			if responseURL != "" {
				resp.Request, _ = http.NewRequestWithContext(ctx, http.MethodGet, responseURL, nil)
			}
			boom := errors.New("fetch https://secret-user:secret-pass@example.test/?token=secret-token failed")
			got, err := HTTPTrace(logger, headerOpt, queryOpt)(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if httptrace.ContextClientTrace(r.Context()) == nil {
					t.Error("missing trace")
				}
				return resp, boom
			})).RoundTrip(req)
			if got != resp || err != boom || req.URL.String() != beforeURL {
				t.Fatal(got, err, "request mutated")
			}
			assertNoSecrets(t, b.String())
			record := logRecord(t, &b)
			headers := record["headers"].(map[string]any)
			if headers["Authorization"] != "REDACTED" || record["level"] != "ERROR" || record["attempt"] != float64(3) {
				t.Fatal(record)
			}
			if !strings.Contains(fmt.Sprint(headers["X-Trace"]), "visible") || !strings.Contains(record["url"].(string), "keep=visible") {
				t.Fatal(record)
			}
			if responseURL != "" && !strings.Contains(record["url"].(string), "/response?") {
				t.Fatal(record)
			}
		})
	}
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{Level: slog.LevelWarn}))
	old := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(old) })
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.test/", nil)
	req.Header.Set("X-Trace", "visible")
	if _, err := HTTPTrace(nil)(okRT()).RoundTrip(req); err != nil || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
	if _, err := HTTPTrace(nil, WithSlogLevel(slog.LevelWarn), WithSlogIncludeHeaders(false))(okRT()).RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	if r := logRecord(t, &b); r["headers"] != nil || r["level"] != "WARN" {
		t.Fatal(r)
	}
	b.Reset()
	if _, err := HTTPTrace(logger, WithSlogErrorLevel(slog.LevelDebug))(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.Canceled
	})).RoundTrip(req); err != context.Canceled || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
}

func TestHTTPTraceConcurrentHooks(t *testing.T) {
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, nil))
	rt := HTTPTrace(logger)(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		trace := httptrace.ContextClientTrace(r.Context())
		var hooks sync.WaitGroup
		for i := range 8 {
			hooks.Go(func() {
				addr := fmt.Sprintf("127.0.0.%d:80", i)
				trace.DNSStart(httptrace.DNSStartInfo{Host: "localhost"})
				trace.DNSDone(httptrace.DNSDoneInfo{Err: errors.New("DNS https://example.test/?token=secret-token")})
				trace.ConnectStart("tcp", addr)
				trace.ConnectDone("tcp", addr, errors.New("dial https://example.test/?api_key=secret-key"))
				trace.TLSHandshakeStart()
				trace.TLSHandshakeDone(tls.ConnectionState{}, errors.New("tls https://secret-user:secret-pass@example.test/"))
				trace.GotConn(httptrace.GotConnInfo{Reused: true, WasIdle: true, IdleTime: time.Millisecond})
				trace.WroteHeaders()
				trace.GotFirstResponseByte()
			})
		}
		hooks.Wait()
		return nil, context.Canceled
	}))
	var calls sync.WaitGroup
	for range 20 {
		calls.Go(func() {
			if _, err := rt.RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != context.Canceled {
				t.Error(err)
			}
		})
	}
	calls.Wait()
	assertNoSecrets(t, b.String())
	if lines := strings.Count(b.String(), "\n"); lines != 20 {
		t.Fatal(lines)
	}
}

func TestHTTPTracePhaseErrors(t *testing.T) {
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, nil))
	_, err := HTTPTrace(logger)(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		trace := httptrace.ContextClientTrace(r.Context())
		trace.DNSStart(httptrace.DNSStartInfo{})
		trace.DNSDone(httptrace.DNSDoneInfo{Err: errors.New("dns failed")})
		trace.ConnectStart("tcp", "one")
		trace.ConnectStart("tcp", "two")
		trace.ConnectDone("tcp", "two", nil)
		trace.ConnectDone("tcp", "one", errors.New("dial failed"))
		trace.TLSHandshakeStart()
		trace.TLSHandshakeDone(tls.ConnectionState{}, errors.New("tls failed"))
		trace.WroteHeaders()
		trace.GotFirstResponseByte()
		return nil, context.Canceled
	})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
	if err != context.Canceled {
		t.Fatal(err)
	}
	r := logRecord(t, &b)
	trace := r["trace"].(map[string]any)
	for _, key := range []string{"dns_duration", "connect_duration", "tls_duration", "ttfb", "dns_error", "connect_error", "tls_error"} {
		if trace[key] == nil {
			t.Errorf("missing %s: %v", key, trace)
		}
	}
}

func TestSlogRedactionEdgeCases(t *testing.T) {
	for _, raw := range []string{
		"https://secret-user:secret-pass@example.test",
		"https://example.test/items?page=2&sort=asc",
		"https://secret-user:secret-pass@example.test/%zz?%74oken=secret-token;API_KEY=secret-key&private=secret-custom&keep=visible",
		"//secret-user:secret-pass@example.test/?token=secret-token&keep=visible",
		"https://secret-user:secret-pass@one.test/path,https://secret-user:secret-pass@two.test/?token=secret-token&keep=visible",
		"https://one.test/?redirect=https://secret-user:secret-pass@two.test/?api_key=secret-key&keep=visible",
	} {
		t.Run(raw, func(t *testing.T) {
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			err := errors.New("fetch \"" + raw + "\" failed")
			ctx := defgo.WithCallInfo(t.Context(), defgo.CallInfo{Path: raw, Endpoint: raw})
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/", nil)
			_, got := Slog(logger, WithSlogSensitiveQueryKeys("private"))(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
				return nil, err
			})).RoundTrip(req)
			if got != err {
				t.Fatal(got)
			}
			assertNoSecrets(t, b.String())
			if strings.Contains(raw, "keep=visible") && !strings.Contains(b.String(), "keep=visible") {
				t.Fatal(b.String())
			}
		})
	}
}

type countedLogValue struct{ calls *atomic.Int32 }

func (v countedLogValue) LogValue() slog.Value {
	v.calls.Add(1)
	return slog.GroupValue(slog.String("password", "secret-meta"), slog.Int("keep", 7))
}

func TestSlogMetadataFormatting(t *testing.T) {
	var calls atomic.Int32
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{Level: slog.LevelWarn}))
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	ctx := defgo.WithCallInfo(t.Context(), defgo.CallInfo{
		Meta: map[string]any{
			"formatted": countedLogValue{&calls},
			"cycle":     cyclic,
			"list":      []any{map[string]any{"access_token": "secret-meta"}, true},
			"strings":   []string{"visible", "https://example.test/?token=secret-token"},
			"opaque":    struct{ Password string }{"secret-meta"},
			"nil":       nil,
			"panic":     panicLogValue{},
			"slogStr":   slog.StringValue("https://example.test/?token=secret-token"),
		},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/", nil)
	if _, err := Slog(logger)(okRT()).RoundTrip(req); err != nil || calls.Load() != 0 {
		t.Fatal(err, calls.Load())
	}
	if _, err := Slog(logger, WithSlogLevel(slog.LevelWarn))(okRT()).RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	assertNoSecrets(t, b.String())
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
	r := logRecord(t, &b)
	meta := r["meta"].(map[string]any)
	formatted := meta["formatted"].(map[string]any)
	if formatted["password"] != "REDACTED" || formatted["keep"] != float64(7) || meta["opaque"] != "REDACTED" || meta["panic"] != "REDACTED" {
		t.Fatal(meta)
	}
	_ = reflect.TypeFor[slog.Value]()
}

func TestHTTPTraceDurations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&b, nil))
		_, err := HTTPTrace(logger)(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			trace := httptrace.ContextClientTrace(r.Context())
			trace.DNSStart(httptrace.DNSStartInfo{})
			time.Sleep(time.Second)
			trace.DNSDone(httptrace.DNSDoneInfo{})
			trace.ConnectStart("tcp", "one")
			time.Sleep(time.Second)
			trace.ConnectStart("tcp", "two")
			time.Sleep(2 * time.Second)
			trace.ConnectDone("tcp", "one", nil)
			time.Sleep(time.Second)
			trace.ConnectDone("tcp", "two", nil)
			trace.TLSHandshakeStart()
			time.Sleep(time.Second)
			trace.TLSHandshakeDone(tls.ConnectionState{}, nil)
			trace.WroteHeaders()
			time.Sleep(2 * time.Second)
			trace.GotFirstResponseByte()
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
		})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
		if err != nil {
			t.Fatal(err)
		}
		r := logRecord(t, &b)
		trace := r["trace"].(map[string]any)
		for key, want := range map[string]time.Duration{"dns_duration": time.Second, "connect_duration": 6 * time.Second, "tls_duration": time.Second, "ttfb": 2 * time.Second} {
			if trace[key] != float64(want) {
				t.Errorf("%s = %v, want %v", key, trace[key], want)
			}
		}
		if r["duration"] != float64(8*time.Second) {
			t.Fatal(r)
		}
	})
}

func TestHTTPTraceResolvedURLAndFragment(t *testing.T) {
	for _, rawURL := range []string{"", "https://example.test/base/feed?keep=visible&token=secret-token#section"} {
		var b bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&b, nil))
		req := newHTTPReq(t.Context(), http.MethodGet, "https://example.test/base/feed?keep=visible&token=secret-token", nil)
		_, err := HTTPTrace(logger)(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			resp := &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}
			if rawURL != "" {
				resp.Request, _ = http.NewRequestWithContext(r.Context(), http.MethodGet, rawURL, nil)
			}
			return resp, nil
		})).RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		assertNoSecrets(t, b.String())
		want := "https://example.test/base/feed?keep=visible&token=REDACTED"
		if rawURL != "" {
			want += "#section"
		}
		if got := logRecord(t, &b)["url"]; got != want {
			t.Fatalf("url = %v; want %s", got, want)
		}
	}
}

func TestSlogOperationNameMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		meta map[string]any
		want any
	}{
		{"name", map[string]any{"name": "getFeed"}, "getFeed"},
		{"operationId", map[string]any{"operationId": "getFeedOp"}, "getFeedOp"},
		{"name over operationId", map[string]any{"name": "preferred", "operationId": "fallback"}, "preferred"},
		{"empty name fallback", map[string]any{"name": "", "operationId": "fallback"}, "fallback"},
		{"non-string name fallback", map[string]any{"name": 123, "operationId": "fallback"}, "fallback"},
		{"empty and non-string", map[string]any{"name": "", "operationId": 123}, nil},
		{"nil meta", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			ctx := defgo.WithCallInfo(t.Context(), defgo.CallInfo{Meta: tc.meta})
			req := newHTTPReq(ctx, http.MethodGet, "https://example.test/feed", nil)
			if _, err := Slog(logger)(okRT()).RoundTrip(req); err != nil {
				t.Fatal(err)
			}
			r := logRecord(t, &b)
			if r["operation"] != tc.want {
				t.Fatalf("operation = %v, want %v", r["operation"], tc.want)
			}
		})
	}

	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, nil))
	client := defgo.NewClient(
		defgo.WithEndpoints("http://test"),
		defgo.WithMiddleware(Slog(logger, WithSlogIncludeMeta(false))),
		defgo.WithTransport(okRT()),
	)
	op := defgo.GET[struct{}, struct{}]("/feed", defgo.WithMeta(map[string]any{"operationId": "listFeed"}))
	if _, err := op.Do(t.Context(), client, struct{}{}); err != nil {
		t.Fatal(err)
	}
	r := logRecord(t, &b)
	if r["operation"] != "listFeed" || r["meta"] != nil {
		t.Fatalf("unexpected record: %v", r)
	}
}

func TestHTTPTracePoolReuse(t *testing.T) {
	var b bytes.Buffer
	disabledLogger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{Level: slog.LevelWarn}))
	enabledLogger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{Level: slog.LevelInfo}))
	dirtyMW := HTTPTrace(disabledLogger, WithSlogLevel(slog.LevelWarn), WithSlogErrorLevel(slog.LevelDebug))
	cleanMW := HTTPTrace(enabledLogger)

	for range 20 {
		// Disabled-error call invokes all trace hooks (including an unclosed ConnectStart) before returning !enabled.
		_, err := dirtyMW(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			trace := httptrace.ContextClientTrace(r.Context())
			trace.DNSStart(httptrace.DNSStartInfo{})
			trace.DNSDone(httptrace.DNSDoneInfo{Err: errors.New("dns leak")})
			trace.ConnectStart("tcp", "stale")
			trace.ConnectStart("tcp", "done")
			trace.ConnectDone("tcp", "done", errors.New("connect leak"))
			trace.TLSHandshakeStart()
			trace.TLSHandshakeDone(tls.ConnectionState{}, errors.New("tls leak"))
			trace.GotConn(httptrace.GotConnInfo{Reused: true, WasIdle: true, IdleTime: time.Second})
			trace.WroteHeaders()
			trace.GotFirstResponseByte()
			return nil, context.Canceled
		})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil))
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}

		// Subsequent enabled call firing ConnectDone("tcp", "stale") without ConnectStart must observe zero leaked trace or connect state.
		b.Reset()
		if _, err := cleanMW(defgo.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			httptrace.ContextClientTrace(r.Context()).ConnectDone("tcp", "stale", nil)
			return okRT().RoundTrip(r)
		})).RoundTrip(newHTTPReq(t.Context(), http.MethodGet, "https://example.test/", nil)); err != nil {
			t.Fatal(err)
		}
		r := logRecord(t, &b)
		if r["trace"] != nil {
			t.Fatalf("pooled slogTrace leaked state: %v", r["trace"])
		}
	}
}
