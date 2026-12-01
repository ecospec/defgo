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
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/defjs/defgo"
	. "github.com/defjs/defgo/middleware"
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

func TestSlogOperation(t *testing.T) {
	const target = "https://secret-user:secret-pass@example.test/feed?token=secret-token&api_key=secret-key&private=secret-custom&keep=visible"
	fault := defgo.NewFault(defgo.FaultNetUnreachable, "fetch \""+target+"\" failed; retry https://example.test/?token=secret-token", nil).WithMeta(defgo.ResponseMeta{Status: 503, Attempt: 2, URL: target, Endpoint: target})
	for _, tc := range []struct {
		name  string
		err   error
		level string
	}{
		{"success", nil, "INFO"}, {"plain error", errors.New("fetch " + target), "ERROR"}, {"fault", fault, "ERROR"}, {"canceled", context.Canceled, "ERROR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			info := defgo.OperationInfo{Kind: defgo.OperationSSE, Name: "feed", Method: "GET", Path: "/feed?token=secret-token", CorrelationID: "correlation", Endpoint: target, Meta: map[string]any{"api_key": "secret-meta", "custom_secret": "secret-meta", "private": "secret-custom", "visible": 42, "link": target, "nested": map[string]any{"password": "secret-meta", "keep": "ok"}}}
			before := fmt.Sprint(info.Meta)
			ctx := t.Context()
			if tc.name == "canceled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			called := false
			err := SlogOperation(logger, WithSlogSensitiveQueryKeys("private"))(ctx, info, func(got context.Context) error {
				called = true
				if got != ctx {
					t.Error("context replaced")
				}
				return tc.err
			})
			if err != tc.err || !called {
				t.Fatal(err, called)
			}
			assertNoSecrets(t, b.String())
			r := logRecord(t, &b)
			for k, want := range map[string]any{"msg": "defgo.operation", "level": tc.level, "kind": "sse", "operation": "feed", "method": "GET", "correlation_id": "correlation", "path": "/feed?token=REDACTED"} {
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
			if tc.name == "fault" {
				if r["fault_code"] != string(defgo.FaultNetUnreachable) || r["status"] != float64(503) || r["attempt"] != float64(2) || r["url"] == nil {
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
	info := defgo.OperationInfo{Kind: defgo.OperationHTTP, Meta: map[string]any{"value": panicLogValue{}}}
	if err := SlogOperation(logger)(t.Context(), info, func(context.Context) error { return nil }); err != nil || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
	if err := SlogOperation(logger, WithSlogErrorLevel(slog.LevelDebug))(t.Context(), info, func(context.Context) error { return context.Canceled }); err != context.Canceled || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
	if err := SlogOperation(logger, WithSlogLevel(slog.LevelWarn), WithSlogIncludeMeta(false), nil)(t.Context(), info, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	r := logRecord(t, &b)
	if r["level"] != "WARN" || r["meta"] != nil || r["operation"] != nil || r["endpoint"] != nil {
		t.Fatal(r)
	}
	b.Reset()
	if err := SlogOperation(logger, WithSlogErrorLevel(slog.LevelWarn))(t.Context(), defgo.OperationInfo{}, func(context.Context) error { return context.Canceled }); err != context.Canceled {
		t.Fatal(err)
	}
	if logRecord(t, &b)["level"] != "WARN" {
		t.Fatal(b.String())
	}
	b.Reset()
	old := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(old) })
	if err := SlogOperation(nil, WithSlogLevel(slog.LevelWarn))(t.Context(), defgo.OperationInfo{}, func(context.Context) error { return nil }); err != nil {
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
			c := defgo.NewClient(defgo.WithEndpoint(endpoint), defgo.WithTransport(transport), defgo.WithInterceptors(HTTPTraceInterceptor(logger)))
			op := defgo.GET0[string, string]("trace", defgo.QuerySpec0[string, string]{Path: "/feed"})
			var oldHook atomic.Int32
			ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { oldHook.Add(1) }})
			for i := range 2 {
				b.Reset()
				if out, err := op.Do(ctx, c); err != nil || out != "ok" {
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
			req := &defgo.HTTPRequest{Method: "GET", BaseEndpoint: "https://secret-user:secret-pass@example.test/base", Path: "/feed?token=secret-token", Query: url.Values{"api_key": {"secret-key"}, "private": {"secret-custom"}, "keep": {"visible"}}, Headers: http.Header{"Authorization": {"secret-header"}, "Proxy-Authorization": {"secret-header"}, "Cookie": {"secret-cookie"}, "Set-Cookie": {"secret-cookie"}, "X-Api-Key": {"secret-header"}, "X-Auth-Token": {"secret-header"}, "X-Private": {"secret-header"}, "X-Signing-Secret": {"secret-header"}, "X-Signature": {"secret-header"}, "X-Trace": {"visible", "second"}}, Attempt: 3, CorrelationID: "correlation"}
			before := req.Clone()
			resp := &defgo.HTTPResponse{Status: 503, URL: responseURL}
			fault := defgo.NewFault(defgo.FaultNetUnreachable, "fetch https://secret-user:secret-pass@example.test/?token=secret-token failed", nil)
			got, err := HTTPTraceInterceptor(logger, headerOpt, queryOpt)(t.Context(), req, func(ctx context.Context, r *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				if httptrace.ContextClientTrace(ctx) == nil || r != req {
					t.Error("missing trace or request replaced")
				}
				return resp, fault
			})
			if got != resp || err != fault || !reflect.DeepEqual(req, before) {
				t.Fatal(got, err, "request mutated")
			}
			assertNoSecrets(t, b.String())
			record := logRecord(t, &b)
			headers := record["headers"].(map[string]any)
			if headers["Authorization"] != "REDACTED" || record["level"] != "ERROR" || record["fault_code"] != string(defgo.FaultNetUnreachable) || record["attempt"] != float64(3) {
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
	req := &defgo.HTTPRequest{Headers: http.Header{"X-Trace": {"visible"}}}
	if _, err := HTTPTraceInterceptor(nil)(t.Context(), req, okNext); err != nil || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
	if _, err := HTTPTraceInterceptor(nil, WithSlogLevel(slog.LevelWarn), WithSlogIncludeHeaders(false))(t.Context(), req, okNext); err != nil {
		t.Fatal(err)
	}
	if r := logRecord(t, &b); r["headers"] != nil || r["level"] != "WARN" {
		t.Fatal(r)
	}
	b.Reset()
	if _, err := HTTPTraceInterceptor(logger, WithSlogErrorLevel(slog.LevelDebug))(t.Context(), req, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) { return nil, context.Canceled }); err != context.Canceled || b.Len() != 0 {
		t.Fatal(err, b.String())
	}
}

func TestHTTPTraceConcurrentHooks(t *testing.T) {
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, nil))
	interceptor := HTTPTraceInterceptor(logger)
	var calls sync.WaitGroup
	for range 20 {
		calls.Go(func() {
			var hooks sync.WaitGroup
			_, err := interceptor(t.Context(), &defgo.HTTPRequest{Method: "GET"}, func(ctx context.Context, _ *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
				trace := httptrace.ContextClientTrace(ctx)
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
				return nil, context.Canceled
			})
			hooks.Wait()
			if err != context.Canceled {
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
	_, err := HTTPTraceInterceptor(logger)(t.Context(), &defgo.HTTPRequest{}, func(ctx context.Context, _ *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
		trace := httptrace.ContextClientTrace(ctx)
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
	})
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
		"https://secret-user:secret-pass@example.test/%zz?%74oken=secret-token;API_KEY=secret-key&private=secret-custom&keep=visible",
		"//secret-user:secret-pass@example.test/?token=secret-token&keep=visible",
		"https://secret-user:secret-pass@one.test/path,https://secret-user:secret-pass@two.test/?token=secret-token&keep=visible",
		"https://one.test/?redirect=https://secret-user:secret-pass@two.test/?api_key=secret-key&keep=visible",
	} {
		t.Run(raw, func(t *testing.T) {
			var b bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&b, nil))
			err := errors.New("fetch \"" + raw + "\" failed")
			got := SlogOperation(logger, WithSlogSensitiveQueryKeys("private"))(t.Context(), defgo.OperationInfo{Path: raw, Endpoint: raw}, func(context.Context) error { return err })
			if got != err {
				t.Fatal(got)
			}
			assertNoSecrets(t, b.String())
			if !strings.Contains(b.String(), "keep=visible") {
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
	info := defgo.OperationInfo{Meta: map[string]any{"formatted": countedLogValue{&calls}, "cycle": cyclic, "list": []any{map[string]any{"access_token": "secret-meta"}, true}, "strings": []string{"visible", "https://example.test/?token=secret-token"}, "opaque": struct{ Password string }{"secret-meta"}, "nil": nil, "panic": panicLogValue{}}}
	if err := SlogOperation(logger)(t.Context(), info, func(context.Context) error { return nil }); err != nil || calls.Load() != 0 {
		t.Fatal(err, calls.Load())
	}
	if err := SlogOperation(logger, WithSlogLevel(slog.LevelWarn))(t.Context(), info, func(context.Context) error { return nil }); err != nil {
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
}

func TestHTTPTraceDurations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&b, nil))
		_, err := HTTPTraceInterceptor(logger)(t.Context(), &defgo.HTTPRequest{}, func(ctx context.Context, _ *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			trace := httptrace.ContextClientTrace(ctx)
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
			return defgo.MakeResponse(200, nil, nil), nil
		})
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
		_, err := HTTPTraceInterceptor(logger)(t.Context(), &defgo.HTTPRequest{Method: "GET", BaseEndpoint: "https://example.test/base", Path: "/feed", Query: url.Values{"token": {"secret-token"}, "keep": {"visible"}}}, func(context.Context, *defgo.HTTPRequest) (*defgo.HTTPResponse, error) {
			return &defgo.HTTPResponse{Status: 200, URL: rawURL}, nil
		})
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
