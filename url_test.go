package defgo

import (
	"net/url"
	"reflect"
	"strings"
	"testing"
)

func requireBuildFault(t *testing.T, err error) {
	t.Helper()
	if err == nil || CodeOf(err) != FaultReqBuildFailed {
		t.Fatalf("want REQ_BUILD_FAILED, got %v", err)
	}
}

func TestPathTemplate(t *testing.T) {
	for _, tt := range []struct {
		pattern string
		params  map[string]string
		want    string
	}{
		{"/orders/:id", map[string]string{"id": "a/b"}, "/orders/a%2Fb"},
		{"/orders/:orderId/items/:itemId", map[string]string{"orderId": "42", "itemId": "a b?#"}, "/orders/42/items/a%20b%3F%23"},
		{":id", map[string]string{"id": "hello"}, "hello"},
		{"/static/a:b", nil, "/static/a:b"},
		{"", nil, ""},
	} {
		pt, err := CompilePathTemplate(tt.pattern)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pt.Expand(tt.params)
		if err != nil || got != tt.want {
			t.Fatalf("%q: %q %v", tt.pattern, got, err)
		}
	}
	pt, err := CompilePathTemplate("/orders/:id")
	if err != nil {
		t.Fatal(err)
	}
	for _, params := range []map[string]string{nil, {"other": "x"}, {"id": ""}, {"id": "."}, {"id": ".."}, {"id": "a\x00b"}, {"id": "\x7f"}, {"id": "\n"}} {
		_, err := pt.Expand(params)
		requireBuildFault(t, err)
	}
	var nilTemplate *PathTemplate
	_, err = nilTemplate.Expand(nil)
	requireBuildFault(t, err)
	for _, pattern := range []string{"/:", ":", "/orders/:", "/a?b", "/a#b", `/a\b`, "/a//b", "http://host", "..", "/a/../b", "/\x00", "/\x1f", "/\x7f"} {
		_, err := CompilePathTemplate(pattern)
		requireBuildFault(t, err)
	}
}

func TestParseBaseEndpoint(t *testing.T) {
	for _, tt := range []struct{ raw, want string }{
		{"http://api.test", "http://api.test/"},
		{"https://api.test/v1", "https://api.test/v1/"},
		{"ws://api.test/v1/", "ws://api.test/v1/"},
		{"wss://api.test/a/./b//", "wss://api.test/a/b/"},
		{"HTTPS://api.test/.", "https://api.test/"},
		{"https://api.test/caf%C3%A9", "https://api.test/caf%C3%A9/"},
		{"https://[::1]:8080/v1", "https://[::1]:8080/v1/"},
	} {
		u, err := ParseBaseEndpoint(tt.raw)
		if err != nil || u.String() != tt.want || u.RawPath != "" {
			t.Fatalf("%q: %v %v", tt.raw, u, err)
		}
	}
	for _, raw := range []string{"", "  ", "/v1", "api.test", "ftp://api.test", "https://user:pass@api.test", "https://user@api.test", "https://api.test?a=1", "https://api.test?", "https://api.test#frag", "https://api.test#", "https://api.test/\n", `https://api.test\a`, "https://api.test/..", "https://api.test/a/../b", "https://api.test/%2e%2e", "https://api.test/%2E", "https://api.test/%00", "https://api.test/%5c", "https://", "https://:80", "https://[bad", "https://api.test/%zz"} {
		t.Run(raw, func(t *testing.T) { _, err := ParseBaseEndpoint(raw); requireBuildFault(t, err) })
	}
}

func TestResolveURLs(t *testing.T) {
	for _, scheme := range []string{"http", "https", "ws", "wss"} {
		base, err := url.Parse(scheme + "://api.test/v1")
		if err != nil {
			t.Fatal(err)
		}
		before := base.Clone()
		query := url.Values{"q": {"a b&c"}, "tag": {"one", "two"}}
		wantScheme := scheme
		if scheme == "http" {
			wantScheme = "ws"
		}
		if scheme == "https" {
			wantScheme = "wss"
		}
		got, err := ResolveWSURL(base, "/orders/a%2Fb", query)
		if err != nil || got.String() != wantScheme+"://api.test/v1/orders/a%2Fb?q=a+b%26c&tag=one&tag=two" {
			t.Fatalf("WS: %v %v", got, err)
		}
		if scheme == "http" || scheme == "https" {
			got, err = ResolveRequestURL(base, "/orders/a%2Fb", query)
			if err != nil || got.Scheme != scheme || got.Path != "/v1/orders/a/b" || !reflect.DeepEqual(got.Query(), query) {
				t.Fatalf("HTTP: %v %v", got, err)
			}
		}
		if !reflect.DeepEqual(base, before) {
			t.Fatal("mutated base")
		}
		if query.Get("q") != "a b&c" {
			t.Fatal("mutated query")
		}
	}
	base, err := ParseBaseEndpoint("https://api.test/v1")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", "/", ".", "./orders", "orders", "/orders", "/v1-evil", " a ", "orders/a%3Fb%23c"} {
		got, err := ResolveRequestURL(base, path, nil)
		if err != nil || !strings.HasPrefix(got.Path, "/v1/") || got.RawQuery != "" {
			t.Fatalf("contained path %q: %v %v", path, got, err)
		}
	}
	unicodeBase, err := ParseBaseEndpoint("https://api.test/caf%C3%A9")
	if err != nil {
		t.Fatal(err)
	}
	got, err := ResolveRequestURL(unicodeBase, "orders", nil)
	if err != nil || got.String() != "https://api.test/caf%C3%A9/orders" {
		t.Fatalf("escaped directory: %v %v", got, err)
	}
}

func TestResolveURLRejectsEscapes(t *testing.T) {
	base := &url.URL{Scheme: "https", Host: "api.test", Path: "/v1"}
	resolvers := []struct {
		name    string
		resolve func(*url.URL, string, url.Values) (*url.URL, error)
	}{
		{"HTTP", ResolveRequestURL}, {"WS", ResolveWSURL},
	}
	for _, resolver := range resolvers {
		t.Run(resolver.name, func(t *testing.T) {
			for _, path := range []string{"..", "../admin", "../v2", "a/../b", "%2e%2e", "%2E%2e/admin", "%2e", ".%2e", "%2e.", "a%2f..%2fb", "%252e%252e", "//evil.com", "/a//b", `a\b`, "%5c", "a?b", "a#b", "http:evil.com", "https://evil.com", "//user:pass@evil.com", "\x00", "\x1f", "\x7f", "%00", " //evil.com ", " https://evil.com ", "%zz", "/./.."} {
				t.Run(path, func(t *testing.T) { _, err := resolver.resolve(base, path, nil); requireBuildFault(t, err) })
			}
			for _, bad := range []*url.URL{nil, {}, {Scheme: "https"}, {Scheme: "https", Host: ":80"}, {Scheme: "ftp", Host: "api.test"}, {Scheme: "HTTPS", Host: "api.test"}, {Scheme: "https", Host: "api.test", User: url.User("user")}, {Scheme: "https", Host: "api.test", Path: "/v1/../v2"}, {Scheme: "https", Host: "api.test", RawQuery: "secret=1"}, {Scheme: "https", Host: "api.test", Fragment: "frag"}} {
				_, err := resolver.resolve(bad, "orders", nil)
				requireBuildFault(t, err)
			}
		})
	}
	for _, scheme := range []string{"ws", "wss"} {
		_, err := ResolveRequestURL(&url.URL{Scheme: scheme, Host: "api.test"}, "orders", nil)
		requireBuildFault(t, err)
	}
}
