package wire

import (
	"net/url"
	"reflect"
	"strings"
	"testing"
)

func requireBuildFault(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.HasPrefix(err.Error(), "defgo: ") {
		t.Fatalf("want defgo build error, got %v", err)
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

func TestPathTemplateDualSyntax(t *testing.T) {
	for _, pattern := range []string{"/{id}", "/:id", "{id}", ":id"} {
		pt, err := CompilePathTemplate(pattern)
		if err != nil {
			t.Fatal(err)
		}
		prefix := ""
		if strings.HasPrefix(pattern, "/") {
			prefix = "/"
		}
		for _, value := range []string{"a/b", "a b?#", "café", "%2e%2e", "a:b"} {
			got, err := pt.Expand(map[string]string{"id": value})
			if err != nil || got != prefix+url.PathEscape(value) {
				t.Fatal(pattern, value, got, err)
			}
		}
		for _, value := range []string{"", ".", "..", "\x00", "a\nb", "\x7f"} {
			_, err := pt.Expand(map[string]string{"id": value})
			requireBuildFault(t, err)
		}
		_, err = pt.Expand(nil)
		requireBuildFault(t, err)
	}
	pt, err := CompilePathTemplate("/orgs/{orgID}/items/:itemID/{orgID}/static/a:b")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"orgID", "itemID", "orgID"}
	if !reflect.DeepEqual(pt.Params(), want) {
		t.Fatal(pt.Params())
	}
	params := pt.Params()
	params[0] = "mutated"
	if !reflect.DeepEqual(pt.Params(), want) {
		t.Fatal("Params aliases template")
	}
	got, err := pt.Expand(map[string]string{"orgID": "a/b", "itemID": "x y"})
	if err != nil || got != "/orgs/a%2Fb/items/x%20y/a%2Fb/static/a:b" {
		t.Fatal(got, err)
	}
	static, err := CompilePathTemplate("/static")
	if err != nil || static.Params() != nil || (*PathTemplate)(nil).Params() != nil {
		t.Fatal("no parameters must return nil", err)
	}
	base, err := ParseBaseEndpoint("https://example.test/api")
	if err != nil {
		t.Fatal(err)
	}
	pt, err = CompilePathTemplate("/items/{id}")
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"a/../b", "%2e%2e", "a\x00b", ".."} {
		path, err := pt.Expand(map[string]string{"id": value})
		if err == nil {
			_, err = ResolveRequestURL(base, path, nil)
		}
		requireBuildFault(t, err)
	}
}

func TestMalformedPathPlaceholders(t *testing.T) {
	for _, pattern := range []string{
		"/{}", "{}", "/{id", "/id}", "{", "}", "/a{id}", "/{id}b", "/{a}{b}", "/{{id}}", "/{a{b}}", "/{a}b}", "/:{id}", "/:id{",
		"/{ }", "/{a b}", "/{a:b}", "/{.}", "/{..}", "/{a\u00a0b}", "/:", ":", "/orders/:", "/:a:b", "/:a b", "/:.", "/:..",
		"/{a\x00b}", "/{a\nb}", "/{a\\b}", "/{a?b}", "/{a#b}", "/{a//b}", "/{a://b}", "/%2e%2e/{id}",
	} {
		t.Run(pattern, func(t *testing.T) {
			_, err := CompilePathTemplate(pattern)
			requireBuildFault(t, err)
		})
	}
}

func TestResolveURLTrimmedTraversal(t *testing.T) {
	base := &url.URL{Scheme: "https", Host: "api.test", Path: "/v1"}
	for _, path := range []string{" .. ", "\u00a0..\u00a0", " a/.. "} {
		_, err := ResolveRequestURL(base, path, nil)
		requireBuildFault(t, err)
	}
}

func TestResolveURLRejectsOpaqueAuthorityOverride(t *testing.T) {
	// URL.String uses Opaque instead of Host; the parsed authority must still match.
	base := &url.URL{Scheme: "https", Host: "api.test", Opaque: "//other.test/v1/"}
	for _, resolve := range []func(*url.URL, string, url.Values) (*url.URL, error){ResolveRequestURL, ResolveWSURL} {
		got, err := resolve(base, "orders", nil)
		requireBuildFault(t, err)
		if got != nil || !strings.Contains(err.Error(), "request escapes base endpoint") {
			t.Fatal(got, err)
		}
	}
}

func TestNewCorrelationID(t *testing.T) {
	a, b := NewCorrelationID(), NewCorrelationID()
	if len(a) != 36 || a == b {
		t.Fatalf("unexpected IDs: %q, %q", a, b)
	}
}

func TestURLFastHelpers(t *testing.T) {
	if !IsFastRelPath("") || IsFastRelPath("a/%20") || IsFastRelPath("a/../b") || IsFastRelPath(" a ") {
		t.Fatal("unexpected IsFastRelPath result")
	}
	if raw, trimmed, ok := (*PathTemplate)(nil).FastStatic(); ok || raw != "" || trimmed != "" {
		t.Fatal("nil FastStatic must be false")
	}
	pt, err := CompilePathTemplate("/orders/list")
	if err != nil {
		t.Fatal(err)
	}
	raw, trimmed, ok := pt.FastStatic()
	if !ok || raw != "/orders/list" || trimmed != "orders/list" {
		t.Fatalf("FastStatic = %q, %q, %v", raw, trimmed, ok)
	}
	baseRoot, _ := ParseBaseEndpoint("https://api.test")
	if u := ResolveFast(baseRoot, "/orders/list", "a=1"); u.String() != "https://api.test/orders/list?a=1" {
		t.Fatalf("ResolveFast root = %s", u)
	}
	if u := ResolveFast(&url.URL{Scheme: "https", Host: "api.test", Path: ""}, "a", ""); u.String() != "https://api.test/a" {
		t.Fatalf("ResolveFast empty path = %s", u)
	}
	if u := ResolveFast(&url.URL{Scheme: "https", Host: "api.test", Path: "/v1"}, "a", ""); u.String() != "https://api.test/v1/a" {
		t.Fatalf("ResolveFast no-slash path = %s", u)
	}
	if u, err := ResolveRequestURL(baseRoot, " /orders", url.Values{"b": {"1", "2"}}); err != nil || u.RawQuery != "b=1&b=2" {
		t.Fatalf("ResolveRequestURL multi-val query = %v, %v", u, err)
	}
	for range 32 {
		if u, err := ResolveRequestURL(baseRoot, "/x", url.Values{"z": {"1"}, "a": {"2"}}); err != nil || u.RawQuery != "a=2&z=1" {
			t.Fatalf("ResolveRequestURL 2-query = %v, %v", u, err)
		}
	}
	if u, err := ResolveRequestURL(baseRoot, "/x", url.Values{"a": {"1"}, "b": {"2"}, "c": {"3"}}); err != nil || u.RawQuery != "a=1&b=2&c=3" {
		t.Fatalf("ResolveRequestURL 3-query = %v, %v", u, err)
	}
	baseSub, _ := ParseBaseEndpoint("https://api.test/v1")
	if u := ResolveFast(baseSub, "/orders/list", ""); u.String() != "https://api.test/v1/orders/list" {
		t.Fatalf("ResolveFast sub = %s", u)
	}
	if _, err := ResolveRequestURL(baseRoot, "a\\b", nil); err == nil {
		t.Fatal("expected badPath error")
	}
	if _, err := ResolveRequestURL(baseRoot, " :invalid", nil); err == nil {
		t.Fatal("expected invalid path error")
	}
}

func TestRedact(t *testing.T) {
	extraA := map[string]struct{}{"custom": {}, "x-amz-meta": {}}
	extraB := map[string]struct{}{"secondary": {}}
	longSafe := strings.Repeat("safe_segment_", 6)
	for _, tc := range []struct {
		key  string
		want bool
	}{
		{"token", true},
		{"secretField", true},
		{"foo[x-amz-meta]", true},
		{"accessToken", true},
		{"%73ig", true},
		{"%zz", false},
		{"x-custom-id", true},
		{"custom", true},
		{"my_secondary_param", true},
		{"x-amz-meta", true},
		{longSafe, false},
		{"safe", false},
	} {
		if got := SensitiveKey(tc.key, extraA, extraB); got != tc.want {
			t.Fatalf("SensitiveKey(%q) = %v, want %v", tc.key, got, tc.want)
		}
	}
	for _, tc := range []struct{ raw, want string }{
		{"https://api.test/v1/items", "https://api.test/v1/items"},
		{"https://user:pass@api.test/v1?token=abc;empty=&safe=1&next=https://a:b@h.test/?key=k#secret=v&", "https://REDACTED:REDACTED@api.test/v1?token=REDACTED;empty=&safe=1&next=https://REDACTED:REDACTED@h.test/?key=REDACTED#secret=REDACTED&"},
		{"https://api.test/@alice?safe=1&next=" + url.QueryEscape("https://api.test/cb?token=secret") + "#frag=https://api.test/?secret=x", "https://api.test/@alice?safe=1&next=" + url.QueryEscape("https://api.test/cb?token=REDACTED") + "#frag=https://api.test/?secret=REDACTED"},
		{"https://api.test/@alice?safe=1#https://user:pass@api.test/x", "https://api.test/@alice?safe=1#https://REDACTED:REDACTED@api.test/x"},
		{"https://api.test/@alice?safe=1#plain", "https://api.test/@alice?safe=1#plain"},
		{"https://api.test/@alice@bob", "https://api.test/@alice@bob"},
	} {
		if got := RedactURL(tc.raw, extraA); got != tc.want {
			t.Fatalf("RedactURL(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
	if RedactNetURL(nil, nil) != "" {
		t.Fatal("RedactNetURL(nil) non-empty")
	}
	if got := RedactNetURL(&url.URL{Scheme: "mailto", Opaque: "u@example.com", RawQuery: "token=s"}, nil); got != "mailto:u@example.com?token=REDACTED" {
		t.Fatalf("RedactNetURL opaque = %q", got)
	}
	if got := RedactNetURL(&url.URL{Scheme: "https", User: url.UserPassword("u", "p"), Host: "api.test", Path: "/p", RawQuery: "token=s&k=v#frag=secret"}, nil); got != "https://REDACTED:REDACTED@api.test/p?token=REDACTED&k=v#frag=secret" {
		t.Fatalf("RedactNetURL = %q", got)
	}
	for _, tc := range []struct{ in, want string }{
		{"plain message", "plain message"},
		{"no eq ?justfrag#only", "no eq ?justfrag#only"},
		{"https://u:p@api.test/x?token=s", "https://REDACTED:REDACTED@api.test/x?token=REDACTED"},
		{"get https://api.test/x?token=s and /bare?secret=1!", "get https://api.test/x?token=REDACTED and /bare?secret=REDACTED"},
		{"get /bare?secret=1 done", "get /bare?secret=REDACTED done"},
		{"err user@host on https://api.test/safe", "err user@host on https://api.test/safe"},
	} {
		if got := RedactText(tc.in, nil); got != tc.want {
			t.Fatalf("RedactText(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
