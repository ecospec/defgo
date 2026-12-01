package defgo

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func FuzzResolveRequestURL(f *testing.F) {
	for _, seed := range []struct{ base, path, query string }{
		{"https://api.example.com/v1/", "orders/42", "page=1&tag=a&tag=b"},
		{"http://api.example.com/", "/orders", "q=a%20b"},
		{"https://api.example.com/a%20b/", "caf%C3%A9", ""},
		{"ws://api.example.com/", "events", ""},
		{"wss://api.example.com/", "events", ""},
		{"", "", ""},
		{"ftp://api.example.com/", "orders", ""},
		{"https://user:pass@api.example.com", "orders", ""},
		{"https://api.example.com/?q=x", "orders", ""},
		{"https://api.example.com/#fragment", "orders", ""},
	} {
		f.Add(seed.base, seed.path, seed.query)
	}
	for _, vector := range []string{"..", "../admin", "%2e%2e", "%252e%252e", "//evil.com", "/a//b", "\\", "?", "#", "http:evil.com", "https://user:pass@api.example.com", "\x00", "\x1f", "\x7f"} {
		f.Add("https://api.example.com/v1/", vector, "q="+vector)
		f.Add("https://api.example.com/"+vector, "orders", "")
	}
	f.Fuzz(func(t *testing.T, baseRaw, path, queryRaw string) {
		bases := []*url.URL{
			{Scheme: "https", Host: "api.example.com", Path: "/v1/"},
			{Scheme: "http", Host: "api.example.com", Path: "/"},
		}
		u, err := ParseBaseEndpoint(baseRaw)
		if err != nil {
			if CodeOf(err) != FaultReqBuildFailed {
				t.Fatalf("ParseBaseEndpoint(%q): %v", baseRaw, err)
			}
		} else {
			if u == nil || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" || u.Host == "" || !strings.HasSuffix(u.Path, "/") {
				t.Fatalf("invalid parsed base for %q: %+v", baseRaw, u)
			}
			switch u.Scheme {
			case "http", "https":
				bases = append(bases, u)
			case "ws", "wss":
			default:
				t.Fatalf("unexpected base scheme: %q", u.Scheme)
			}
		}
		query, _ := url.ParseQuery(queryRaw)
		for _, base := range bases {
			resolved, err := ResolveRequestURL(base, path, query)
			if err != nil {
				if CodeOf(err) != FaultReqBuildFailed {
					t.Fatalf("ResolveRequestURL(%q, %q): %v", base, path, err)
				}
				continue
			}
			if resolved == nil || resolved.Scheme != base.Scheme || resolved.Host != base.Host || resolved.User != nil || !strings.HasPrefix(resolved.Path, base.Path) || !strings.HasPrefix(resolved.EscapedPath(), base.EscapedPath()) {
				t.Fatalf("resolved URL escaped base %q: %q -> %v", base, path, resolved)
			}
			for _, c := range resolved.Path {
				if c <= 0x1f || c == 0x7f || c == '\\' {
					t.Fatalf("unsafe resolved path: %q", resolved.Path)
				}
			}
		}
	})
}

func FuzzParseRetryAfter(f *testing.F) {
	now := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	for _, seed := range []string{"", "0", "5", " 120 ", "-1", "+1", "99999999999999999999", "garbage",
		now.Add(5 * time.Second).Format(http.TimeFormat),
		now.Add(5 * time.Second).Format(time.RFC850),
		now.Add(5 * time.Second).Format(time.ANSIC),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		for _, limit := range []time.Duration{0, 10 * time.Second, 60 * time.Second} {
			for _, jitter := range []float64{0, 0.2, 1} {
				delay, ok, exceedsMax := ParseRetryAfter(value, now, limit, jitter, func() float64 { return 0.75 })
				if delay < 0 || (!ok && (exceedsMax || delay != 0)) || (ok && !exceedsMax && limit > 0 && delay > limit) {
					t.Fatalf("ParseRetryAfter(%q, max=%v, jitter=%v) = (%v, %v, %v)", value, limit, jitter, delay, ok, exceedsMax)
				}
			}
		}
	})
}

func FuzzPatchJSON(f *testing.F) {
	for _, seed := range []string{`{}`, `{"name":null}`, `{"name":"ada"}`, `{"name":""}`, `{"name":123}`, `null`, `""`, `"ada"`, `{bad`, `{"name":"ada","name":null}`} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var object struct {
			Name Patch[string] `json:"name,omitzero"`
		}
		_ = jsonv2.Unmarshal(data, &object)
		var patch Patch[string]
		if err := jsonv2.Unmarshal(data, &patch); err != nil {
			return
		}
		encoded, err := jsonv2.Marshal(patch)
		if err != nil {
			t.Fatalf("marshal accepted patch: %v", err)
		}
		var roundTrip Patch[string]
		if err := jsonv2.Unmarshal(encoded, &roundTrip); err != nil {
			t.Fatalf("unmarshal marshaled patch: %v", err)
		}
		value, hasValue := patch.Value()
		got, gotValue := roundTrip.Value()
		if patch.IsSet() != roundTrip.IsSet() || patch.IsNull() != roundTrip.IsNull() || value != got || hasValue != gotValue {
			t.Fatalf("patch round trip changed state: %+v -> %+v", patch, roundTrip)
		}
	})
}
