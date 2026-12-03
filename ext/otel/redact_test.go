package oteldefgo

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/ecospec/defgo"
)

func TestRedactURL(t *testing.T) {
	keys := []string{"token", "access_token", "refresh_token", "id_token", "auth_token", "bearer", "jwt", "key", "api_key", "apikey", "api-key", "access_key", "secret_key", "private_key", "secret", "client_secret", "app_secret", "password", "passwd", "pwd", "pass", "auth", "authorization", "sig", "signature", "AWSAccessKeyId", "X-Amz-Signature", "X-Amz-Credential", "X-Amz-Security-Token", "X-Goog-Signature", "X-Goog-Credential", "%73ig", "custom_TOKEN", "custom-token", "custom_secret", "custom-secret", "custom_key", "custom-key", "custom_sig", "custom-sig", "custom_signature", "custom-signature", "private"}
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			raw := "https://user:password@example.com/api?page=2&" + key + "=secret-value&safe=one%20two&" + key + "=another"
			want := "https://REDACTED:REDACTED@example.com/api?page=2&" + key + "=REDACTED&safe=one%20two&" + key + "=REDACTED"
			if got := redactURL(raw, "PRIVATE"); got != want {
				t.Fatalf("got %s want %s", got, want)
			}
		})
	}
	for _, tc := range []struct{ raw, want string }{
		{"https://user@example.com/?token=secret", "https://REDACTED:REDACTED@example.com/?token=REDACTED"},
		{"https://user:password@example.com/%zz?%73ig=secret&page=2", "https://REDACTED:REDACTED@example.com/%zz?%73ig=REDACTED&page=2"},
		{"//user:password@example.com/%zz?token=secret#fragment", "//REDACTED:REDACTED@example.com/%zz?token=REDACTED#fragment"},
		{"https://u:p@example.com:bad/x?token=secret;key=secret&&page=2&", "https://REDACTED:REDACTED@example.com:bad/x?token=REDACTED;key=REDACTED&&page=2&"},
		{"/path?token&safe&%zz=value", "/path?token=REDACTED&safe&%zz=value"},
		{"https://example.com/path?empty=&safe=1", "https://example.com/path?empty=&safe=1"},
	} {
		if got := redactURL(tc.raw); got != tc.want {
			t.Errorf("%s => %s, want %s", tc.raw, got, tc.want)
		}
	}
}

func TestURLResolutionAndLiveRedaction(t *testing.T) {
	h := setup(t, WithSensitiveQueryKeys("session"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "private-token" || r.URL.Query().Get("session") != "private-session" {
			t.Error("redaction modified wire query")
		}
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(server.Close)
	client := defgo.NewClient(defgo.WithEndpoints(server.URL), defgo.WithTransport(testTransport(t)), h.clientOpt)
	type queryInput struct {
		Token   string `query:"token"`
		Session string `query:"session"`
		Page    string `query:"page"`
	}
	request := defgo.GET[queryInput, string]("/", defgo.WithMeta(map[string]any{"name": "private"}))
	if _, err := request.Do(t.Context(), client, queryInput{Token: "private-token", Session: "private-session", Page: "2"}); err != nil {
		t.Fatal(err)
	}
	requireAttr(t, h.recorder.Ended()[0].Attributes(), "url.full", server.URL+"/?page=2&session=REDACTED&token=REDACTED")

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://user:password@example.com/orders?page=2&token=secret", nil)
	_, err := h.attemptMW(defgo.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("private endpoint")
	})).RoundTrip(req)
	if err == nil {
		t.Fatal("expected error")
	}
	spans := h.recorder.Ended()
	assertTarget(t, spans[len(spans)-1], "https://REDACTED:REDACTED@example.com/orders?page=2&token=REDACTED")
}

func TestTargetURLFallbacks(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want resolvedTarget
	}{
		{"http://user:pass@example.test/base/socket?token=secret", resolvedTarget{"http://REDACTED:REDACTED@example.test/base/socket?token=REDACTED", "example.test", 80}},
		{"wss://user:pass@example.test/base/socket?token=secret", resolvedTarget{"wss://REDACTED:REDACTED@example.test/base/socket?token=REDACTED", "example.test", 443}},
		{"https://example.test/%zz/feed?token=secret", resolvedTarget{urlFull: "https://example.test/%zz/feed?token=REDACTED"}},
	} {
		if got := targetFromURLString(tc.raw, nil); got != tc.want {
			t.Errorf("%s => %+v; want %+v", tc.raw, got, tc.want)
		}
	}
	i := &instrumentation{}
	current := resolvedTarget{"wss://original.test/socket", "original.test", 443}
	u1, _ := url.Parse("http://redirect.test/socket?token=secret")
	u2, _ := url.Parse("https://redirect.test/socket?token=secret")
	for _, tc := range []struct {
		respURL *url.URL
		want    resolvedTarget
	}{
		{u1, resolvedTarget{"ws://redirect.test/socket?token=REDACTED", "redirect.test", 80}},
		{u2, resolvedTarget{"wss://redirect.test/socket?token=REDACTED", "redirect.test", 443}},
		{nil, current},
	} {
		if got := i.responseTarget(current, tc.respURL, true); got != tc.want {
			t.Errorf("response target = %+v; want %+v", got, tc.want)
		}
	}
}
