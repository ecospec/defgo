package oteldefgo

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/defjs/defgo"
)

const RedactedValue = "REDACTED"

func sensitiveKey(key string, extra []string) bool {
	decoded, err := url.QueryUnescape(key)
	if err == nil {
		key = decoded
	}
	key = strings.ToLower(key)
	switch key {
	case "token", "access_token", "refresh_token", "id_token", "auth_token", "bearer", "jwt", "key", "api_key", "apikey", "api-key", "access_key", "secret_key", "private_key", "secret", "client_secret", "app_secret", "password", "passwd", "pwd", "pass", "auth", "authorization", "sig", "signature", "awsaccesskeyid", "x-amz-signature", "x-amz-credential", "x-amz-security-token", "x-goog-signature", "x-goog-credential":
		return true
	}
	for _, suffix := range []string{"_token", "-token", "_secret", "-secret", "_key", "-key", "_sig", "-sig", "_signature", "-signature"} {
		if strings.HasSuffix(key, suffix) {
			return true
		}
	}
	for _, k := range extra {
		if strings.EqualFold(key, k) {
			return true
		}
	}
	return false
}

func redactQuery(raw string, extra []string) string {
	// Keep separators and spelling intact, even for malformed queries.
	var out strings.Builder
	for len(raw) > 0 {
		end := strings.IndexAny(raw, "&;")
		if end < 0 {
			end = len(raw)
		}
		part := raw[:end]
		key, _, _ := strings.Cut(part, "=")
		if sensitiveKey(key, extra) {
			out.WriteString(key + "=" + RedactedValue)
		} else {
			out.WriteString(part)
		}
		if end == len(raw) {
			break
		}
		out.WriteByte(raw[end])
		raw = raw[end+1:]
	}
	return out.String()
}

// RedactURL removes authority credentials and sensitive query values without
// reordering or re-encoding the query. Metadata and path segments are caller-owned.
func RedactURL(rawURL string, extraSensitiveKeys ...string) string {
	if u, err := url.Parse(rawURL); err == nil {
		if u.User != nil {
			u.User = url.UserPassword(RedactedValue, RedactedValue)
		}
		u.RawQuery = redactQuery(u.RawQuery, extraSensitiveKeys)
		return u.String()
	}
	raw, fragment, hasFragment := strings.Cut(rawURL, "#")
	base, query, hasQuery := strings.Cut(raw, "?")
	start := 0
	if _, authority, ok := strings.Cut(base, "://"); ok {
		start = len(base) - len(authority)
	} else if strings.HasPrefix(base, "//") {
		start = 2
	}
	end := len(base)
	if slash := strings.IndexByte(base[start:], '/'); slash >= 0 {
		end = start + slash
	}
	if _, host, ok := strings.CutLast(base[start:end], "@"); ok {
		base = base[:start] + RedactedValue + ":" + RedactedValue + "@" + host + base[end:]
	}
	if hasQuery {
		base += "?" + redactQuery(query, extraSensitiveKeys)
	}
	if hasFragment {
		base += "#" + fragment
	}
	return base
}

type resolvedTarget struct {
	urlFull, serverAddress string
	serverPort             int
}

func targetFromURL(u *url.URL, extra []string) resolvedTarget {
	port, _ := strconv.Atoi(u.Port())
	if port == 0 {
		switch strings.ToLower(u.Scheme) {
		case "http", "ws":
			port = 80
		case "https", "wss":
			port = 443
		}
	}
	return resolvedTarget{RedactURL(u.String(), extra...), u.Hostname(), port}
}

func resolveTargetURL(baseEndpoint, path string, query url.Values, websocket bool, extraSensitiveKeys []string) resolvedTarget {
	if base, err := defgo.ParseBaseEndpoint(baseEndpoint); err == nil {
		resolve := defgo.ResolveRequestURL
		if websocket {
			resolve = defgo.ResolveWSURL
		}
		if u, err := resolve(base, path, query); err == nil {
			return targetFromURL(u, extraSensitiveKeys)
		}
	}
	if u, err := url.Parse(baseEndpoint); err == nil {
		if path != "" {
			u = u.JoinPath(path)
		}
		if len(query) > 0 {
			if u.RawQuery != "" {
				u.RawQuery += "&"
			}
			u.RawQuery += query.Encode()
		}
		if websocket {
			switch strings.ToLower(u.Scheme) {
			case "http":
				u.Scheme = "ws"
			case "https":
				u.Scheme = "wss"
			}
		}
		return targetFromURL(u, extraSensitiveKeys)
	}
	raw := baseEndpoint
	if path != "" {
		raw = strings.TrimSuffix(raw, "/") + "/" + strings.TrimPrefix(path, "/")
	}
	if len(query) > 0 {
		sep := "?"
		if strings.Contains(raw, "?") {
			sep = "&"
		}
		raw += sep + query.Encode()
	}
	return resolvedTarget{urlFull: RedactURL(raw, extraSensitiveKeys...)}
}

func (i *instrumentation) responseTarget(current resolvedTarget, rawURL, endpoint, path string, query url.Values, websocket bool) resolvedTarget {
	if rawURL != "" {
		if u, err := url.Parse(rawURL); err == nil && u.Hostname() != "" {
			if websocket {
				switch u.Scheme {
				case "http":
					u.Scheme = "ws"
				case "https":
					u.Scheme = "wss"
				}
			}
			return targetFromURL(u, i.sensitiveQueryKeys)
		}
	}
	if endpoint != "" {
		return resolveTargetURL(endpoint, path, query, websocket, i.sensitiveQueryKeys)
	}
	return current
}
