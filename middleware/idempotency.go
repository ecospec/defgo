package middleware

import (
	"net/http"
	"strings"
	"uuid"

	"github.com/ecospec/defgo"
)

// IdempotencyKey injects an idempotency header (defaulting to "Idempotency-Key"
// and a UUIDv4 value) when absent. Register it with defgo.WithMiddleware so
// automatic retries reuse the same key across attempts.
func IdempotencyKey(headerName string, keyFn ...func(*http.Request) string) defgo.Middleware {
	if strings.TrimSpace(headerName) == "" {
		headerName = "Idempotency-Key"
	}
	var generate func(*http.Request) string
	if len(keyFn) > 0 && keyFn[0] != nil {
		generate = keyFn[0]
	} else {
		generate = func(*http.Request) string { return uuid.New().String() }
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			method := strings.ToUpper(req.Method)
			if (method != http.MethodPost && method != http.MethodPatch) || (req.Header != nil && req.Header.Get(headerName) != "") {
				return next.RoundTrip(req)
			}
			key := generate(req)
			if key == "" {
				return next.RoundTrip(req)
			}
			r := req.Clone(req.Context())
			if r.Header == nil {
				r.Header = make(http.Header)
			}
			r.Header.Set(headerName, key)
			return next.RoundTrip(r)
		})
	}
}
