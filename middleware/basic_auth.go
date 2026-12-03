package middleware

import (
	"encoding/base64"
	"net/http"

	"github.com/ecospec/defgo"
)

// BasicAuth injects HTTP Basic authentication when no Authorization header is
// already set on the request.
func BasicAuth(user, pass string) defgo.Middleware {
	value := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			r := req.Clone(req.Context())
			if r.Header == nil {
				r.Header = make(http.Header)
			}
			if r.Header.Get("Authorization") == "" {
				r.Header.Set("Authorization", value)
			}
			return next.RoundTrip(r)
		})
	}
}
