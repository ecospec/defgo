package middleware

import (
	"context"
	"encoding/base64"
	"net/http"

	"github.com/defjs/defgo"
)

func BasicAuthHTTP(user, pass string) defgo.HTTPInterceptor {
	value := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	return func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
		r := req.Clone()
		if r.Headers == nil {
			r.Headers = make(http.Header)
		}
		if r.Headers.Get("Authorization") == "" {
			r.Headers.Set("Authorization", value)
		}
		return next(ctx, r)
	}
}
func BasicAuthSSE(user, pass string) defgo.SSEInterceptor {
	value := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	return func(ctx context.Context, req *defgo.SSERequest, next defgo.SSENext) (*defgo.SSEOpenInfo, error) {
		r := req.Clone()
		if r.Headers == nil {
			r.Headers = make(http.Header)
		}
		if r.Headers.Get("Authorization") == "" {
			r.Headers.Set("Authorization", value)
		}
		return next(ctx, r)
	}
}
