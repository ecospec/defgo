package middleware

import (
	"container/list"
	"context"
	"net/http"
	"strings"
	"sync"

	"github.com/defjs/defgo"
)

type idempotencyEntry struct{ id, key string }

func IdempotencyKeyHTTP(headerName string, keyFn ...func(defgo.HTTPRequest) string) defgo.HTTPInterceptor {
	if headerName == "" {
		headerName = "Idempotency-Key"
	}
	var fn func(defgo.HTTPRequest) string
	if len(keyFn) > 0 {
		fn = keyFn[0]
	}
	var mu sync.Mutex
	var lru list.List
	entries := make(map[string]*list.Element)
	getKey := func(req *defgo.HTTPRequest) string {
		if fn == nil {
			return req.CorrelationID
		}
		mu.Lock()
		defer mu.Unlock()
		if e := entries[req.CorrelationID]; e != nil {
			lru.MoveToFront(e)
			return e.Value.(idempotencyEntry).key
		}
		key := fn(*req)
		entries[req.CorrelationID] = lru.PushFront(idempotencyEntry{req.CorrelationID, key})
		if lru.Len() > 4096 {
			e := lru.Back()
			delete(entries, e.Value.(idempotencyEntry).id)
			lru.Remove(e)
		}
		return key
	}
	return func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
		if (!strings.EqualFold(req.Method, "POST") && !strings.EqualFold(req.Method, "PATCH")) || req.Headers.Get(headerName) != "" {
			return next(ctx, req)
		}
		r := req.Clone()
		if r.Headers == nil {
			r.Headers = make(http.Header)
		}
		r.Headers.Set(headerName, getKey(req))
		return next(ctx, r)
	}
}
