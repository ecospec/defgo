package middleware

import (
	"cmp"
	"crypto/tls"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ecospec/defgo"
	"github.com/ecospec/defgo/internal/wire"
)

type (
	slogOptions struct {
		level, errorLevel           slog.Level
		headers, queryKeys          map[string]struct{}
		includeHeaders, includeMeta bool
	}
	SlogOption func(*slogOptions)
)

func WithSlogLevel(level slog.Level) SlogOption { return func(o *slogOptions) { o.level = level } }
func WithSlogErrorLevel(level slog.Level) SlogOption {
	return func(o *slogOptions) { o.errorLevel = level }
}
func WithSlogIncludeHeaders(b bool) SlogOption             { return func(o *slogOptions) { o.includeHeaders = b } }
func WithSlogIncludeMeta(b bool) SlogOption                { return func(o *slogOptions) { o.includeMeta = b } }
func WithSlogSensitiveHeaders(keys ...string) SlogOption   { return lowerKeysOpt(true, keys) }
func WithSlogSensitiveQueryKeys(keys ...string) SlogOption { return lowerKeysOpt(false, keys) }
func lowerKeysOpt(hdr bool, keys []string) SlogOption {
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		set[strings.ToLower(k)] = struct{}{}
	}
	return func(o *slogOptions) {
		dst := &o.queryKeys
		if hdr {
			dst = &o.headers
		}
		if *dst == nil {
			*dst = make(map[string]struct{}, len(set))
		}
		maps.Copy(*dst, set)
	}
}
func Slog(logger *slog.Logger, opts ...SlogOption) defgo.Middleware {
	return makeSlog(logger, opts, false)
}
func HTTPTrace(logger *slog.Logger, opts ...SlogOption) defgo.Middleware {
	return makeSlog(logger, opts, true)
}
func makeSlog(logger *slog.Logger, opts []SlogOption, traceAttempt bool) defgo.Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	o := slogOptions{level: slog.LevelInfo, errorLevel: slog.LevelError, includeHeaders: true, includeMeta: true}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return defgo.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			ctx := req.Context()
			okEnabled := logger.Enabled(ctx, o.level)
			if !okEnabled && !logger.Enabled(ctx, o.errorLevel) {
				return next.RoundTrip(req)
			}
			var (
				start, callReq = time.Now(), req
				trace          *slogTrace
				okCompleted    bool
			)
			if traceAttempt {
				trace = slogTracePool.Get().(*slogTrace)
				defer releaseSlogTrace(trace, &okCompleted)
				ct := trace.baseCT
				callReq = req.Clone(httptrace.WithClientTrace(ctx, &ct))
			}
			resp, err := next.RoundTrip(callReq)
			if err == nil && ctx.Err() == nil {
				okCompleted = true
			}
			dur, level, enabled := time.Since(start), o.level, okEnabled
			if err != nil {
				level, enabled = o.errorLevel, (o.level == o.errorLevel && okEnabled) || logger.Enabled(ctx, o.errorLevel)
			}
			if !enabled {
				return resp, err
			}
			info, _ := wire.PeekCallInfo(ctx)
			path := info.Path
			if path == "" && req.URL != nil {
				path = req.URL.Path
			}
			status, attempt, endpoint, msg, method, kind, op, rawURL := 0, info.Attempt, info.Endpoint, "defgo.http.attempt", req.Method, "", "", ""
			var urlObj *url.URL
			if resp != nil {
				if status = resp.StatusCode; resp.Request != nil && resp.Request.URL != nil {
					urlObj = resp.Request.URL
				}
			}
			if traceAttempt {
				if urlObj == nil {
					urlObj = req.URL
				}
			} else {
				msg, method, kind = "defgo.operation", cmp.Or(info.Method, req.Method), info.Kind
				if op, _ = info.Meta["name"].(string); op == "" {
					op, _ = info.Meta["operationId"].(string)
				}
				if he, ok := errors.AsType[*defgo.HTTPError](err); ok {
					status, attempt, endpoint, rawURL = cmp.Or(he.StatusCode, status), cmp.Or(he.Attempt, attempt), cmp.Or(he.Endpoint, endpoint), he.URL
				}
			}
			if rawURL == "" && urlObj != nil {
				rawURL = wire.RedactNetURL(urlObj, o.queryKeys)
			} else {
				rawURL = wire.RedactURL(rawURL, o.queryKeys)
			}
			var buf [12]slog.Attr
			attrs := append(buf[:0], slog.Duration("duration", dur), slog.String("path", wire.RedactURL(path, o.queryKeys)))
			for _, kv := range [6][2]string{{"kind", kind}, {"operation", op}, {"method", method}, {"correlation_id", info.CorrelationID}, {"endpoint", wire.RedactURL(endpoint, o.queryKeys)}, {"url", rawURL}} {
				if kv[1] != "" {
					attrs = append(attrs, slog.String(kv[0], kv[1]))
				}
			}
			if status > 0 {
				attrs = append(attrs, slog.Int("status", status))
			}
			if attempt > 0 {
				attrs = append(attrs, slog.Int("attempt", attempt))
			}
			if traceAttempt {
				if o.includeHeaders && len(req.Header) > 0 {
					attrs = append(attrs, o.headerAttrs(req.Header))
				}
				attrs = append(attrs, o.traceAttrs(trace))
			} else if o.includeMeta && len(info.Meta) > 0 {
				attrs = append(attrs, slog.Attr{Key: "meta", Value: o.metaValue(info.Meta, 0)})
			}
			if err != nil {
				attrs = append(attrs, slog.String("error", wire.RedactText(err.Error(), o.queryKeys)))
			}
			logger.LogAttrs(ctx, level, msg, attrs...)
			return resp, err
		})
	}
}

func (o slogOptions) headerAttrs(headers http.Header) slog.Attr {
	attrs := make([]slog.Attr, 0, len(headers))
	for key, values := range headers {
		low, val := strings.ToLower(key), "REDACTED"
		if !wire.SensitiveKey(key, o.headers, nil) && !strings.Contains(low, "key") && !strings.Contains(low, "token") &&
			!strings.Contains(low, "secret") && !strings.Contains(low, "signature") && !strings.Contains(low, "auth") {
			val = wire.RedactText(strings.Join(values, ", "), o.queryKeys)
		}
		attrs = append(attrs, slog.String(key, val))
	}
	return slog.GroupAttrs("headers", attrs...)
}
func (o slogOptions) metaValue(value any, depth int) slog.Value {
	if depth >= 8 {
		return slog.StringValue("REDACTED")
	}
	switch v := value.(type) {
	case string:
		return slog.StringValue(wire.RedactText(v, o.queryKeys))
	case map[string]any:
		attrs := make([]slog.Attr, 0, len(v))
		for k, item := range v {
			attrs = append(attrs, o.metaAttr(k, item, depth+1))
		}
		return slog.GroupValue(attrs...)
	case []any:
		attrs := make([]slog.Attr, 0, len(v))
		for i, item := range v {
			attrs = append(attrs, slog.Attr{Key: strconv.Itoa(i), Value: o.metaValue(item, depth+1)})
		}
		return slog.GroupValue(attrs...)
	case []string:
		vals := slices.Clone(v)
		for i := range vals {
			vals[i] = wire.RedactText(vals[i], o.queryKeys)
		}
		return slog.AnyValue(vals)
	}
	switch v := slog.AnyValue(value).Resolve(); v.Kind() {
	case slog.KindString:
		return slog.StringValue(wire.RedactText(v.String(), o.queryKeys))
	case slog.KindGroup:
		attrs := make([]slog.Attr, 0, len(v.Group()))
		for _, a := range v.Group() {
			attrs = append(attrs, o.metaAttr(a.Key, a.Value, depth+1))
		}
		return slog.GroupValue(attrs...)
	case slog.KindAny:
		if v.Any() != nil {
			return slog.StringValue("REDACTED")
		}
		return v
	default:
		return v
	}
}
func (o slogOptions) metaAttr(key string, value any, depth int) slog.Attr {
	if wire.SensitiveKey(key, o.headers, o.queryKeys) {
		return slog.String(key, "REDACTED")
	}
	return slog.Attr{Key: key, Value: o.metaValue(value, depth)}
}

type (
	slogPhase struct {
		start    time.Time
		duration time.Duration
		done     bool
		err      error
	}
	slogTrace struct {
		mu       sync.Mutex
		retired  bool
		phases   [4]slogPhase
		conn     httptrace.GotConnInfo
		gotConn  bool
		connects map[[2]string]time.Time
		baseCT   httptrace.ClientTrace
	}
)

var slogTracePool = sync.Pool{
	New: func() any {
		t := &slogTrace{connects: make(map[[2]string]time.Time, 2)}
		t.baseCT = httptrace.ClientTrace{
			DNSStart:             func(httptrace.DNSStartInfo) { t.begin(0) },
			DNSDone:              func(i httptrace.DNSDoneInfo) { t.end(0, i.Err) },
			ConnectStart:         t.connectStart,
			ConnectDone:          t.connectDone,
			TLSHandshakeStart:    func() { t.begin(2) },
			TLSHandshakeDone:     func(_ tls.ConnectionState, err error) { t.end(2, err) },
			GotConn:              func(i httptrace.GotConnInfo) { t.onGotConn(i) },
			WroteHeaders:         func() { t.begin(3) },
			GotFirstResponseByte: t.gotFirstByte,
		}
		return t
	},
}

func (t *slogTrace) onGotConn(i httptrace.GotConnInfo) {
	t.mu.Lock()
	if !t.retired {
		t.conn, t.gotConn = i, true
	}
	t.mu.Unlock()
}

func (t *slogTrace) finish(i int, start time.Time, err error) {
	if p := &t.phases[i]; !start.IsZero() {
		p.duration, p.done = p.duration+time.Since(start), true
	}
	if err != nil {
		t.phases[i].err = err
	}
}
func (t *slogTrace) begin(i int) {
	t.mu.Lock()
	if !t.retired {
		t.phases[i].start = time.Now()
	}
	t.mu.Unlock()
}
func (t *slogTrace) end(i int, err error) {
	t.mu.Lock()
	if !t.retired {
		t.finish(i, t.phases[i].start, err)
	}
	t.mu.Unlock()
}
func (t *slogTrace) connectStart(n, a string) {
	t.mu.Lock()
	if !t.retired {
		t.connects[[2]string{n, a}] = time.Now()
	}
	t.mu.Unlock()
}
func (t *slogTrace) connectDone(n, a string, err error) {
	t.mu.Lock()
	if !t.retired {
		k := [2]string{n, a}
		t.finish(1, t.connects[k], err)
		delete(t.connects, k)
	}
	t.mu.Unlock()
}
func (t *slogTrace) gotFirstByte() {
	t.mu.Lock()
	if !t.retired && !t.phases[3].done {
		t.finish(3, t.phases[3].start, nil)
	}
	t.mu.Unlock()
}
func (t *slogTrace) pendingLocked() bool {
	return len(t.connects) > 0 || slices.ContainsFunc(t.phases[:], func(p slogPhase) bool { return !p.start.IsZero() && !p.done })
}
func releaseSlogTrace(t *slogTrace, okCompleted *bool) {
	t.mu.Lock()
	if !*okCompleted || t.retired || t.pendingLocked() {
		t.retired = true
		t.mu.Unlock()
		return
	}
	t.phases, t.conn, t.gotConn = [4]slogPhase{}, httptrace.GotConnInfo{}, false
	clear(t.connects)
	t.mu.Unlock()
	slogTracePool.Put(t)
}
func (o slogOptions) traceAttrs(t *slogTrace) slog.Attr {
	t.mu.Lock()
	phases, conn, gotConn := t.phases, t.conn, t.gotConn
	t.mu.Unlock()
	var (
		durKeys = [4]string{"dns_duration", "connect_duration", "tls_duration", "ttfb"}
		errKeys = [4]string{"dns_error", "connect_error", "tls_error", "ttfb_error"}
		buf     [12]slog.Attr
		attrs   = buf[:0]
	)
	for i, p := range phases {
		if p.done {
			attrs = append(attrs, slog.Duration(durKeys[i], p.duration))
		}
		if p.err != nil {
			attrs = append(attrs, slog.String(errKeys[i], wire.RedactText(p.err.Error(), o.queryKeys)))
		}
	}
	if gotConn {
		attrs = append(attrs, slog.Bool("conn_reused", conn.Reused), slog.Bool("conn_was_idle", conn.WasIdle), slog.Duration("conn_idle_time", conn.IdleTime))
	}
	return slog.GroupAttrs("trace", attrs...)
}
