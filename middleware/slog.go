package middleware

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/defjs/defgo"
)

type slogOptions struct {
	level, errorLevel                    slog.Level
	sensitiveHeaders, sensitiveQueryKeys []string
	includeHeaders, includeMeta          bool
}

// SlogOption configures operation and HTTP attempt logging.
type SlogOption func(*slogOptions)

func WithSlogLevel(level slog.Level) SlogOption {
	return func(o *slogOptions) { o.level = level }
}
func WithSlogErrorLevel(level slog.Level) SlogOption {
	return func(o *slogOptions) { o.errorLevel = level }
}
func WithSlogSensitiveHeaders(keys ...string) SlogOption {
	keys = slices.Clone(keys)
	return func(o *slogOptions) { o.sensitiveHeaders = append(o.sensitiveHeaders, keys...) }
}
func WithSlogSensitiveQueryKeys(keys ...string) SlogOption {
	keys = slices.Clone(keys)
	return func(o *slogOptions) { o.sensitiveQueryKeys = append(o.sensitiveQueryKeys, keys...) }
}
func WithSlogIncludeHeaders(include bool) SlogOption {
	return func(o *slogOptions) { o.includeHeaders = include }
}
func WithSlogIncludeMeta(include bool) SlogOption {
	return func(o *slogOptions) { o.includeMeta = include }
}
func newSlogOptions(opts []SlogOption) slogOptions {
	o := slogOptions{level: slog.LevelInfo, errorLevel: slog.LevelError, includeHeaders: true, includeMeta: true}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// SlogOperation logs one record after an operation completes.
func SlogOperation(logger *slog.Logger, opts ...SlogOption) defgo.OperationInterceptor {
	if logger == nil {
		logger = slog.Default()
	}
	o := newSlogOptions(opts)
	return func(ctx context.Context, info defgo.OperationInfo, next func(context.Context) error) error {
		start := time.Now()
		err := next(ctx)
		duration := time.Since(start)
		level := o.level
		if err != nil {
			level = o.errorLevel
		}
		if !logger.Enabled(ctx, level) {
			return err
		}
		attrs := []slog.Attr{slog.String("kind", string(info.Kind)), slog.String("path", o.redactURL(info.Path)), slog.Duration("duration", duration)}
		if info.Name != "" {
			attrs = append(attrs, slog.String("operation", info.Name))
		}
		if info.Method != "" {
			attrs = append(attrs, slog.String("method", info.Method))
		}
		if info.CorrelationID != "" {
			attrs = append(attrs, slog.String("correlation_id", info.CorrelationID))
		}
		endpoint := info.Endpoint
		if f, ok := defgo.AsFault(err); ok && f != nil {
			if f.Status > 0 {
				attrs = append(attrs, slog.Int("status", f.Status))
			}
			if f.Attempt > 0 {
				attrs = append(attrs, slog.Int("attempt", f.Attempt))
			}
			if f.Endpoint != "" {
				endpoint = f.Endpoint
			}
			if f.URL != "" {
				attrs = append(attrs, slog.String("url", o.redactURL(f.URL)))
			}
		}
		if endpoint != "" {
			attrs = append(attrs, slog.String("endpoint", o.redactURL(endpoint)))
		}
		if o.includeMeta && len(info.Meta) > 0 {
			attrs = append(attrs, slog.Attr{Key: "meta", Value: o.metaValue(info.Meta, 0)})
		}
		attrs = o.appendError(attrs, err)
		logger.LogAttrs(ctx, level, "defgo.operation", attrs...)
		return err
	}
}

// HTTPTraceInterceptor logs one attempt and a snapshot of its transport phases.
// Connect duration sums completed dials, including overlapping Happy Eyeballs attempts.
func HTTPTraceInterceptor(logger *slog.Logger, opts ...SlogOption) defgo.HTTPInterceptor {
	if logger == nil {
		logger = slog.Default()
	}
	o := newSlogOptions(opts)
	return func(ctx context.Context, req *defgo.HTTPRequest, next defgo.HTTPNext) (*defgo.HTTPResponse, error) {
		start := time.Now()
		trace, snapshot := newSlogTrace()
		resp, err := next(httptrace.WithClientTrace(ctx, trace), req)
		duration := time.Since(start)
		level := o.level
		if err != nil {
			level = o.errorLevel
		}
		if !logger.Enabled(ctx, level) {
			return resp, err
		}
		attrs := []slog.Attr{slog.Duration("duration", duration)}
		if req != nil {
			endpoint := req.BaseEndpoint
			rawURL := ""
			if resp != nil {
				rawURL = resp.URL
				if resp.Endpoint != "" {
					endpoint = resp.Endpoint
				}
			}
			if rawURL == "" {
				rawURL = slogRequestURL(endpoint, req.Path, req.Query)
			}
			attrs = append(attrs, slog.String("method", req.Method), slog.String("path", o.redactURL(req.Path)), slog.Int("attempt", req.Attempt), slog.String("correlation_id", req.CorrelationID), slog.String("endpoint", o.redactURL(endpoint)), slog.String("url", o.redactURL(rawURL)))
			if o.includeHeaders && len(req.Headers) > 0 {
				attrs = append(attrs, o.headerAttrs(req.Headers))
			}
		}
		if resp != nil {
			attrs = append(attrs, slog.Int("status", resp.Status))
		}
		attrs = append(attrs, o.traceAttrs(snapshot()))
		attrs = o.appendError(attrs, err)
		logger.LogAttrs(ctx, level, "defgo.http.attempt", attrs...)
		return resp, err
	}
}

func (o slogOptions) appendError(attrs []slog.Attr, err error) []slog.Attr {
	if err != nil {
		if code := defgo.CodeOf(err); code != "" {
			attrs = append(attrs, slog.String("fault_code", string(code)))
		}
		attrs = append(attrs, slog.String("error", o.redactText(err.Error())))
	}
	return attrs
}

func slogSensitiveKey(key string, extra []string) bool {
	if decoded, err := url.QueryUnescape(key); err == nil {
		key = decoded
	}
	key = strings.ToLower(key)
	switch key {
	case "token", "bearer", "jwt", "key", "apikey", "secret", "password", "passwd", "pwd", "pass", "auth", "authorization", "sig", "signature", "cookie", "set-cookie", "awsaccesskeyid", "x-amz-credential", "x-goog-credential":
		return true
	}
	for _, suffix := range []string{"_token", "-token", "_secret", "-secret", "_key", "-key", "_sig", "-sig", "_signature", "-signature", "_auth", "-auth", "_password", "-password"} {
		if strings.HasSuffix(key, suffix) {
			return true
		}
	}
	return slices.ContainsFunc(extra, func(k string) bool { return strings.EqualFold(key, k) })
}

func (o slogOptions) redactQuery(raw string) string {
	var out strings.Builder
	for len(raw) > 0 {
		end := strings.IndexAny(raw, "&;")
		if end < 0 {
			end = len(raw)
		}
		part := raw[:end]
		key, _, _ := strings.Cut(part, "=")
		if slogSensitiveKey(key, o.sensitiveQueryKeys) {
			out.WriteString(key + "=REDACTED")
		} else {
			out.WriteString(o.redactText(part))
		}
		if end == len(raw) {
			break
		}
		out.WriteByte(raw[end])
		raw = raw[end+1:]
	}
	return out.String()
}

func (o slogOptions) redactURL(raw string) string {
	// Work on the original spelling so malformed escapes cannot bypass redaction.
	var out strings.Builder
	for {
		start := strings.Index(raw, "//")
		if start < 0 {
			out.WriteString(raw)
			break
		}
		out.WriteString(raw[:start+2])
		raw = raw[start+2:]
		end := strings.IndexAny(raw, "/?#")
		if end < 0 {
			end = len(raw)
		}
		authority := raw[:end]
		if _, host, ok := strings.CutLast(authority, "@"); ok {
			authority = "REDACTED:REDACTED@" + host
		}
		out.WriteString(authority)
		raw = raw[end:]
	}
	raw, fragment, hasFragment := strings.Cut(out.String(), "#")
	base, query, hasQuery := strings.Cut(raw, "?")
	if hasQuery {
		base += "?" + o.redactQuery(query)
	}
	if hasFragment {
		base += "#" + fragment
	}
	return base
}

func (o slogOptions) redactText(text string) string {
	var out strings.Builder
	for {
		start := strings.Index(text, "//")
		if start < 0 {
			out.WriteString(text)
			return out.String()
		}
		if start > 0 && text[start-1] == ':' {
			start--
			for start > 0 && strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+.-", rune(text[start-1])) {
				start--
			}
		}
		end := start + strings.Index(text[start:], "//") + 2
		for end < len(text) && !strings.ContainsRune(" \t\r\n\"'<>`", rune(text[end])) {
			end++
		}
		out.WriteString(text[:start])
		out.WriteString(o.redactURL(text[start:end]))
		text = text[end:]
	}
}

func (o slogOptions) headerAttrs(headers http.Header) slog.Attr {
	attrs := make([]slog.Attr, 0, len(headers))
	for key, values := range headers {
		sensitive := slogSensitiveKey(key, o.sensitiveHeaders)
		for _, part := range []string{"key", "token", "secret", "signature", "auth"} {
			sensitive = sensitive || strings.Contains(strings.ToLower(key), part)
		}
		value := "REDACTED"
		if !sensitive {
			value = o.redactText(strings.Join(values, ", "))
		}
		attrs = append(attrs, slog.String(key, value))
	}
	return slog.GroupAttrs("headers", attrs...)
}

func (o slogOptions) metaValue(value any, depth int) slog.Value {
	// shortcut: redact beyond eight levels to bound cycles; raise the bound for deeper metadata.
	if depth >= 8 {
		return slog.StringValue("REDACTED")
	}
	switch v := value.(type) {
	case map[string]any:
		attrs := make([]slog.Attr, 0, len(v))
		for key, item := range v {
			attrs = append(attrs, o.metaAttr(key, item, depth+1))
		}
		return slog.GroupValue(attrs...)
	case []any:
		attrs := make([]slog.Attr, 0, len(v))
		for i, item := range v {
			attrs = append(attrs, slog.Attr{Key: strconv.Itoa(i), Value: o.metaValue(item, depth+1)})
		}
		return slog.GroupValue(attrs...)
	case []string:
		values := slices.Clone(v)
		for i := range values {
			values[i] = o.redactText(values[i])
		}
		return slog.AnyValue(values)
	}
	v := slog.AnyValue(value).Resolve()
	switch v.Kind() {
	case slog.KindString:
		return slog.StringValue(o.redactText(v.String()))
	case slog.KindGroup:
		attrs := make([]slog.Attr, 0, len(v.Group()))
		for _, attr := range v.Group() {
			attrs = append(attrs, o.metaAttr(attr.Key, attr.Value, depth+1))
		}
		return slog.GroupValue(attrs...)
	case slog.KindAny:
		if v.Any() == nil {
			return v
		}
		// Opaque objects may hide credentials in custom formatters; use scalar or group LogValues.
		return slog.StringValue("REDACTED")
	default:
		return v
	}
}
func (o slogOptions) metaAttr(key string, value any, depth int) slog.Attr {
	if slogSensitiveKey(key, o.sensitiveQueryKeys) || slogSensitiveKey(key, o.sensitiveHeaders) {
		return slog.String(key, "REDACTED")
	}
	return slog.Attr{Key: key, Value: o.metaValue(value, depth)}
}

func slogRequestURL(endpoint, path string, query url.Values) string {
	if base, err := defgo.ParseBaseEndpoint(endpoint); err == nil {
		if u, err := defgo.ResolveRequestURL(base, path, query); err == nil {
			return u.String()
		}
	}
	raw := endpoint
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
	return raw
}

type slogPhase struct {
	start    time.Time
	duration time.Duration
	done     bool
	err      error
}

func (p *slogPhase) finish(start time.Time, err error) {
	if !start.IsZero() {
		p.duration += time.Since(start)
		p.done = true
	}
	if err != nil {
		p.err = err
	}
}

type slogTrace struct {
	dns, connect, tls, ttfb slogPhase
	conn                    httptrace.GotConnInfo
	gotConn                 bool
}

func newSlogTrace() (*httptrace.ClientTrace, func() slogTrace) {
	var mu sync.Mutex
	var data slogTrace
	connects := make(map[[2]string]time.Time)
	trace := &httptrace.ClientTrace{
		DNSStart: func(httptrace.DNSStartInfo) { mu.Lock(); defer mu.Unlock(); data.dns.start = time.Now() },
		DNSDone: func(info httptrace.DNSDoneInfo) {
			mu.Lock()
			defer mu.Unlock()
			data.dns.finish(data.dns.start, info.Err)
		},
		ConnectStart: func(network, addr string) {
			mu.Lock()
			defer mu.Unlock()
			connects[[2]string{network, addr}] = time.Now()
		},
		ConnectDone: func(network, addr string, err error) {
			mu.Lock()
			defer mu.Unlock()
			key := [2]string{network, addr}
			data.connect.finish(connects[key], err)
			delete(connects, key)
		},
		TLSHandshakeStart: func() { mu.Lock(); defer mu.Unlock(); data.tls.start = time.Now() },
		GotConn:           func(info httptrace.GotConnInfo) { mu.Lock(); defer mu.Unlock(); data.conn = info; data.gotConn = true },
		WroteHeaders:      func() { mu.Lock(); defer mu.Unlock(); data.ttfb.start = time.Now() },
		GotFirstResponseByte: func() {
			mu.Lock()
			defer mu.Unlock()
			if !data.ttfb.done {
				data.ttfb.finish(data.ttfb.start, nil)
			}
		},
	}
	setSlogTraceDone(&trace.TLSHandshakeDone, func(err error) { mu.Lock(); defer mu.Unlock(); data.tls.finish(data.tls.start, err) })
	return trace, func() slogTrace { mu.Lock(); defer mu.Unlock(); return data }
}

// Infer the unused TLS state type to keep this logger's imports limited to tracing APIs.
func setSlogTraceDone[T any](hook *func(T, error), done func(error)) {
	*hook = func(_ T, err error) { done(err) }
}

func (o slogOptions) traceAttrs(data slogTrace) slog.Attr {
	var attrs []slog.Attr
	for _, phase := range []struct {
		name  string
		value slogPhase
	}{{"dns", data.dns}, {"connect", data.connect}, {"tls", data.tls}, {"ttfb", data.ttfb}} {
		if phase.value.done {
			key := phase.name + "_duration"
			if phase.name == "ttfb" {
				key = "ttfb"
			}
			attrs = append(attrs, slog.Duration(key, phase.value.duration))
		}
		if phase.value.err != nil {
			attrs = append(attrs, slog.String(phase.name+"_error", o.redactText(phase.value.err.Error())))
		}
	}
	if data.gotConn {
		attrs = append(attrs, slog.Bool("conn_reused", data.conn.Reused), slog.Bool("conn_was_idle", data.conn.WasIdle), slog.Duration("conn_idle_time", data.conn.IdleTime))
	}
	return slog.GroupAttrs("trace", attrs...)
}
