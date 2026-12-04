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

type slogOptions struct {
	level, errorLevel           slog.Level
	headers, queryKeys          map[string]struct{}
	includeHeaders, includeMeta bool
}
type SlogOption func(*slogOptions)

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
			start, callReq := time.Now(), req
			var trace *slogTrace
			okCompleted := false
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
				level = o.errorLevel
				enabled = (o.level == o.errorLevel && okEnabled) || logger.Enabled(ctx, o.errorLevel)
			}
			if !enabled {
				return resp, err
			}
			info, _ := wire.PeekCallInfo(ctx)
			path := info.Path
			if path == "" && req.URL != nil {
				path = req.URL.Path
			}
			status, attempt, endpoint, rawURL, msg, method, kind, op := 0, info.Attempt, info.Endpoint, "", "defgo.http.attempt", req.Method, "", ""
			if resp != nil {
				status = resp.StatusCode
				if resp.Request != nil && resp.Request.URL != nil {
					rawURL = resp.Request.URL.String()
				}
			}
			if traceAttempt {
				if rawURL == "" && req.URL != nil {
					rawURL = req.URL.String()
				}
			} else {
				msg, method, kind = "defgo.operation", cmp.Or(info.Method, req.Method), info.Kind
				if op, _ = info.Meta["name"].(string); op == "" {
					op, _ = info.Meta["operationId"].(string)
				}
				if he, ok := errors.AsType[*defgo.HTTPError](err); ok {
					status, attempt, endpoint, rawURL = cmp.Or(he.StatusCode, status), cmp.Or(he.Attempt, attempt), cmp.Or(he.Endpoint, endpoint), cmp.Or(he.URL, rawURL)
				}
			}
			var buf [12]slog.Attr
			attrs := append(buf[:0], slog.Duration("duration", dur), slog.String("path", o.redactURL(path)))
			for _, kv := range [6][2]string{{"kind", kind}, {"operation", op}, {"method", method}, {"correlation_id", info.CorrelationID}, {"endpoint", o.redactURL(endpoint)}, {"url", o.redactURL(rawURL)}} {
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
				attrs = append(attrs, slog.String("error", o.redactText(err.Error())))
			}
			logger.LogAttrs(ctx, level, msg, attrs...)
			return resp, err
		})
	}
}

var sensitiveKeys = map[string]bool{
	"token": true, "bearer": true, "jwt": true, "key": true, "apikey": true, "secret": true,
	"password": true, "passwd": true, "pwd": true, "pass": true, "auth": true, "authorization": true,
	"sig": true, "signature": true, "cookie": true, "set-cookie": true, "credential": true,
	"credentials": true, "awsaccesskeyid": true, "x-amz-credential": true, "x-goog-credential": true,
}

func slogTokenMatches(tok string, a, b map[string]struct{}) bool {
	if sensitiveKeys[tok] {
		return true
	}
	_, inA := a[tok]
	_, inB := b[tok]
	return inA || inB
}

func matchFoldToken(s string, a, b map[string]struct{}) bool {
	if len(s) <= 64 {
		var buf [64]byte
		hasUpper := false
		for i := 0; i < len(s); i++ {
			c := s[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
				hasUpper = true
			}
			buf[i] = c
		}
		if hasUpper {
			return slogTokenMatches(string(buf[:len(s)]), a, b)
		}
		return slogTokenMatches(s, a, b)
	}
	return slogTokenMatches(strings.ToLower(s), a, b)
}

func slogSensitiveKey(key string, a, b map[string]struct{}) bool {
	if strings.ContainsAny(key, "%+") {
		if decoded, err := url.QueryUnescape(key); err == nil {
			key = decoded
		}
	}
	if matchFoldToken(key, a, b) {
		return true
	}
	start, segStart := -1, -1
	for i := 0; i <= len(key); i++ {
		split, segSplit := i == len(key), i == len(key)
		if !split {
			c := key[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
				split = true
				segSplit = c != '-' && c != '_' && c != '.'
			} else if start >= 0 && i > start && (key[i-1] >= 'a' && key[i-1] <= 'z' || key[i-1] >= '0' && key[i-1] <= '9') && c >= 'A' && c <= 'Z' {
				if matchFoldToken(key[start:i], a, b) {
					return true
				}
				start = i
				continue
			} else {
				if start < 0 {
					start = i
				}
				if segStart < 0 {
					segStart = i
				}
				continue
			}
		}
		if segSplit && segStart >= 0 {
			if matchFoldToken(key[segStart:i], a, b) {
				return true
			}
			segStart = -1
		}
		if split && start >= 0 {
			if matchFoldToken(key[start:i], a, b) {
				return true
			}
			start = -1
		}
	}
	return false
}
func appendSpan(b []byte, s string, flushed, start, end int, repA, repB string) ([]byte, int) {
	b = append(b, s[flushed:start]...)
	b = append(b, repA...)
	b = append(b, repB...)
	return b, end
}
func (o slogOptions) redactURL(raw string) string {
	if !strings.ContainsAny(raw, "?#") && (strings.IndexByte(raw, '@') < 0 || !strings.Contains(raw, "//")) {
		return raw
	}
	qIdx, fIdx := strings.IndexByte(raw, '?'), strings.IndexByte(raw, '#')
	if fIdx >= 0 && qIdx > fIdx {
		qIdx = -1
	}
	headEnd := len(raw)
	if qIdx >= 0 {
		headEnd = qIdx
	} else if fIdx >= 0 {
		headEnd = fIdx
	}
	head := raw[:headEnd]
	var stack [256]byte
	b := stack[:0]
	flushed := 0
	if strings.IndexByte(head, '@') >= 0 {
		for off := 0; off < len(head); {
			rel := strings.Index(head[off:], "//")
			if rel < 0 {
				break
			}
			authStart, end := off+rel+2, len(head)
			if i := strings.IndexByte(head[authStart:], '/'); i >= 0 {
				end = authStart + i
			}
			if _, host, ok := strings.CutLast(head[authStart:end], "@"); ok {
				b, flushed = appendSpan(b, raw, flushed, authStart, end, "REDACTED:REDACTED@", host)
			}
			off = end
		}
	}
	var spans [2][2]int
	nSpans := 0
	if qIdx >= 0 {
		qEnd := len(raw)
		if fIdx >= 0 {
			qEnd = fIdx
		}
		spans[nSpans] = [2]int{qIdx + 1, qEnd}
		nSpans++
	}
	hasFragKV := false
	if fIdx >= 0 && strings.Contains(raw[fIdx+1:], "=") {
		spans[nSpans] = [2]int{fIdx + 1, len(raw)}
		nSpans++
		hasFragKV = true
	}
	for _, sp := range spans[:nSpans] {
		for i := sp[0]; i < sp[1]; {
			segEnd := sp[1]
			if sep := strings.IndexAny(raw[i:sp[1]], "&;"); sep >= 0 {
				segEnd = i + sep
			}
			part := raw[i:segEnd]
			if key, val, hasEq := strings.Cut(part, "="); slogSensitiveKey(key, o.queryKeys, nil) {
				b, flushed = appendSpan(b, raw, flushed, i, segEnd, key, "=REDACTED")
			} else if hasEq && val != "" {
				if rep := o.redactParamValue(val); rep != val {
					b, flushed = appendSpan(b, raw, flushed, i+len(key)+1, segEnd, rep, "")
				}
			}
			i = segEnd + 1
		}
	}
	if fIdx >= 0 && !hasFragKV {
		frag := raw[fIdx+1:]
		if rep := o.redactText(frag); rep != frag {
			b, flushed = appendSpan(b, raw, flushed, fIdx+1, len(raw), rep, "")
		}
	}
	if flushed == 0 {
		return raw
	}
	b = append(b, raw[flushed:]...)
	return string(b)
}
func isSchemeChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '+' || c == '.' || c == '-'
}
func (o slogOptions) redactParamValue(val string) string {
	if rep := o.redactText(val); rep != val {
		return rep
	}
	if strings.Contains(val, "%") {
		if unesc, err := url.QueryUnescape(val); err == nil && unesc != val {
			if rep := o.redactText(unesc); rep != unesc {
				return url.QueryEscape(rep)
			}
		}
	}
	return val
}

func (o slogOptions) redactBareQueries(text string) string {
	if !strings.ContainsAny(text, "?#") || strings.IndexByte(text, '=') < 0 {
		return text
	}
	var stack [256]byte
	b := stack[:0]
	flushed, off := 0, 0
	for off < len(text) {
		rel := strings.IndexAny(text[off:], "?#")
		if rel < 0 {
			break
		}
		qStart := off + rel
		end := len(text)
		if i := strings.IndexAny(text[qStart+1:], " \t\r\n\"'<>`"); i >= 0 {
			end = qStart + 1 + i
		}
		seg := text[qStart:end]
		if strings.Contains(seg, "=") {
			if rep := o.redactURL(seg); rep != seg {
				b, flushed = appendSpan(b, text, flushed, qStart, end, rep, "")
			}
		}
		off = end
	}
	if flushed == 0 {
		return text
	}
	b = append(b, text[flushed:]...)
	return string(b)
}

func (o slogOptions) redactText(text string) string {
	if strings.Contains(text, "//") && strings.ContainsAny(text, "@?#") {
		var stack [256]byte
		b := stack[:0]
		flushed, off := 0, 0
		for {
			rel := strings.Index(text[off:], "//")
			if rel < 0 {
				break
			}
			start, end := off+rel, len(text)
			if start > off && text[start-1] == ':' {
				for start--; start > off && isSchemeChar(text[start-1]); start-- {
				}
			}
			if i := strings.IndexAny(text[off+rel+2:], " \t\r\n\"'<>`"); i >= 0 {
				end = off + rel + 2 + i
			}
			if start == 0 && end == len(text) {
				return o.redactURL(text)
			}
			if rep := o.redactURL(text[start:end]); rep != text[start:end] {
				b, flushed = appendSpan(b, text, flushed, start, end, rep, "")
			}
			off = end
		}
		if flushed > 0 {
			b = append(b, text[flushed:]...)
			return o.redactBareQueries(string(b))
		}
	}
	return o.redactBareQueries(text)
}
func (o slogOptions) headerAttrs(headers http.Header) slog.Attr {
	attrs := make([]slog.Attr, 0, len(headers))
	for key, values := range headers {
		low, val := strings.ToLower(key), "REDACTED"
		if !slogSensitiveKey(key, o.headers, nil) && !strings.Contains(low, "key") && !strings.Contains(low, "token") &&
			!strings.Contains(low, "secret") && !strings.Contains(low, "signature") && !strings.Contains(low, "auth") {
			val = o.redactText(strings.Join(values, ", "))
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
		return slog.StringValue(o.redactText(v))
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
			vals[i] = o.redactText(vals[i])
		}
		return slog.AnyValue(vals)
	}
	v := slog.AnyValue(value).Resolve()
	switch v.Kind() {
	case slog.KindString:
		return slog.StringValue(o.redactText(v.String()))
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
	}
	return v
}
func (o slogOptions) metaAttr(key string, value any, depth int) slog.Attr {
	if slogSensitiveKey(key, o.headers, o.queryKeys) {
		return slog.String(key, "REDACTED")
	}
	return slog.Attr{Key: key, Value: o.metaValue(value, depth)}
}

type slogPhase struct {
	start    time.Time
	duration time.Duration
	done     bool
	err      error
}
type slogTrace struct {
	mu       sync.Mutex
	retired  bool
	phases   [4]slogPhase
	conn     httptrace.GotConnInfo
	gotConn  bool
	connects map[[2]string]time.Time
	baseCT   httptrace.ClientTrace
}

var slogTracePool = sync.Pool{
	New: func() any {
		t := &slogTrace{connects: make(map[[2]string]time.Time, 2)}
		t.baseCT = httptrace.ClientTrace{
			DNSStart:             t.dnsStart,
			DNSDone:              t.dnsDone,
			ConnectStart:         t.connectStart,
			ConnectDone:          t.connectDone,
			TLSHandshakeStart:    t.tlsStart,
			TLSHandshakeDone:     t.tlsDone,
			GotConn:              t.onGotConn,
			WroteHeaders:         t.wroteHeaders,
			GotFirstResponseByte: t.gotFirstByte,
		}
		return t
	},
}

func (t *slogTrace) finish(i int, start time.Time, err error) {
	if p := &t.phases[i]; !start.IsZero() {
		p.duration += time.Since(start)
		p.done = true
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
func (t *slogTrace) dnsStart(httptrace.DNSStartInfo) { t.begin(0) }
func (t *slogTrace) dnsDone(i httptrace.DNSDoneInfo) { t.end(0, i.Err) }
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
func (t *slogTrace) tlsStart()                                { t.begin(2) }
func (t *slogTrace) tlsDone(_ tls.ConnectionState, err error) { t.end(2, err) }
func (t *slogTrace) onGotConn(i httptrace.GotConnInfo) {
	t.mu.Lock()
	if !t.retired {
		t.conn, t.gotConn = i, true
	}
	t.mu.Unlock()
}
func (t *slogTrace) wroteHeaders() { t.begin(3) }
func (t *slogTrace) gotFirstByte() {
	t.mu.Lock()
	if !t.retired && !t.phases[3].done {
		t.finish(3, t.phases[3].start, nil)
	}
	t.mu.Unlock()
}
func (t *slogTrace) pendingLocked() bool {
	if len(t.connects) > 0 {
		return true
	}
	for _, p := range t.phases {
		if !p.start.IsZero() && !p.done {
			return true
		}
	}
	return false
}
func releaseSlogTrace(t *slogTrace, okCompleted *bool) {
	t.mu.Lock()
	if !*okCompleted || t.retired || t.pendingLocked() {
		t.retired = true
		t.mu.Unlock()
		return
	}
	t.phases = [4]slogPhase{}
	t.conn = httptrace.GotConnInfo{}
	t.gotConn = false
	clear(t.connects)
	t.mu.Unlock()
	slogTracePool.Put(t)
}
func (o slogOptions) traceAttrs(t *slogTrace) slog.Attr {
	t.mu.Lock()
	phases, conn, gotConn := t.phases, t.conn, t.gotConn
	t.mu.Unlock()
	durKeys, errKeys := [4]string{"dns_duration", "connect_duration", "tls_duration", "ttfb"}, [4]string{"dns_error", "connect_error", "tls_error", "ttfb_error"}
	var buf [12]slog.Attr
	attrs := buf[:0]
	for i, p := range phases {
		if p.done {
			attrs = append(attrs, slog.Duration(durKeys[i], p.duration))
		}
		if p.err != nil {
			attrs = append(attrs, slog.String(errKeys[i], o.redactText(p.err.Error())))
		}
	}
	if gotConn {
		attrs = append(attrs, slog.Bool("conn_reused", conn.Reused), slog.Bool("conn_was_idle", conn.WasIdle), slog.Duration("conn_idle_time", conn.IdleTime))
	}
	return slog.GroupAttrs("trace", attrs...)
}
