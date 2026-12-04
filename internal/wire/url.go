package wire

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	pathpkg "path"
	"slices"
	"strings"
	"unicode"
)

type (
	PathTemplate struct {
		raw, trimmed         string
		fastStatic, fastSegs bool
		segments             []pathSegment
		params               []string
	}
	pathSegment struct {
		text  string
		param bool
	}
)

func badBytes(s string, extra bool) bool {
	for i := range len(s) {
		if c := s[i]; c <= 0x1f || c == 0x7f || (extra && (c == '\\' || c == '?' || c == '#')) {
			return true
		}
	}
	return false
}
func hasControl(s string) bool { return badBytes(s, false) }

func hasTraversal(path string) bool {
	if !strings.ContainsAny(path, ".%") {
		return false
	}
	for seg := range strings.SplitSeq(path, "/") {
		if dec, err := url.PathUnescape(seg); err == nil {
			for part := range strings.SplitSeq(dec, "/") {
				if part == ".." || (part == "." && seg != ".") {
					return true
				}
			}
		}
	}
	return false
}

func badPath(p string) bool {
	dotPct := false
	for i := range len(p) {
		c := p[i]
		if c <= 0x1f || c == 0x7f || c == '\\' || c == '?' || c == '#' ||
			(c == '/' && i > 0 && (p[i-1] == '/' || (i >= 2 && p[i-1] == '/' && p[i-2] == ':'))) ||
			(c == ':' && i+2 < len(p) && p[i+1] == '/' && p[i+2] == '/') {
			return true
		}
		dotPct = dotPct || c == '.' || c == '%'
	}
	return dotPct && hasTraversal(p)
}

func IsFastRelPath(rel string) bool {
	segStart := 0
	for i := 0; i <= len(rel); i++ {
		if i < len(rel) {
			c := rel[i]
			if c <= 0x1f || c == 0x7f || c == '%' || c == ':' || c == '?' || c == '#' || c == '\\' {
				return false
			}
			if c != '/' {
				continue
			}
			if i > 0 && rel[i-1] == '/' {
				return false
			}
		}
		if seg := rel[segStart:i]; seg == "." || seg == ".." || (len(seg) > 0 && (seg[0] <= ' ' || seg[0] >= 0x80 || seg[len(seg)-1] <= ' ' || seg[len(seg)-1] >= 0x80) && strings.TrimSpace(seg) != seg) {
			return false
		}
		segStart = i + 1
	}
	return true
}

func CompilePathTemplate(pattern string) (*PathTemplate, error) {
	if badPath(pattern) {
		return nil, errors.New("defgo: invalid request path")
	}
	pt, cleanSegs := &PathTemplate{raw: pattern}, strings.TrimSpace(pattern) == pattern
	for seg := range strings.SplitSeq(pattern, "/") {
		name, param := strings.CutPrefix(seg, ":")
		if strings.ContainsAny(seg, "{}") {
			if !strings.HasPrefix(seg, "{") || !strings.HasSuffix(seg, "}") {
				return nil, errors.New("defgo: invalid path parameter syntax")
			}
			name, param = seg[1:len(seg)-1], true
		}
		if param {
			if name == "" || name == "." || name == ".." || strings.ContainsAny(name, ":{}") || strings.ContainsFunc(name, unicode.IsSpace) {
				return nil, errors.New("defgo: invalid path parameter name")
			}
			pt.params, seg = append(pt.params, name), name
		} else {
			cleanSegs = cleanSegs && IsFastRelPath(seg)
		}
		pt.segments = append(pt.segments, pathSegment{text: seg, param: param})
	}
	pt.trimmed, pt.fastSegs = strings.TrimPrefix(strings.TrimSpace(pattern), "/"), cleanSegs
	pt.fastStatic = len(pt.params) == 0 && IsFastRelPath(pt.trimmed)
	return pt, nil
}

func (pt *PathTemplate) Params() []string {
	if pt == nil {
		return nil
	}
	return slices.Clone(pt.params)
}
func (pt *PathTemplate) FastStatic() (raw, trimmed string, ok bool) {
	if pt == nil || !pt.fastStatic {
		return "", "", false
	}
	return pt.raw, pt.trimmed, true
}
func (pt *PathTemplate) Expand(params map[string]string) (string, error) {
	if pt == nil {
		return "", errors.New("defgo: nil path template")
	}
	if len(pt.params) == 0 {
		return pt.raw, nil
	}
	var b strings.Builder
	b.Grow(len(pt.raw) + 8*len(pt.params))
	for i, seg := range pt.segments {
		if i > 0 {
			b.WriteByte('/')
		}
		if !seg.param {
			b.WriteString(seg.text)
			continue
		}
		v := params[seg.text]
		if v == "" || v == "." || v == ".." || hasControl(v) {
			return "", errors.New("defgo: invalid or missing path parameter: " + seg.text)
		}
		b.WriteString(url.PathEscape(v))
	}
	return b.String(), nil
}

func cleanDirPath(p string) string {
	return strings.TrimSuffix(pathpkg.Clean("/"+strings.TrimPrefix(p, "/")), "/") + "/"
}

func validateBaseURL(u *url.URL, ws, norm bool) (string, bool, error) {
	if u == nil || u.Host == "" || u.User != nil || (strings.ContainsAny(u.Host, ":[]") && u.Hostname() == "") {
		return "", false, errors.New("defgo: invalid base endpoint")
	}
	s := u.Scheme
	if norm {
		s = strings.ToLower(s)
	}
	if ws && (s == "http" || s == "https") {
		s = "ws" + s[4:]
	} else if s != "http" && s != "https" && !((s == "ws" || s == "wss") && (ws || norm)) {
		return "", false, errors.New("defgo: unsupported scheme")
	}
	fastBase := u.Opaque == "" && u.RawPath == "" && IsFastRelPath(u.Path)
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" ||
		badBytes(u.Host, true) || (!fastBase && (badBytes(u.Path, true) || badBytes(u.RawPath, true) || hasTraversal(u.Path) ||
		((strings.Contains(u.Path, "%") || u.RawPath != "") && hasTraversal(u.EscapedPath())))) {
		return "", false, errors.New("defgo: invalid base endpoint authority or path")
	}
	return s, fastBase, nil
}

func ParseBaseEndpoint(raw string) (*url.URL, error) {
	if strings.TrimSpace(raw) == "" || badBytes(raw, true) {
		return nil, errors.New("defgo: invalid base endpoint")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("defgo: invalid base endpoint: %w", err)
	}
	s, _, err := validateBaseURL(u, false, true)
	if err != nil {
		return nil, err
	}
	if u.RawPath != "" {
		u.RawPath = cleanDirPath(u.RawPath)
	}
	u.Scheme, u.Path = s, cleanDirPath(u.Path)
	return u, nil
}

func joinFastPath(basePath, relPath string) string {
	rel := strings.TrimPrefix(relPath, "/")
	switch {
	case basePath == "":
		return "/" + rel
	case !strings.HasSuffix(basePath, "/"):
		return basePath + "/" + rel
	case rel == "":
		return basePath
	case basePath == "/" && strings.HasPrefix(relPath, "/"):
		return relPath
	default:
		return basePath + rel
	}
}

func ResolveFast(base *url.URL, relPath, rawQuery string) *url.URL {
	u := *base
	u.RawQuery = rawQuery
	if u.RawPath == "" && !strings.Contains(relPath, "%") {
		u.Path = joinFastPath(u.Path, relPath)
		return &u
	}
	baseRaw := cmp.Or(u.RawPath, u.EscapedPath())
	unescRel, err := url.PathUnescape(relPath)
	if err != nil {
		u.Path, u.RawPath = joinFastPath(u.Path, relPath), ""
		return &u
	}
	u.Path, u.RawPath = joinFastPath(u.Path, unescRel), joinFastPath(baseRaw, relPath)
	return &u
}

func ResolveRequestURL(base *url.URL, path string, query url.Values) (*url.URL, error) {
	return resolveURL(base, path, query, false)
}
func ResolveWSURL(base *url.URL, path string, query url.Values) (*url.URL, error) {
	return resolveURL(base, path, query, true)
}

func encodeQueryFast(query url.Values) string {
	n := len(query)
	if n == 0 {
		return ""
	}
	if n <= 2 {
		var k, v [2]string
		i := 0
		for key, vs := range query {
			if len(vs) != 1 {
				return query.Encode()
			}
			k[i], v[i], i = key, vs[0], i+1
		}
		if n == 2 && k[0] > k[1] {
			k[0], k[1], v[0], v[1] = k[1], k[0], v[1], v[0]
		}
		var qb strings.Builder
		qb.Grow(len(k[0]) + len(v[0]) + len(k[1]) + len(v[1]) + 2*n - 1)
		for j := range n {
			if j > 0 {
				qb.WriteByte('&')
			}
			appendQueryVal(&qb, k[j])
			qb.WriteByte('=')
			appendQueryVal(&qb, v[j])
		}
		return qb.String()
	}
	return query.Encode()
}

func resolveURL(base *url.URL, path string, query url.Values, websocket bool) (*url.URL, error) {
	s, fastBase, err := validateBaseURL(base, websocket, false)
	if err != nil {
		return nil, err
	}
	trimmed := path
	if len(path) > 0 && (path[0] <= ' ' || path[0] >= 0x80 || path[len(path)-1] <= ' ' || path[len(path)-1] >= 0x80) {
		trimmed = strings.TrimSpace(path)
	}
	fastRel := IsFastRelPath(trimmed)
	if !(fastBase && fastRel && (trimmed == path || IsFastRelPath(path))) && (badPath(path) || (trimmed != path && badPath(trimmed))) {
		return nil, errors.New("defgo: invalid request path")
	}
	if fastBase && fastRel {
		u := ResolveFast(base, trimmed, encodeQueryFast(query))
		u.Scheme = s
		return u, nil
	}
	rel, err := url.Parse(strings.TrimPrefix(trimmed, "/"))
	if err != nil {
		return nil, fmt.Errorf("defgo: invalid relative path: %w", err)
	}
	if rel.Scheme != "" || rel.Host != "" || rel.User != nil || rel.Opaque != "" || hasTraversal(rel.Path) || badBytes(rel.Path, false) || strings.Contains(rel.Path, "\\") {
		return nil, errors.New("defgo: invalid relative path")
	}
	dir := url.URL{Scheme: s, Host: base.Host, Path: cleanDirPath(base.Path)}
	if base.RawPath != "" {
		dir.RawPath = cleanDirPath(base.RawPath)
	}
	res := dir.ResolveReference(rel)
	if base.Opaque != "" || res.Scheme != s || res.Host != base.Host || res.User != nil ||
		!strings.HasPrefix(res.Path, dir.Path) || !strings.HasPrefix(res.EscapedPath(), dir.EscapedPath()) ||
		hasTraversal(res.Path) || hasTraversal(res.EscapedPath()) {
		return nil, errors.New("defgo: request escapes base endpoint")
	}
	res.RawQuery = encodeQueryFast(query)
	return res, nil
}

func LogicalBaseURL(endpoints []string, resolve func(string, string, url.Values, bool) (*url.URL, error), relPath string, query url.Values, websocket bool) *url.URL {
	for _, ep := range endpoints {
		if u, err := resolve(ep, relPath, query, websocket); err == nil {
			return u
		}
	}
	resolved, _ := resolveURL(&url.URL{Scheme: "https", Host: "defgo.local", Path: "/"}, relPath, query, websocket)
	return cmp.Or(resolved, &url.URL{Scheme: "https", Host: "defgo.local", Path: "/"})
}

var sensitiveKeys = map[string]bool{
	"token": true, "bearer": true, "jwt": true, "key": true, "apikey": true, "secret": true,
	"password": true, "passwd": true, "pwd": true, "pass": true, "auth": true, "authorization": true,
	"sig": true, "signature": true, "cookie": true, "set-cookie": true, "credential": true,
	"credentials": true, "awsaccesskeyid": true, "x-amz-credential": true, "x-goog-credential": true,
}

func matchFoldToken(s string, a, b map[string]struct{}) bool {
	if len(s) <= 64 {
		var (
			buf      [64]byte
			hasUpper bool
		)
		for i := range len(s) {
			c := s[i]
			if c >= 'A' && c <= 'Z' {
				c, hasUpper = c+'a'-'A', true
			}
			buf[i] = c
		}
		if hasUpper {
			s = string(buf[:len(s)])
		}
	} else {
		s = strings.ToLower(s)
	}
	if sensitiveKeys[s] {
		return true
	}
	_, inA := a[s]
	_, inB := b[s]
	return inA || inB
}

func SensitiveKey(key string, a, b map[string]struct{}) bool {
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
				split, segSplit = true, c != '-' && c != '_' && c != '.'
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
		alreadySeg := segSplit && segStart >= 0 && start == segStart
		if segSplit && segStart >= 0 {
			if (segStart > 0 || i < len(key)) && matchFoldToken(key[segStart:i], a, b) {
				return true
			}
			segStart = -1
		}
		if split && start >= 0 {
			if (start > 0 || i < len(key)) && !alreadySeg && matchFoldToken(key[start:i], a, b) {
				return true
			}
			start = -1
		}
	}
	return false
}

func redactURLCore(u *url.URL, raw string, extra map[string]struct{}) string {
	var (
		stack                      [256]byte
		q, frag                    string
		hasQuery, hasFrag, changed bool
	)
	b := stack[:0]
	if u != nil {
		if u.Scheme != "" {
			b = append(append(b, u.Scheme...), ':')
		}
		if u.Host != "" || u.User != nil || u.Scheme != "" {
			b = append(b, "//"...)
		}
		if u.User != nil {
			b = append(b, "REDACTED:REDACTED@"...)
		}
		b = append(append(b, u.Host...), u.EscapedPath()...)
		var qFrag string
		var hasQFrag bool
		q, qFrag, hasQFrag = strings.Cut(u.RawQuery, "#")
		frag = cmp.Or(qFrag, u.EscapedFragment())
		hasQuery, hasFrag, changed = q != "", hasQFrag || frag != "", true
	} else {
		rawNoFrag, f, hf := strings.Cut(raw, "#")
		head, qs, hq := strings.Cut(rawNoFrag, "?")
		q, frag, hasQuery, hasFrag = qs, f, hq, hf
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
					b = append(append(append(b, head[flushed:authStart]...), "REDACTED:REDACTED@"...), host...)
					flushed = end
				}
				off = end
			}
		}
		b, changed = append(b, head[flushed:]...), flushed > 0
	}
	type span struct {
		prefix byte
		s      string
		enable bool
	}
	for _, sp := range [2]span{{'?', q, hasQuery}, {'#', frag, hasFrag && strings.Contains(frag, "=")}} {
		if !sp.enable {
			continue
		}
		b = append(b, sp.prefix)
		for i := 0; i < len(sp.s); {
			segEnd := len(sp.s)
			if sep := strings.IndexAny(sp.s[i:], "&;"); sep >= 0 {
				segEnd = i + sep
			}
			part := sp.s[i:segEnd]
			if key, val, hasEq := strings.Cut(part, "="); SensitiveKey(key, extra, nil) {
				b, changed = append(append(b, key...), "=REDACTED"...), true
			} else if !hasEq || val == "" {
				b = append(b, part...)
			} else if rep := redactParamValue(val, extra); rep != val {
				b, changed = append(append(append(b, key...), '='), rep...), true
			} else {
				b = append(b, part...)
			}
			if segEnd < len(sp.s) {
				b = append(b, sp.s[segEnd])
			}
			i = segEnd + 1
		}
	}
	if hasFrag && !strings.Contains(frag, "=") {
		b = append(b, '#')
		if rep := RedactText(frag, extra); rep != frag {
			b, changed = append(b, rep...), true
		} else {
			b = append(b, frag...)
		}
	}
	if !changed {
		return raw
	}
	return string(b)
}

func RedactNetURL(u *url.URL, extra map[string]struct{}) string {
	if u == nil {
		return ""
	}
	if u.Opaque != "" {
		return RedactURL(u.String(), extra)
	}
	return redactURLCore(u, "", extra)
}

func appendSpan(b []byte, s string, flushed, start, end int, repA, repB string) ([]byte, int) {
	return append(append(append(b, s[flushed:start]...), repA...), repB...), end
}

func RedactURL(raw string, extra map[string]struct{}) string {
	if !strings.ContainsAny(raw, "?#") && (strings.IndexByte(raw, '@') < 0 || !strings.Contains(raw, "//")) {
		return raw
	}
	return redactURLCore(nil, raw, extra)
}

func isSchemeChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '+' || c == '.' || c == '-'
}

func redactParamValue(val string, extra map[string]struct{}) string {
	if rep := RedactText(val, extra); rep != val {
		return rep
	}
	if strings.Contains(val, "%") {
		if unesc, err := url.QueryUnescape(val); err == nil && unesc != val {
			if rep := RedactText(unesc, extra); rep != unesc {
				return url.QueryEscape(rep)
			}
		}
	}
	return val
}

func RedactText(text string, extra map[string]struct{}) string {
	if !strings.ContainsAny(text, "?#@") {
		return text
	}
	for _, scanURL := range [2]bool{true, false} {
		if scanURL && !strings.Contains(text, "//") {
			continue
		}
		if !scanURL && (!strings.ContainsAny(text, "?#") || strings.IndexByte(text, '=') < 0) {
			return text
		}
		var stack [256]byte
		b, flushed, off := stack[:0], 0, 0
		for off < len(text) {
			var rel, start, body int
			if scanURL {
				if rel = strings.Index(text[off:], "//"); rel < 0 {
					break
				}
				if start = off + rel; start > off && text[start-1] == ':' {
					for start--; start > off && isSchemeChar(text[start-1]); start-- {
					}
				}
				body = off + rel + 2
			} else {
				if rel = strings.IndexAny(text[off:], "?#"); rel < 0 {
					break
				}
				start, body = off+rel, off+rel+1
			}
			end := len(text)
			if i := strings.IndexAny(text[body:], " \t\r\n\"'<>`"); i >= 0 {
				end = body + i
			}
			if scanURL && start == 0 && end == len(text) {
				return RedactURL(text, extra)
			}
			if seg := text[start:end]; scanURL || strings.Contains(seg, "=") {
				if rep := RedactURL(seg, extra); rep != seg {
					b, flushed = appendSpan(b, text, flushed, start, end, rep, "")
				}
			}
			off = end
		}
		if flushed > 0 {
			text = string(append(b, text[flushed:]...))
		}
	}
	return text
}
