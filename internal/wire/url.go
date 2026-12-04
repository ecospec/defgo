package wire

import (
	"errors"
	"fmt"
	"net/url"
	pathpkg "path"
	"slices"
	"strings"
	"unicode"
)

type PathTemplate struct {
	raw, trimmed         string
	fastStatic, fastSegs bool
	segments             []pathSegment
	params               []string
}

type pathSegment struct {
	text  string
	param bool
}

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
	var dotPct bool
	for i := range len(p) {
		c := p[i]
		if c <= 0x1f || c == 0x7f || c == '\\' || c == '?' || c == '#' ||
			(c == '/' && i > 0 && (p[i-1] == '/' || (i >= 2 && p[i-1] == '/' && p[i-2] == ':'))) ||
			(c == ':' && i+2 < len(p) && p[i+1] == '/' && p[i+2] == '/') {
			return true
		}
		if c == '.' || c == '%' {
			dotPct = true
		}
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
	rawPath := ""
	if u.RawPath != "" {
		rawPath = cleanDirPath(u.RawPath)
	}
	u.Scheme, u.Path, u.RawPath = s, cleanDirPath(u.Path), rawPath
	return u, nil
}

func joinFastPath(basePath, relPath string) string {
	rel := strings.TrimPrefix(relPath, "/")
	switch {
	case basePath == "":
		return "/" + rel
	case !strings.HasSuffix(basePath, "/"):
		return basePath + "/" + rel
	case rel != "":
		if basePath == "/" && strings.HasPrefix(relPath, "/") {
			return relPath
		}
		return basePath + rel
	default:
		return basePath
	}
}

func ResolveFast(base *url.URL, prevalidatedRelPath, rawQuery string) *url.URL {
	u := *base
	if u.RawPath == "" && !strings.Contains(prevalidatedRelPath, "%") {
		u.Path = joinFastPath(u.Path, prevalidatedRelPath)
		u.RawQuery = rawQuery
		return &u
	}
	baseRaw := u.RawPath
	if baseRaw == "" {
		baseRaw = u.EscapedPath()
	}
	unescRel, err := url.PathUnescape(prevalidatedRelPath)
	if err != nil {
		u.Path = joinFastPath(u.Path, prevalidatedRelPath)
		u.RawPath = ""
		u.RawQuery = rawQuery
		return &u
	}
	u.Path = joinFastPath(u.Path, unescRel)
	u.RawPath = joinFastPath(baseRaw, prevalidatedRelPath)
	u.RawQuery = rawQuery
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
			k[i], v[i] = key, vs[0]
			i++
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
	return resolved
}
