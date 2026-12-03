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
	segments []pathSegment
	params   []string
}

type pathSegment struct {
	text  string
	param bool
}

func buildFault(message string, cause error) error {
	if cause != nil {
		return fmt.Errorf("defgo: %s: %w", message, cause)
	}
	return errors.New("defgo: " + message)
}

func hasControl(s string) bool {
	for _, c := range s {
		if c <= 0x1f || c == 0x7f {
			return true
		}
	}
	return false
}

// Inspect decoded segments too, including encoded separators hiding traversal.
func hasTraversal(path string) bool {
	for segment := range strings.SplitSeq(path, "/") {
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			continue
		}
		for part := range strings.SplitSeq(decoded, "/") {
			if part == ".." || (part == "." && segment != ".") {
				return true
			}
		}
	}
	return false
}

func validatePath(path string) error {
	if hasControl(path) || strings.ContainsAny(path, "\\?#") ||
		strings.Contains(path, "//") || strings.Contains(path, "://") || hasTraversal(path) {
		return buildFault("invalid request path", nil)
	}
	return nil
}

func CompilePathTemplate(pattern string) (*PathTemplate, error) {
	if err := validatePath(pattern); err != nil {
		return nil, err
	}
	pt := &PathTemplate{}
	for segment := range strings.SplitSeq(pattern, "/") {
		name, param := strings.CutPrefix(segment, ":")
		if strings.ContainsAny(segment, "{}") {
			if !strings.HasPrefix(segment, "{") || !strings.HasSuffix(segment, "}") {
				return nil, buildFault("invalid path parameter syntax", nil)
			}
			name, param = segment[1:len(segment)-1], true
		}
		if param {
			if name == "" || name == "." || name == ".." || strings.ContainsAny(name, ":{}") || strings.ContainsFunc(name, unicode.IsSpace) {
				return nil, buildFault("invalid path parameter name", nil)
			}
			pt.params = append(pt.params, name)
			segment = name
		}
		pt.segments = append(pt.segments, pathSegment{text: segment, param: param})
	}
	return pt, nil
}

func (pt *PathTemplate) Params() []string {
	if pt == nil {
		return nil
	}
	return slices.Clone(pt.params)
}

func (pt *PathTemplate) Expand(params map[string]string) (string, error) {
	if pt == nil {
		return "", buildFault("nil path template", nil)
	}
	segments := make([]string, len(pt.segments))
	for i, segment := range pt.segments {
		name := segment.text
		if !segment.param {
			segments[i] = name
			continue
		}
		value, ok := params[name]
		if !ok || value == "" || value == "." || value == ".." || hasControl(value) {
			return "", buildFault("invalid or missing path parameter: "+name, nil)
		}
		segments[i] = url.PathEscape(value)
	}
	return strings.Join(segments, "/"), nil
}

func ParseBaseEndpoint(raw string) (*url.URL, error) {
	if strings.TrimSpace(raw) == "" || hasControl(raw) || strings.ContainsAny(raw, "\\?#") {
		return nil, buildFault("invalid base endpoint", nil)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, buildFault("invalid base endpoint", err)
	}
	u.Scheme = strings.ToLower(u.Scheme)
	switch u.Scheme {
	case "http", "https", "ws", "wss":
	default:
		return nil, buildFault("unsupported base endpoint scheme", nil)
	}
	if u.Host == "" || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" ||
		hasControl(u.Path) || strings.Contains(u.Path, "\\") || hasTraversal(u.Path) || hasTraversal(u.EscapedPath()) {
		return nil, buildFault("invalid base endpoint authority or path", nil)
	}
	u.Path = strings.TrimSuffix(pathpkg.Clean("/"+strings.TrimPrefix(u.Path, "/")), "/") + "/"
	u.RawPath = ""
	return u, nil
}

func ResolveRequestURL(base *url.URL, path string, query url.Values) (*url.URL, error) {
	return resolveURL(base, path, query, false)
}

func ResolveWSURL(base *url.URL, path string, query url.Values) (*url.URL, error) {
	return resolveURL(base, path, query, true)
}

func resolveURL(base *url.URL, path string, query url.Values, websocket bool) (*url.URL, error) {
	if base == nil || base.Host == "" || base.Hostname() == "" || base.User != nil {
		return nil, buildFault("invalid base endpoint", nil)
	}
	scheme := base.Scheme
	switch scheme {
	case "http":
		if websocket {
			scheme = "ws"
		}
	case "https":
		if websocket {
			scheme = "wss"
		}
	case "ws", "wss":
		if !websocket {
			return nil, buildFault("unsupported request scheme", nil)
		}
	default:
		return nil, buildFault("unsupported request scheme", nil)
	}
	directory, err := ParseBaseEndpoint(base.String())
	if err != nil {
		return nil, err
	}
	directory.Scheme = scheme
	if err := validatePath(path); err != nil {
		return nil, err
	}
	path = strings.TrimSpace(path)
	if err := validatePath(path); err != nil {
		return nil, err
	}
	rel, err := url.Parse(strings.TrimPrefix(path, "/"))
	if err != nil {
		return nil, buildFault("invalid relative path", err)
	}
	if rel.Scheme != "" || rel.Host != "" || rel.User != nil || rel.Opaque != "" ||
		hasTraversal(rel.Path) || hasControl(rel.Path) || strings.Contains(rel.Path, "\\") {
		return nil, buildFault("invalid relative path", nil)
	}
	resolved := directory.ResolveReference(rel)
	if resolved.Scheme != scheme || resolved.Host != base.Host || resolved.User != nil ||
		!strings.HasPrefix(resolved.Path, directory.Path) ||
		!strings.HasPrefix(resolved.EscapedPath(), directory.EscapedPath()) ||
		hasTraversal(resolved.Path) || hasTraversal(resolved.EscapedPath()) {
		return nil, buildFault("request escapes base endpoint", nil)
	}
	if len(query) > 0 {
		resolved.RawQuery = query.Encode()
	}
	return resolved, nil
}
