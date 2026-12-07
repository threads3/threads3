// Package egressscan finds outbound URL literals in tool input and applies
// the tainted-context sensitive URL heuristic.
package egressscan

import (
	"encoding/json"
	"math"
	"net/url"
	"regexp"
	"strings"
)

var urlInText = regexp.MustCompile(`(?i)https?://[^\s"'<>\\]+`)

// Scan returns every HTTP(S) URL literal in input and the upper-cased
// top-level method hint (method, Method or verb), empty meaning GET.
func Scan(input json.RawMessage) ([]string, string) {
	var v any
	if json.Unmarshal(input, &v) != nil {
		return nil, ""
	}
	method := ""
	if obj, ok := v.(map[string]any); ok {
		for _, key := range []string{"method", "Method", "verb"} {
			if s, ok := obj[key].(string); ok {
				method = strings.ToUpper(s)
				break
			}
		}
	}
	var urls []string
	var walk func(any)
	walk = func(x any) {
		switch x := x.(type) {
		case string:
			for _, found := range urlInText.FindAllString(x, -1) {
				urls = append(urls, trimURLPunctuation(found))
			}
		case []any:
			for _, v := range x {
				walk(v)
			}
		case map[string]any:
			for k, v := range x {
				walk(k)
				walk(v)
			}
		}
	}
	walk(v)
	return urls, method
}

func trimURLPunctuation(s string) string {
	for len(s) != 0 {
		last := s[len(s)-1]
		switch {
		case strings.ContainsRune(".,;)}", rune(last)):
			s = s[:len(s)-1]
		case last == ']' && strings.Count(s, "]") > strings.Count(s, "["):
			s = s[:len(s)-1]
		default:
			return s
		}
	}
	return s
}

var sensitiveURLKey = regexp.MustCompile(`(?i)(^|[?&._-])(token|api[-_]?key|key|secret|password|passwd|credential|auth)(=|$)`)

// Sensitive reports whether raw contains credential-like parameter names
// or a long high-entropy URL component. It is heuristic evidence for egress
// prevention, not a secrecy proof.
func Sensitive(raw string) bool {
	if sensitiveURLKey.MatchString(raw) {
		return true
	}
	u, err := url.Parse(raw)
	if err != nil || u == nil {
		return false
	}
	parts := strings.FieldsFunc(u.EscapedPath()+u.RawQuery, func(r rune) bool {
		return r == '/' || r == '&' || r == '=' || r == '?' || r == '-' || r == '_'
	})
	for _, part := range parts {
		if len(part) >= 24 && entropy(part) >= 3.7 {
			return true
		}
	}
	return false
}

func entropy(s string) float64 {
	if s == "" {
		return 0
	}
	counts := map[rune]int{}
	for _, r := range s {
		counts[r]++
	}
	var h float64
	for _, n := range counts {
		p := float64(n) / float64(len([]rune(s)))
		h -= p * math.Log2(p)
	}
	return h
}
