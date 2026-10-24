package graph

import (
	"encoding/json"
	"fmt"
	"strings"
)

// RenderString renders a `{{key}}` / `{{a.b}}` template against state.
// The whole string may be a single placeholder — then the raw JSON
// value is returned when the key resolves to a non-string; otherwise
// placeholders expand inline (objects/arrays as compact JSON).
func RenderString(tmpl string, state map[string]json.RawMessage) (string, error) {
	keys := TemplateKeys(tmpl)
	for _, k := range keys {
		if _, ok := Get(state, k); !ok {
			return "", fmt.Errorf("template key %q not in state", k)
		}
	}
	if len(keys) == 1 && tmpl == "{{"+keys[0]+"}}" {
		v, _ := Get(state, keys[0])
		var s string
		if err := json.Unmarshal(v, &s); err == nil {
			return s, nil
		}
		return string(v), nil
	}
	out := tmpl
	for _, k := range keys {
		v, _ := Get(state, k)
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			s = string(v)
		}
		out = strings.ReplaceAll(out, "{{"+k+"}}", s)
	}
	return out, nil
}

// RenderJSON renders a JSON template: `{{key}}` appearing as an entire
// string value is replaced by the raw JSON (preserving type); inline
// occurrences inside strings expand as text.
func RenderJSON(tmpl json.RawMessage, state map[string]json.RawMessage) (json.RawMessage, error) {
	var v any
	if err := json.Unmarshal(tmpl, &v); err != nil {
		return nil, fmt.Errorf("input template: %w", err)
	}
	r, err := renderValue(v, state)
	if err != nil {
		return nil, err
	}
	return json.Marshal(r)
}

func renderValue(v any, state map[string]json.RawMessage) (any, error) {
	switch t := v.(type) {
	case string:
		keys := TemplateKeys(t)
		if len(keys) == 1 && t == "{{"+keys[0]+"}}" {
			raw, ok := Get(state, keys[0])
			if !ok {
				return nil, fmt.Errorf("template key %q not in state", keys[0])
			}
			var out any
			if err := json.Unmarshal(raw, &out); err != nil {
				return nil, err
			}
			return out, nil
		}
		s, err := RenderString(t, state)
		if err != nil {
			return nil, err
		}
		return s, nil
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			r, err := renderValue(e, state)
			if err != nil {
				return nil, err
			}
			out[i] = r
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			r, err := renderValue(e, state)
			if err != nil {
				return nil, err
			}
			out[k] = r
		}
		return out, nil
	}
	return v, nil
}

// TemplateKeys lists the distinct {{key}} placeholders in a string.
func TemplateKeys(s string) []string {
	var out []string
	seen := map[string]bool{}
	for {
		i := strings.Index(s, "{{")
		if i < 0 {
			return out
		}
		j := strings.Index(s[i+2:], "}}")
		if j < 0 {
			return out
		}
		k := s[i+2 : i+2+j]
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
		s = s[i+2+j+2:]
	}
}

// TemplateKeysJSON lists placeholders across an entire JSON template.
func TemplateKeysJSON(raw json.RawMessage) []string {
	seen := map[string]bool{}
	var out []string
	var walk func(v any)
	walk = func(v any) {
		switch t := v.(type) {
		case string:
			for _, k := range TemplateKeys(t) {
				if !seen[k] {
					seen[k] = true
					out = append(out, k)
				}
			}
		case []any:
			for _, e := range t {
				walk(e)
			}
		case map[string]any:
			for _, e := range t {
				walk(e)
			}
		}
	}
	var v any
	if json.Unmarshal(raw, &v) == nil {
		walk(v)
	}
	return out
}
