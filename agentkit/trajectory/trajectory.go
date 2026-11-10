// Package trajectory checks the tool calls an agent made (agentevals'
// trajectory match): unit tests and evals assert which tools ran, in what
// order and with which arguments, not only the final text.
package trajectory

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/schema"
)

// Call is one tool call of a trajectory. In an expectation, Args (when
// set) must be a JSON object whose fields the actual arguments contain
// with equal values (a subset match); nil matches any arguments.
type Call struct {
	Name string
	Args json.RawMessage
}

// Mode is how an actual trajectory is compared with the expected one.
type Mode string

const (
	// Strict: the same calls in the same order.
	Strict Mode = "strict"
	// Unordered: the same calls, any order.
	Unordered Mode = "unordered"
	// Subset: every actual call is expected (no extra calls).
	Subset Mode = "subset"
	// Superset: every expected call happened (extra calls allowed).
	Superset Mode = "superset"
)

// Of extracts the tool calls of the assistant messages, in order.
func Of(msgs []schema.Message) []Call {
	var out []Call
	for _, m := range msgs {
		if m.Role != schema.RoleAssistant {
			continue
		}
		for _, b := range m.Content {
			if b.Type == schema.BlockToolUse {
				out = append(out, Call{Name: b.ToolName, Args: b.Input})
			}
		}
	}
	return out
}

// Match compares actual with expected under mode; the error says what
// differs (nil = match).
func Match(actual, expected []Call, mode Mode) error {
	switch mode {
	case Strict:
		if len(actual) != len(expected) {
			return fmt.Errorf("trajectory: %d calls, want %d: %s", len(actual), len(expected), names(actual))
		}
		for i := range expected {
			if !matches(actual[i], expected[i]) {
				return fmt.Errorf("trajectory: call %d is %s, want %s", i+1, describe(actual[i]), describe(expected[i]))
			}
		}
		return nil
	case Unordered:
		if len(actual) != len(expected) {
			return fmt.Errorf("trajectory: %d calls, want %d: %s", len(actual), len(expected), names(actual))
		}
		return cover(actual, expected)
	case Superset:
		return cover(actual, expected)
	case Subset:
		for _, a := range actual {
			if !anyMatch(a, expected) {
				return fmt.Errorf("trajectory: unexpected call %s", describe(a))
			}
		}
		return nil
	}
	return fmt.Errorf("trajectory: unknown mode %q", mode)
}

// cover pairs every expected call with a distinct actual one.
func cover(actual, expected []Call) error {
	used := make([]bool, len(actual))
	for _, e := range expected {
		found := false
		for i, a := range actual {
			if !used[i] && matches(a, e) {
				used[i], found = true, true
				break
			}
		}
		if !found {
			return fmt.Errorf("trajectory: missing call %s (actual: %s)", describe(e), names(actual))
		}
	}
	return nil
}

func anyMatch(a Call, expected []Call) bool {
	for _, e := range expected {
		if matches(a, e) {
			return true
		}
	}
	return false
}

func matches(a, e Call) bool {
	if a.Name != e.Name {
		return false
	}
	if len(e.Args) == 0 {
		return true
	}
	var want, got any
	if json.Unmarshal(e.Args, &want) != nil || json.Unmarshal(a.Args, &got) != nil {
		return false
	}
	return contains(got, want)
}

// contains: objects match field by field (want's fields only), everything
// else by equality.
func contains(got, want any) bool {
	wm, ok := want.(map[string]any)
	if !ok {
		gj, _ := json.Marshal(got)
		wj, _ := json.Marshal(want)
		return string(gj) == string(wj)
	}
	gm, ok := got.(map[string]any)
	if !ok {
		return false
	}
	for k, wv := range wm {
		gv, ok := gm[k]
		if !ok || !contains(gv, wv) {
			return false
		}
	}
	return true
}

func describe(c Call) string {
	if len(c.Args) == 0 {
		return c.Name
	}
	return c.Name + string(c.Args)
}

func names(cs []Call) string {
	var out []string
	for _, c := range cs {
		out = append(out, describe(c))
	}
	return "[" + strings.Join(out, ", ") + "]"
}
