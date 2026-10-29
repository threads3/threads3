package runtime

import (
	"encoding/json"
	"slices"
	"sort"
)

// Permission names a power a middleware exercises through the engine.
// Middleware is Go code and can do anything Go code can; permissions
// govern what the engine lets it do to the run — the decisions the engine
// carries out on a middleware's behalf. A middleware added without Grant
// (host code, kernel capabilities) holds every permission; Grant restricts
// a chain from a less trusted source (a repository's config file, a
// tenant's agent config) to a set, and the engine refuses, notes and —
// for fail-closed middleware — fails on any other use:
//
//	finish_run          ModelCall.Finish: end the run with its own answer
//	reject_reply        ModelCall.Retry: drop a reply and ask again
//	edit_reply          after_model: change the reply's text
//	history_edit        ModelCall.ProposeHistoryEdit
//	route_model         ModelCall.UseModel
//	prepare_tool_input  rewrite tool input (prepare_tool_call, or the
//	                    tool_use blocks in after_model)
//	grant_tools         offer tools the request did not offer before
//	                    (narrowing the list needs no permission)
//	answer_tool         wrap_tool_call: return a successful result without
//	                    running the tool (blocking with an error result
//	                    needs nothing)
//	network             declared only: the middleware talks to the
//	                    network itself (checked when a config is built,
//	                    see middleware.Config.CheckPermissions)
type Permission string

const (
	PermFinishRun    Permission = "finish_run"
	PermRejectReply  Permission = "reject_reply"
	PermEditReply    Permission = "edit_reply"
	PermHistoryEdit  Permission = "history_edit"
	PermRouteModel   Permission = "route_model"
	PermPrepareInput Permission = "prepare_tool_input"
	PermGrantTools   Permission = "grant_tools"
	PermNetwork      Permission = "network"
	// PermAnswerTool lets wrap_tool_call return a successful result
	// without running the tool (caches, mocks).
	PermAnswerTool Permission = "answer_tool"
)

// Permissions is a permission set; nil means unrestricted.
type Permissions []Permission

// Has reports whether p is in the set (a nil set has everything).
func (ps Permissions) Has(p Permission) bool { return ps == nil || slices.Contains(ps, p) }

// Missing returns the permissions of need not in the set, sorted.
func (ps Permissions) Missing(need []Permission) []Permission {
	var out []Permission
	for _, p := range need {
		if !ps.Has(p) && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Permission presets for the usual trust tiers.
var (
	// PermsNone: request shaping, guards, state and notes only.
	PermsNone = Permissions{}
	// PermsProject: what the declarative built-ins need, for a
	// repository's (trust-pinned) config file — no routing, no input
	// rewriting, no tool grants, no network.
	PermsProject = Permissions{PermFinishRun, PermRejectReply, PermEditReply, PermHistoryEdit}
	// PermsTenant: PermsProject plus network, for agent configs edited by
	// a platform's members (deliveries go through the host's guarded
	// notifier).
	PermsTenant = Permissions{PermFinishRun, PermRejectReply, PermEditReply, PermHistoryEdit, PermNetwork}
)

// Requirer lets a middleware declare the permissions it uses (configs are
// checked against a grant before they are built; see CheckPermissions in
// package middleware).
type Requirer interface {
	Requires() []Permission
}

// granted is a middleware restricted to a permission set.
type granted struct {
	inner Middleware
	perms Permissions
}

func (g granted) Name() string { return g.inner.Name() }

// MarshalJSON keeps the wrapped value's JSON form (chain digests).
func (g granted) MarshalJSON() ([]byte, error) { return json.Marshal(g.inner) }

// Grant restricts each middleware to perms (a nil perms is unrestricted
// and returns mws unchanged). Re-granting intersects.
func Grant(perms Permissions, mws ...Middleware) []Middleware {
	if perms == nil {
		return mws
	}
	out := make([]Middleware, 0, len(mws))
	for _, m := range mws {
		if g, ok := m.(granted); ok {
			var both Permissions = Permissions{}
			for _, p := range g.perms {
				if perms.Has(p) {
					both = append(both, p)
				}
			}
			out = append(out, granted{g.inner, both})
			continue
		}
		out = append(out, granted{m, append(Permissions{}, perms...)})
	}
	return out
}

// Unwrap returns the middleware a Grant wrapped (m itself otherwise).
// The engine looks for hooks on the unwrapped value.
func Unwrap(m Middleware) Middleware {
	if g, ok := m.(granted); ok {
		return g.inner
	}
	return m
}

// PermissionsOf is m's permission set (nil = unrestricted).
func PermissionsOf(m Middleware) Permissions {
	if g, ok := m.(granted); ok {
		return g.perms
	}
	return nil
}

// permit checks p for the middleware running on c; a refusal is noted
// and, for a fail-closed middleware, fails the run. Outside the engine
// (no running middleware) everything is permitted.
func (c *ModelCall) permit(p Permission) bool {
	if c.cur == nil || PermissionsOf(c.cur).Has(p) {
		return true
	}
	c.deny(c.cur, p)
	return false
}

func (c *ModelCall) deny(m Middleware, p Permission) {
	c.notes = append(c.notes, MiddlewareNote{Middleware: m.Name(), Hook: c.hook, Note: "permission denied: " + string(p) + " is not granted", Decision: DecisionDenied})
	if c.failed == nil && failsClosed(m, false) {
		c.failed = middlewareFailure(m.Name(), c.hook, errPermission(p))
	}
}

type errPermission Permission

func (e errPermission) Error() string { return "permission " + string(e) + " is not granted" }
