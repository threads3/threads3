package runtime

import (
	"slices"

	"github.com/threads3/framework/agentkit"
)

// Governance vocabulary shared with govern and hosts. The types live in
// agentkit (design 23: agentkit middleware); these aliases keep the
// runtime names working.

// Permission is a power a middleware exercises (agentkit.Restrict).
type Permission = agentkit.Permission

// Permission names (agentkit's).
const (
	PermFinishRun    = agentkit.PermFinish
	PermCallTools    = agentkit.PermCallTools
	PermRejectReply  = agentkit.PermRejectReply
	PermEditReply    = agentkit.PermEditReply
	PermHistoryEdit  = agentkit.PermHistoryEdit
	PermRouteModel   = agentkit.PermRouteModel
	PermPrepareInput = agentkit.PermPrepareToolInput
	PermGrantTools   = agentkit.PermGrantTools
	PermNetwork      = agentkit.PermNetwork
	PermAnswerTool   = agentkit.PermAnswerTool
)

// Permissions is a grant (nil = unrestricted).
type Permissions []Permission

// Has reports whether p is granted.
func (ps Permissions) Has(p Permission) bool { return ps == nil || slices.Contains(ps, p) }

// Missing returns the permissions of need not in the set, sorted.
func (ps Permissions) Missing(need []Permission) []Permission {
	var out []Permission
	for _, p := range need {
		if !ps.Has(p) && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// Placement, Phase and FailMode are agentkit's (Stack ordering, fail modes).
type (
	Placement = agentkit.Placement
	Phase     = agentkit.Phase
	FailMode  = agentkit.FailMode
)

const (
	PhaseDefault    = agentkit.PhaseDefault
	PhaseGuard      = agentkit.PhaseGuard
	PhaseBudget     = agentkit.PhaseBudget
	PhaseCapability = agentkit.PhaseCapability
	PhaseContext    = agentkit.PhaseContext
	PhaseTool       = agentkit.PhaseTool
	PhaseShape      = agentkit.PhaseShape
	PhaseObserve    = agentkit.PhaseObserve

	FailDefault = agentkit.FailDefault
	FailOpen    = agentkit.FailOpen
	FailClosed  = agentkit.FailClosed
)
