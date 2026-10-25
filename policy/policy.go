// Package policy decides whether a proposed tool call may run, needs
// approval, or is denied.
package policy

import (
	"encoding/json"
	"path"
	"strings"
	"time"

	"github.com/threads3/framework/tool"
)

// Mode is the baseline approval posture.
type Mode string

const (
	// ModeSuggest approves read_only tools automatically; everything else
	// requires approval.
	ModeSuggest Mode = "suggest"
	// ModeAutoEdit additionally approves workspace_write; exec and
	// external_write still require approval.
	ModeAutoEdit Mode = "auto-edit"
	// ModeFullAuto approves everything, subject to deny rules.
	ModeFullAuto Mode = "full-auto"
	// ModePlan is read-only analysis: read_only tools are allowed and every
	// other effect is denied outright (never asked, and no rule can allow it).
	ModePlan Mode = "plan"
)

// Valid reports whether m is a known mode.
func (m Mode) Valid() bool {
	switch m {
	case ModeSuggest, ModeAutoEdit, ModeFullAuto, ModePlan:
		return true
	}
	return false
}

// Decision is the outcome of evaluating a tool call.
type Decision string

const (
	DecisionAllow Decision = "allow"
	DecisionAsk   Decision = "ask"
	DecisionDeny  Decision = "deny"
)

// Rule overrides the mode for matching tools. Tool is a glob pattern
// (path.Match syntax) matched against the tool name.
type Rule struct {
	Tool     string   `json:"tool"`
	Decision Decision `json:"decision"`
}

// DefaultApprovalTTL bounds how long a pending approval stays valid.
const DefaultApprovalTTL = 24 * time.Hour

// Config is an agent's approval policy.
type Config struct {
	Mode  Mode   `json:"mode"`
	Rules []Rule `json:"rules,omitempty"`
	// ApprovalTTL is the pending-approval lifetime; zero means
	// DefaultApprovalTTL. JSON-serialized as nanoseconds.
	ApprovalTTL time.Duration `json:"approval_ttl,omitempty"`
}

// Env carries execution-context facts that affect the decision.
type Env struct {
	// Sandboxed is true when exec-class calls run inside a sandbox;
	// auto-edit then auto-approves them.
	Sandboxed bool
}

// Evaluate decides a tool call: among rules whose glob matches the tool
// name, deny beats ask beats allow; without a matching rule the mode
// default applies.
func Evaluate(cfg Config, spec tool.Spec, input json.RawMessage, env Env) Decision {
	if cfg.Mode == ModePlan && spec.Effect != tool.EffectReadOnly {
		return DecisionDeny // plan mode cannot be loosened by an allow rule
	}
	class := ""
	if spec.Classify != nil {
		class = spec.Classify(input)
	}
	best := Decision("")
	for _, r := range cfg.Rules {
		if class != "" {
			// Classified inputs are matched as "<tool>:<class>" (so "*",
			// "bash:*" and "bash:git_discard" apply). A rule naming just
			// the tool may still tighten the decision, but its allow must
			// not unlock the class.
			if !strings.Contains(r.Tool, ":") && r.Tool != "*" {
				if ok, err := path.Match(r.Tool, spec.Name); err == nil && ok && r.Decision != DecisionAllow {
					best = stricter(best, r.Decision)
				}
				continue
			}
			if ok, err := path.Match(r.Tool, spec.Name+":"+class); err == nil && ok {
				best = stricter(best, r.Decision)
			}
			continue
		}
		ok, err := path.Match(r.Tool, spec.Name)
		if err != nil || !ok {
			continue
		}
		best = stricter(best, r.Decision)
	}
	if best != "" {
		return best
	}
	if class != "" {
		// No matching rule for the class: suggest/auto-edit ask, full-auto denies.
		switch cfg.Mode {
		case ModeFullAuto:
			return DecisionDeny
		default:
			return DecisionAsk
		}
	}
	return modeDefault(cfg.Mode, spec.Effect, env)
}

// Stricter merges two policy configs into the more restrictive one:
// the tighter mode wins (plan > suggest > auto-edit > full-auto), rules are
// unioned (deny beats ask beats allow inside Evaluate), and the shorter
// approval TTL applies (zero reads as DefaultApprovalTTL).
func Stricter(a, b Config) Config {
	out := a
	if modeRank(b.Mode) > modeRank(a.Mode) {
		out.Mode = b.Mode
	}
	out.Rules = append(append([]Rule{}, a.Rules...), b.Rules...)
	if ttl(b.ApprovalTTL) < ttl(a.ApprovalTTL) {
		out.ApprovalTTL = b.ApprovalTTL
	}
	return out
}

// modeRank orders modes by restrictiveness; unknown modes fail closed
// like suggest.
func modeRank(m Mode) int {
	switch m {
	case ModeFullAuto:
		return 1
	case ModeAutoEdit:
		return 2
	case ModePlan:
		return 4
	default: // ModeSuggest, "", unknown
		return 3
	}
}

func ttl(d time.Duration) time.Duration {
	if d <= 0 {
		return DefaultApprovalTTL
	}
	return d
}

// stricter keeps the more restrictive of two decisions.
func stricter(a, b Decision) Decision {
	rank := map[Decision]int{
		DecisionAllow: 1,
		DecisionAsk:   2,
		DecisionDeny:  3,
	}
	if rank[b] > rank[a] {
		return b
	}
	return a
}

// modeDefault applies the mode's baseline to a tool effect.
func modeDefault(m Mode, e tool.Effect, env Env) Decision {
	switch m {
	case ModeFullAuto:
		return DecisionAllow
	case ModeAutoEdit:
		if e == tool.EffectReadOnly || e == tool.EffectWorkspaceWrite {
			return DecisionAllow
		}
		// Sandbox-confined exec is auto-approved; unsandboxed still asks.
		if e == tool.EffectExec && env.Sandboxed {
			return DecisionAllow
		}
		return DecisionAsk
	case ModePlan:
		if e == tool.EffectReadOnly {
			return DecisionAllow
		}
		return DecisionDeny
	case ModeSuggest, "":
		if e == tool.EffectReadOnly {
			return DecisionAllow
		}
		return DecisionAsk
	default:
		// Unknown mode: fail closed.
		return DecisionAsk
	}
}
