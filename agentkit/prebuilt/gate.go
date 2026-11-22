package prebuilt

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Verdict is the combined decision of the approval policy and the
// PreToolUse hooks for one tool call. It is the single source of the
// decision and its wording: the Policy and Hooks middleware and the
// engine's tool pipeline all use Gate.
type Verdict struct {
	Decision policy.Decision // allow | ask | deny
	// Deny is the tool result of a denied call.
	Deny string
	// Reason explains an ask to the person deciding ("" when none).
	Reason string
	// Class is the call's policy class (Spec.Classify), "" when none.
	Class string
}

// Gate decides one call: a policy deny keeps its own (class-aware)
// message, a hook deny wins over allow and ask (an approval must never run
// a call the user's hook blocked), a hook ask turns an allow into an ask.
// A nil policy allows everything, leaving the hooks to decide.
func Gate(p *PolicyConfig, spec tool.Spec, input json.RawMessage, pre hooks.PreOutcome) Verdict {
	v := Verdict{Decision: policy.DecisionAllow}
	if spec.Classify != nil {
		v.Class = spec.Classify(input)
	}
	if p != nil {
		v.Decision = policy.Evaluate(p.Policy, spec, input, p.Env)
	}
	switch {
	case v.Decision == policy.DecisionDeny:
		mode := policy.Mode("")
		if p != nil {
			mode = p.Policy.Mode
		}
		v.Deny = DenyMessage(mode, v.Class)
		return v
	case pre.Decision == hooks.DecDeny:
		v.Decision = policy.DecisionDeny
		v.Deny = "tool call blocked by hook: " + strings.TrimRight(clip.Bytes(pre.Reason, 1024), ".") +
			". Do not retry it or work around the block; ask the user how to proceed."
		return v
	case pre.Decision == hooks.DecAsk:
		v.Decision = policy.DecisionAsk
		if v.Class == "" {
			v.Reason = "hook: " + clip.Bytes(pre.Reason, 256)
		}
	}
	if v.Reason == "" {
		v.Reason = ClassReason(v.Class)
	}
	return v
}

// DenyMessage is the result of a call the policy denies.
func DenyMessage(m policy.Mode, class string) string {
	switch class {
	case "new_domain", "query":
		return ClassReason(class)
	case "git_discard":
		return "tool call denied by policy: this command would discard uncommitted changes (git checkout/restore/reset --hard/clean/stash drop). Uncommitted changes may be the user's work. Do not retry it: undo your own edits with edit_file, use git switch to change branches, or ask the user."
	case tool.ClassOutsideSandbox:
		if m != policy.ModePlan {
			return "tool call denied by policy: running outside the sandbox is not permitted here (full-auto never asks, or the host requires a sandbox). Do not retry with outside_sandbox; run it inside the sandbox or ask the user to run it."
		}
	}
	if m == policy.ModePlan {
		return "tool call denied by policy: plan mode is read-only; do not retry it, write the plan instead"
	}
	return "tool call denied by policy"
}

// ClassReason names a policy class to the person asked ("" when none).
func ClassReason(class string) string {
	switch class {
	case "new_domain":
		return "web access to a new domain needs the user's approval; ask the user or use an allowed domain. Do not retry it or work around it."
	case "query":
		return "web search needs the user's approval. Do not retry it or work around it."
	case "git_discard":
		return "discards uncommitted changes"
	case tool.ClassOutsideSandbox:
		return "runs outside the sandbox (network access, writes outside the workspace)"
	case "question":
		return "question for the user: approve with an \"answer\" argument"
	}
	return ""
}

// RejectText is the result of a call the person rejected, with their
// reason when given.
func RejectText(msg string) string {
	if msg = strings.TrimSpace(msg); msg != "" {
		return "tool call denied by the user: " + msg + "\nDo not retry the same call; follow the user's note or ask how to proceed."
	}
	return "tool call denied by the user. Do not retry it or try to achieve the same effect another way; ask the user how to proceed."
}

// ApplyPost applies a PostToolUse outcome to a result (never in place):
// Text replaces the text blocks (other blocks are kept, the new text
// where the first text block was), Append adds a text block, IsError
// marks the result failed.
func ApplyPost(res tool.Result, po hooks.PostOutcome) tool.Result {
	if po.Text != nil {
		var out []schema.Block
		done := false
		for _, b := range res.Content {
			if b.Type != schema.BlockText {
				out = append(out, b)
				continue
			}
			if !done {
				out = append(out, schema.Block{Type: schema.BlockText, Text: *po.Text})
				done = true
			}
		}
		if !done {
			out = append(out, schema.Block{Type: schema.BlockText, Text: *po.Text})
		}
		res.Content = out
	}
	if po.Append != "" {
		res.Content = append(slices.Clone(res.Content), schema.Block{Type: schema.BlockText, Text: po.Append})
	}
	res.IsError = res.IsError || po.IsError
	return res
}
