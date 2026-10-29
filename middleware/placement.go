package middleware

import "github.com/threads3/framework/runtime"

// Built-in placements: Config.Build and Stack order the built-ins by
// these (the same order Config.Build always had).

func (KeywordReply) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseGuard}
}
func (*Guard) Placement() runtime.Placement     { return runtime.Placement{Phase: runtime.PhaseGuard} }
func (ModelLimit) Placement() runtime.Placement { return runtime.Placement{Phase: runtime.PhaseBudget} }
func (CompactTool) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseCapability}
}
func (*ToolSelector) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseContext}
}
func (TruncateArgs) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseContext, After: []string{"tool_selector"}}
}
func (ClearToolResults) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseContext, After: []string{"truncate_args"}}
}
func (UnsupportedContent) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseContext, After: []string{"clear_tool_results"}}
}
func (DynamicPrompt) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseContext}
}

// a blocked call is never retried: the limit sits outside the retry
func (ToolLimit) Placement() runtime.Placement { return runtime.Placement{Phase: runtime.PhaseTool} }
func (ToolRetry) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseTool, After: []string{"tool_limit"}}
}

// after_model runs last to first: redaction runs before the check, the
// check before the grader
func (*Rubric) Placement() runtime.Placement { return runtime.Placement{Phase: runtime.PhaseShape} }
func (ReplyCheck) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseShape, After: []string{"rubric"}}
}
func (ReplyRedact) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseShape, After: []string{"reply_check", "rubric"}}
}
func (RunNotify) Placement() runtime.Placement { return runtime.Placement{Phase: runtime.PhaseObserve} }

// A failing budget or redaction must not let the call through.

func (ModelLimit) FailMode() runtime.FailMode  { return runtime.FailClosed }
func (ReplyRedact) FailMode() runtime.FailMode { return runtime.FailClosed }

// Permissions the built-ins exercise through the engine (see
// runtime.Permission); Config.CheckPermissions checks them against a grant.

func (KeywordReply) Requires() []runtime.Permission {
	return []runtime.Permission{runtime.PermFinishRun}
}
func (ModelLimit) Requires() []runtime.Permission { return []runtime.Permission{runtime.PermFinishRun} }
func (ReplyCheck) Requires() []runtime.Permission {
	return []runtime.Permission{runtime.PermRejectReply}
}
func (*Rubric) Requires() []runtime.Permission { return []runtime.Permission{runtime.PermRejectReply} }
func (ReplyRedact) Requires() []runtime.Permission {
	return []runtime.Permission{runtime.PermEditReply}
}
func (CompactTool) Requires() []runtime.Permission {
	return []runtime.Permission{runtime.PermHistoryEdit}
}
func (RunNotify) Requires() []runtime.Permission { return []runtime.Permission{runtime.PermNetwork} }
