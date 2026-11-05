package middleware

import "github.com/threads3/framework/runtime"

// The hooks each built-in implements, checked at compile time: a hook
// method whose signature drifts from its interface fails the build here
// instead of silently never running.
var (
	_ runtime.BeforeAgentHook    = KeywordReply{}
	_ runtime.BeforeModelHook    = ModelLimit{}
	_ runtime.BeforeModelHook    = (*ToolSelector)(nil)
	_ runtime.BeforeModelHook    = TruncateArgs{}
	_ runtime.BeforeModelHook    = ClearToolResults{}
	_ runtime.BeforeModelHook    = UnsupportedContent{}
	_ runtime.BeforeModelHook    = DynamicPrompt{}
	_ runtime.BeforeModelHook    = CompactTool{}
	_ runtime.MiddlewarePrompt   = CompactTool{}
	_ runtime.MiddlewareTools    = CompactTool{}
	_ runtime.WrapToolCallHook   = ToolLimit{}
	_ runtime.WrapToolCallHook   = ToolRetry{}
	_ runtime.AfterModelHook     = (*Rubric)(nil)
	_ runtime.AfterModelHook     = ReplyCheck{}
	_ runtime.AfterModelHook     = ReplyRedact{}
	_ runtime.BeforeModelHook    = PII{}
	_ runtime.AfterModelHook     = PII{}
	_ runtime.FailModer          = PII{}
	_ runtime.AfterAgentHook     = RunNotify{}
	_ runtime.BeforeToolCallHook = (*Guard)(nil)
	_ runtime.AfterToolCallHook  = (*Guard)(nil)
	_ runtime.StatefulMiddleware = ModelLimit{}
	_ runtime.FailModer          = ReplyRedact{}
	_ runtime.Placer             = ToolRetry{}
	_ runtime.Requirer           = CompactTool{}
)

// Built-in placements: Stack (and govern.Config.Build) order the
// built-ins by these.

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

// PII masks last among the shapers' after_model (after redaction) and
// shapes the request like the context middleware.
func (PII) Placement() runtime.Placement {
	return runtime.Placement{Phase: runtime.PhaseShape, After: []string{"reply_redact", "reply_check", "rubric"}}
}

// A failing budget or redaction must not let the call through.

func (ModelLimit) FailMode() runtime.FailMode  { return runtime.FailClosed }
func (ReplyRedact) FailMode() runtime.FailMode { return runtime.FailClosed }
func (PII) FailMode() runtime.FailMode         { return runtime.FailClosed }

// Permissions the built-ins exercise through the engine (see
// runtime.Permission); govern.Config.CheckPermissions checks them against a grant.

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
