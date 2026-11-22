package engine

import (
	"context"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/schema"
)

// lifecycleRunner is a hook runner that also runs lifecycle events
// (UserPromptSubmit / SessionStart / Stop). *hooks.Runner implements it;
// declarative policy runners (DefinitionHooks) do not — they are tool
// policies only.
type lifecycleRunner interface {
	RunEvent(ctx context.Context, event string, in hooks.Input) hooks.PreOutcome
}

// runLifecycle fires one lifecycle hook event. The outcome of
// SessionStart/Stop is ignored (informational); UserPromptSubmit's is
// checked by Submit.
func (e *Engine) runLifecycle(ctx context.Context, event string, in hooks.Input) hooks.PreOutcome {
	if lr, ok := e.hooks().(lifecycleRunner); ok {
		return lr.RunEvent(ctx, event, in)
	}
	return hooks.PreOutcome{}
}

func (m mergedHooks) RunEvent(ctx context.Context, event string, in hooks.Input) hooks.PreOutcome {
	var out hooks.PreOutcome
	for _, r := range []HookRunner{m.a, m.b} {
		lr, ok := r.(lifecycleRunner)
		if !ok {
			continue
		}
		o := lr.RunEvent(ctx, event, in)
		out.Traces = append(out.Traces, o.Traces...)
		if o.Decision > out.Decision {
			out.Decision, out.Reason = o.Decision, o.Reason
		}
	}
	return out
}

// promptHookText is the user text shown to UserPromptSubmit hooks.
func promptHookText(blocks []schema.Block) string {
	return schema.Text(blocks)
}

// checkPromptSubmit runs UserPromptSubmit hooks; a deny verdict blocks
// the prompt.
func (e *Engine) checkPromptSubmit(ctx context.Context, def agent.Definition, taskID string, blocks []schema.Block) error {
	out := e.runLifecycle(ctx, hooks.EventUserPromptSubmit, hooks.Input{
		TaskID: taskID, Workdir: def.Workdir, Prompt: promptHookText(blocks)})
	if out.Decision == hooks.DecDeny {
		reason := out.Reason
		if reason == "" {
			reason = "blocked by a UserPromptSubmit hook"
		}
		return schema.Errorf(schema.CodePolicyDenied, "%s", reason)
	}
	return nil
}
