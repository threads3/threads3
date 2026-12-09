package deep

import (
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/tool"
)

// readOnlyFileTools are the canonical filesystem tools that only inspect the
// workspace. execute is deliberately absent: even a command intended as
// read-only is arbitrary code execution, so it cannot be proven read-only
// from the tool declaration. apply_patch and the individual write tools are
// absent for the same reason.
var readOnlyFileTools = map[string]bool{
	ToolLs:       true,
	ToolReadFile: true,
	ToolGlob:     true,
	ToolGrep:     true,
}

// restrictReadOnlyFileTools intersects the configured filesystem allowlist
// with the read-only operations. nil means the filesystem's normal default
// allowlist, so start from FileTools in that case. This function never adds a
// read-only tool the host explicitly removed; ReadOnly is a restriction, not
// an expansion of capability.
func restrictReadOnlyFileTools(configured []string) []string {
	if configured == nil {
		configured = FileTools
	}
	out := make([]string, 0, len(configured))
	for _, name := range configured {
		if readOnlyFileTools[name] {
			out = append(out, name)
		}
	}
	return out
}

// filterReadOnlyTools removes tools whose declared effect is not read-only.
// The filter applies even when the host explicitly supplied the sub-agent's
// tool list: ReadOnly is a safety contract, not merely a default selection.
// Tool effects are declarations, so this is the same trust boundary as the
// policy package; a tool that misrepresents a write as read-only is outside
// what the framework can detect generically.
func filterReadOnlyTools(tools []tool.Tool) []tool.Tool {
	return slices.DeleteFunc(slices.Clone(tools), func(t tool.Tool) bool {
		return t == nil || t.Spec().Effect != tool.EffectReadOnly
	})
}

// readOnlyBackend wraps the workspace backend so framework bookkeeping paths
// resolve to thread state instead of real workspace files. Read-only file
// tools can trigger these writes indirectly: a large grep result is offloaded,
// compaction archives old messages, and binary offload stores media. Keeping
// them in StateBackend preserves those context-management features without
// violating the workspace read-only contract. The routes intentionally win
// over any routes already present in base because ReadOnly is a safety
// boundary, not merely a storage preference.
func readOnlyBackend(base Backend, blobRoot string, offloadBinary bool) Backend {
	if base == nil {
		base = StateBackend()
	}
	state := StateBackend()
	routes := map[string]Backend{
		"/large_tool_results/":   state,
		"/conversation_history/": state,
	}
	if offloadBinary {
		// BlobRoot is configurable, unlike the two fixed bookkeeping prefixes.
		// Route it only when binary offload is enabled; otherwise a legitimate
		// workspace directory with that name must remain visible to inspection.
		root := cleanPath(blobRoot)
		if blobRoot == "" {
			root = "/blobs"
		}
		routes[root] = state
	}
	return CompositeBackend(base, routes)
}

// readOnlyMiddleware is defense in depth for declarative read-only
// sub-agents. Tool and filesystem allowlists should already hide mutating
// capabilities, but middleware-provided or otherwise unexpectedly resolved
// tools still pass through this final check before execution.
type readOnlyMiddleware struct{}

func (readOnlyMiddleware) Name() string { return "read_only_subagent" }

// WrapTool denies every declared state-changing or executable effect. Unlike
// an approval policy there is no ask path: a read-only sub-agent must never
// become writable merely because the parent agent is in auto/yolo mode or a
// human would have approved the parent call.
func (readOnlyMiddleware) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		// task is declared read-only because delegation itself only waits for a
		// report, but the selected child agent may own writable tools. A generic
		// read-only boundary cannot prove which nested agent a dynamic task call
		// will choose, so recursive delegation is denied conservatively.
		if call.Name == "task" {
			text := "tool call denied by read-only sub-agent: recursive task delegation may use writable child agents"
			return agent.ToolOutcome{Result: tool.TextResult(text, true)}, nil
		}
		if call.Tool != nil && call.Tool.Spec().Effect != tool.EffectReadOnly {
			text := "tool call denied by read-only sub-agent: " + call.Name + " is not read-only"
			return agent.ToolOutcome{Result: tool.TextResult(text, true)}, nil
		}
		return next(c, call)
	}
}
