package deep

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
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
	prefixes := []string{"/large_tool_results", "/conversation_history"}
	routes := map[string]Backend{}
	for _, prefix := range prefixes {
		routes[prefix] = state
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
		prefixes = append(prefixes, root)
	}
	return &readOnlyWorkspaceBackend{
		Backend:   CompositeBackend(base, routes),
		base:      base,
		state:     state,
		artifacts: slices.Clone(prefixes),
	}
}

// readOnlyWorkspaceBackend preserves optional capabilities of the wrapped
// workspace backend while using the composite namespace for ordinary file
// operations. The explicit wrappers matter because embedding the Backend
// interface promotes only the required methods, not optional capabilities
// such as windowed reads or native grep.
type readOnlyWorkspaceBackend struct {
	Backend
	base      Backend
	state     Backend
	artifacts []string
}

// artifactPath reports whether p is in a framework bookkeeping namespace
// routed to thread state. These namespaces shadow same-named workspace paths
// by design; ordinary paths outside them must keep the base backend's native
// behavior.
func (b *readOnlyWorkspaceBackend) artifactPath(p string) bool {
	for _, prefix := range b.artifacts {
		if under(p, prefix) {
			return true
		}
	}
	return false
}

// routesToState lets the filesystem's atomic offload paths recognize state
// routing through this wrapper. Without this hook they would only see the
// wrapper type, miss the composite's route table, and write thread-state
// entries directly instead of atomically with the model reply.
func (b *readOnlyWorkspaceBackend) routesToState(p string) bool {
	if b.artifactPath(p) {
		return true
	}
	_, state := backend.Route(b.base, p).(stateBackend)
	return state
}

// artifactSearchDirs returns the thread-state directories overlapping a grep
// root, plus whether the root itself lies inside an artifact namespace. In
// the latter case the workspace backend must not be searched at all: the
// composite namespace shadows it for the whole query.
func (b *readOnlyWorkspaceBackend) artifactSearchDirs(dir string) (dirs []string, inside bool) {
	dir = cleanPath(dir)
	for _, prefix := range b.artifacts {
		if under(dir, prefix) {
			return []string{dir}, true
		}
		if under(prefix, dir) {
			dirs = append(dirs, prefix)
		}
	}
	slices.Sort(dirs)
	return slices.Compact(dirs), false
}

// ReadLines preserves windowed reads of the composite backend (and through
// it, of the underlying workspace) for ordinary files.
func (b *readOnlyWorkspaceBackend) ReadLines(ctx context.Context, p string, offset, limit int) (Lines, error) {
	if lr, ok := b.Backend.(LineReader); ok {
		return lr.ReadLines(ctx, p, offset, limit)
	}
	return Lines{}, ErrUnsupported
}

// IsDirectory preserves the composite backend's exact directory probe. The
// explicit forwarder is needed because the embedded Backend interface does
// not advertise this optional capability.
func (b *readOnlyWorkspaceBackend) IsDirectory(ctx context.Context, p string) (bool, error) {
	probe, ok := b.Backend.(interface {
		IsDirectory(context.Context, string) (bool, error)
	})
	if !ok {
		return false, ErrUnsupported
	}
	return probe.IsDirectory(ctx, p)
}

// IsSymlink preserves the composite backend's exact symlink probe for the
// same reason as IsDirectory.
func (b *readOnlyWorkspaceBackend) IsSymlink(ctx context.Context, p string) (bool, error) {
	probe, ok := b.Backend.(interface {
		IsSymlink(context.Context, string) (bool, error)
	})
	if !ok {
		return false, ErrUnsupported
	}
	return probe.IsSymlink(ctx, p)
}

// Grep delegates workspace searches to the base backend's native capability
// and separately searches only the overlapping thread-state artifact
// namespaces. Without this split, the composite mount points force the grep
// tool into its portable fallback scanner; that fallback intentionally skips
// very large files, whereas sandbox backends can search them remotely.
func (b *readOnlyWorkspaceBackend) Grep(ctx context.Context, q GrepQuery) ([]GrepMatch, error) {
	dirs, inside := b.artifactSearchDirs(q.Dir)
	var out []GrepMatch
	if !inside {
		g, ok := b.base.(Grepper)
		if !ok {
			// Keep the pre-existing portable fallback for backends without a
			// native search. Returning unsupported lets filesystem.grep scan
			// the composite namespace exactly as it did before this wrapper.
			return nil, ErrUnsupported
		}
		ms, err := g.Grep(ctx, q)
		if err != nil {
			return nil, err
		}
		for _, m := range ms {
			// Native workspace search can see a physical directory that happens
			// to share a reserved artifact name. Those physical paths are
			// logically shadowed by thread state in this backend.
			if !b.artifactPath(m.Path) {
				out = append(out, m)
			}
		}
	}

	seen := map[string]bool{}
	for _, m := range out {
		seen[grepMatchKey(m)] = true
	}
	for _, dir := range dirs {
		if q.Max > 0 && len(out) >= q.Max {
			break
		}
		remaining := 0
		if q.Max > 0 {
			remaining = q.Max - len(out)
		}
		ms, err := b.grepState(ctx, q, dir, remaining)
		if err != nil {
			return nil, err
		}
		for _, m := range ms {
			key := grepMatchKey(m)
			if !seen[key] {
				seen[key] = true
				out = append(out, m)
			}
		}
	}
	return out, ctx.Err()
}

// grepMatchKey identifies one occurrence of a matching line. The line number
// is part of the key: duplicate text on different lines is a distinct match.
func grepMatchKey(m GrepMatch) string {
	return m.Path + "\x00" + m.Text + "\x00" + strconv.Itoa(m.Line)
}

// grepState scans the small, thread-local artifact backend. Artifact content
// is already held in the durable thread state, so the 4 MiB portable fallback
// limit for workspace files is neither needed nor appropriate here.
func (b *readOnlyWorkspaceBackend) grepState(ctx context.Context, q GrepQuery, dir string, max int) ([]GrepMatch, error) {
	re, err := regexp.Compile(q.Pattern)
	if err != nil {
		return nil, err
	}
	files, err := b.state.List(ctx, dir, true)
	if err != nil {
		return nil, err
	}
	var out []GrepMatch
	for _, fi := range files {
		if fi.IsDir || !b.artifactPath(fi.Path) || !grepStateGlob(q.Glob, fi.Path) || max > 0 && len(out) >= max {
			continue
		}
		data, err := b.state.Read(ctx, fi.Path)
		if err != nil {
			continue
		}
		coding.MatchLines(data, re, func(n int, line string) bool {
			if max > 0 && len(out) >= max {
				return false
			}
			out = append(out, GrepMatch{Path: fi.Path, Line: n, Text: line})
			return max <= 0 || len(out) < max
		})
	}
	return out, nil
}

// grepStateGlob mirrors the filesystem grep tool's glob convenience: a glob
// may match the slash-relative path or only the file's base name.
func grepStateGlob(glob, p string) bool {
	return glob == "" || coding.MatchGlob(glob, strings.TrimPrefix(p, "/")) || coding.MatchGlob(glob, p[strings.LastIndex(p, "/")+1:])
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
