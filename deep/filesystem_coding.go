package deep

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
)

// mutating file tools and their path argument.
var mutating = map[string]bool{ToolWriteFile: true, ToolEditFile: true, ToolDelete: true, ToolApplyPatch: true}

// sameTurnWrite reports an earlier call of c's turn (same assistant
// message) that changes the file c changes.
func sameTurnWrite(ctx context.Context, c *agent.ToolCall) (path, other string) {
	if !mutating[c.Name] {
		return "", ""
	}
	pathsOf := func(name string, in json.RawMessage) []string {
		if name == ToolApplyPatch {
			ps := coding.PatchPaths(in)
			for i := range ps {
				ps[i] = cleanPath(ps[i])
			}
			return ps
		}
		var a struct {
			FilePath string `json:"file_path"`
			Path     string `json:"path"` // DialectCoding
		}
		_ = json.Unmarshal(in, &a)
		return []string{cleanPath(a.FilePath + a.Path)}
	}
	mine := pathsOf(c.Name, c.Input)
	p := strings.Join(mine, ", ")
	var msgs []schema.Message
	if rt := agent.RuntimeOf(ctx); rt != nil {
		msgs = rt.View.Messages
	}

	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != schema.RoleAssistant {
			continue
		}
		for _, b := range msgs[i].Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			if b.ToolCallID == c.ID {
				return p, other
			}
			if other == "" && mutating[b.ToolName] {
				for _, q := range pathsOf(b.ToolName, b.Input) {
					if slices.Contains(mine, q) {
						p, other = q, b.ToolCallID
						break
					}
				}
			}
		}
		return p, "" // c is not in the latest assistant message
	}
	return p, ""
}

func cleanInputPath(parts ...string) string {
	return cleanPath(strings.Join(parts, ""))
}

func (f *filesystem) gatePaths(dc durable.Ctx, callID string, op Operation, paths ...string) (tool.Result, bool, error) {
	for _, p := range paths {
		if r, ok, err := f.gate(dc, callID, op, p); !ok {
			return r, false, err
		}
	}
	return tool.Result{}, true, nil
}

// approvalTargets returns the backend paths a file tool call touches.
func (f *filesystem) approvalTargets(ctx context.Context, call *agent.ToolCall) (Operation, []string, error) {
	var a struct {
		FilePath string `json:"file_path"`
		Path     string `json:"path"`
		Patch    string `json:"patch"`
	}
	if err := json.Unmarshal(call.Input, &a); err != nil {
		return "", nil, err
	}
	workdir := ""
	if rt := agent.RuntimeOf(ctx); rt != nil {
		workdir = rt.Workdir
	}
	resolve := func(p string) string {
		if p == "" && workdir != "" {
			return cleanPath(filepath.ToSlash(workdir))
		}
		return f.path(tool.Call{Workdir: workdir}, p)
	}
	p := resolve(cleanInputPath(a.FilePath + a.Path))
	switch call.Name {
	case ToolWriteFile, ToolEditFile, ToolDelete:
		return OpWrite, []string{p}, nil
	case ToolReadFile:
		return OpRead, []string{p}, nil
	case ToolLs, ToolGlob, ToolGrep:
		return OpRead, []string{p}, nil
	case ToolApplyPatch:
		ops, err := coding.ParsePatch(a.Patch)
		if err != nil {
			return "", nil, err
		}
		var paths []string
		for _, op := range ops {
			for _, p := range []string{op.Path, op.MoveTo} {
				if p != "" {
					paths = append(paths, resolve(p))
				}
			}
		}
		return OpWrite, paths, nil
	}
	return "", nil, nil
}

// WrapTool offloads large results: the full text goes to
// /large_tool_results/<call id>, the model sees the path and a preview.
func (f *filesystem) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(dc durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		if op, paths, err := f.approvalTargets(dc, call); err == nil && op != "" {
			if r, ok, err := f.gatePaths(dc, call.ID, op, paths...); !ok {
				return agent.ToolOutcome{Result: r}, err
			}
		}
		if p, other := sameTurnWrite(dc, call); other != "" {
			// calls of one turn run in parallel: a second change to the same
			// file would lose one of them
			return agent.ToolOutcome{Result: errResult("%s is also changed by call %s of this turn; change it again after that call's result", p, other)}, nil
		}
		out, err := next(dc, call)
		if err == nil {
			out.Result = f.offloadResult(dc, out.Result)
		}
		if err != nil || f.cfg.OffloadTokens < 0 || call.Name == ToolReadFile {
			return out, err
		}
		var text strings.Builder
		for _, b := range out.Result.Content {
			if b.Type != schema.BlockText {
				return out, nil // multimodal results are not offloaded
			}
			text.WriteString(b.Text)
		}
		if tokens.Text(text.String()) <= int64(f.cfg.OffloadTokens) {
			return out, nil
		}
		p := "/large_tool_results/" + label(call.ID)
		data := []byte(text.String())
		if _, st := backend.Route(f.cfg.Backend, p).(stateBackend); st {
			e, err := fileUpdateEntry(map[string]*FileData{p: newFileData(data)})
			if err != nil {
				return out, nil
			}
			out.Entries = append(out.Entries, e)
		} else if err := f.cfg.Backend.Write(dc, p, data); err != nil {
			return out, nil // nowhere to put it: keep the result
		}
		lines := strings.SplitN(text.String(), "\n", 11)
		if len(lines) > 10 {
			lines = lines[:10]
		}
		for i := range lines {
			lines[i] = clip.Ellipsis(lines[i], 300)
		}
		out.Result.Content = []schema.Block{{Type: schema.BlockText, Text: fmt.Sprintf(
			"The result of %s was too large (%d bytes) and was saved to %s. First lines:\n%s\n...\nUse read_file with offset/limit or grep on %s to see more.",
			call.Name, text.Len(), p, strings.Join(lines, "\n"), p)}}
		return out, nil
	}
}

var _ agent.Middleware = (*filesystem)(nil)

// callScoped hands backends the running call (tool.CallFrom): a workspace
// backend resolves paths against its workdir and hidden paths.
type callScoped struct{ tool.Tool }

func (t callScoped) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	return t.Tool.Execute(tool.WithCall(ctx, c), c)
}

// coding reports the coding dialect (the engine's file tools).
func (f *filesystem) coding() bool { return f.cfg.Dialect == DialectCoding }

// show renders a path for the model: the coding dialect shows workspace
// paths relative to the workdir, like the engine's tools (mounts stay
// absolute).
func (f *filesystem) show(c tool.Call, p string) string {
	if !f.coding() || c.Workdir == "" {
		return p
	}
	root := cleanPath(filepath.ToSlash(c.Workdir))
	if p == root {
		return "."
	}
	if rel, ok := strings.CutPrefix(p, root+"/"); ok {
		return rel
	}
	return p
}

// path is a model-supplied path as a backend path: in the coding dialect a
// relative path is the workspace's (the call's workdir), so only absolute
// paths reach mounts like /task/ — as with the engine's tools.
func (f *filesystem) path(c tool.Call, p string) string {
	if f.coding() && c.Workdir != "" && !strings.HasPrefix(strings.TrimSpace(p), "/") {
		return cleanPath(path.Join(filepath.ToSlash(c.Workdir), p))
	}
	return cleanPath(p)
}

// CodingFileTools are the engine's file tools — read_file, write_file,
// edit_file, apply_patch, list_dir, glob, grep in the coding dialect — served by this
// package's implementation over the call's workspace (coding.WorkspaceWith:
// workdir, hidden state dir, mounts). Mounted paths run in the engine even
// for remote environments (tool.LocalRouter), like the coding tools did.
func CodingFileTools(ms ...coding.Mount) []tool.Tool {
	f := Filesystem(FilesystemConfig{Backend: coding.WorkspaceWith(ms...), Dialect: DialectCoding, OffloadTokens: -1,
		Tools: []string{ToolLs, ToolReadFile, ToolWriteFile, ToolEditFile, ToolApplyPatch, ToolGlob, ToolGrep}}).(*filesystem)
	out := make([]tool.Tool, 0, len(f.tools))
	for _, t := range f.tools {
		out = append(out, mountedTool{t, ms})
	}
	return out
}

// CodingTools is the engine's whole coding tool set: CodingFileTools plus
// bash and todo_write (coding.ShellTools).
func CodingTools(ms ...coding.Mount) []tool.Tool {
	return append(CodingFileTools(ms...), coding.ShellTools()...)
}

// mountedTool notes the mounts in the description and routes calls on
// mounted paths to the engine.
type mountedTool struct {
	tool.Tool
	ms []coding.Mount
}

func (t mountedTool) Spec() tool.Spec {
	sp := t.Tool.Spec()
	sp.Description += coding.MountsNote(t.ms)
	return sp
}

func (t mountedTool) RunsLocally(input json.RawMessage) bool {
	var ps []string
	if t.Spec().Name == ToolApplyPatch { // local only when every file is mounted
		ps = coding.PatchPaths(input)
	} else {
		var in struct{ Path string }
		_ = json.Unmarshal(input, &in)
		ps = []string{in.Path}
	}
	for _, p := range ps {
		if !t.mounted(strings.TrimSpace(p)) {
			return false
		}
	}
	return len(ps) > 0
}

func (t mountedTool) mounted(p string) bool {
	for _, m := range t.ms {
		if root := strings.TrimSuffix(m.Prefix, "/"); strings.HasPrefix(p, "/") && (cleanPath(p) == root || under(cleanPath(p), root)) {
			return true
		}
	}
	return false
}
