package deep

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/threads3/threads3/agentkit"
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
func sameTurnWrite(c *agentkit.ToolCall) (path, other string) {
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
	msgs := agentkit.Messages.Shared(c.State) // read only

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

// WrapToolCall offloads large results: the full text goes to
// /large_tool_results/<call id>, the model sees the path and a preview.
func (f *filesystem) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	if p, other := sameTurnWrite(c); other != "" {
		// calls of one turn run in parallel: a second change to the same
		// file would lose one of them
		return errResult("%s is also changed by call %s of this turn; change it again after that call's result", p, other), nil
	}
	res, err := next(ctx, c)
	if err == nil {
		res = f.offloadResult(ctx, res)
	}
	if err != nil || f.cfg.OffloadTokens < 0 || c.Name == ToolReadFile {
		return res, err
	}
	var text strings.Builder
	for _, b := range res.Content {
		if b.Type != schema.BlockText {
			return res, nil // multimodal results are not offloaded
		}
		text.WriteString(b.Text)
	}
	if tokens.Text(text.String()) <= int64(f.cfg.OffloadTokens) {
		return res, nil
	}
	p := "/large_tool_results/" + label(c.ID)
	if err := f.cfg.Backend.Write(ctx, p, []byte(text.String())); err != nil {
		return res, nil // nowhere to put it: keep the result
	}
	lines := strings.SplitN(text.String(), "\n", 11)
	if len(lines) > 10 {
		lines = lines[:10]
	}
	for i := range lines {
		lines[i] = clip.Ellipsis(lines[i], 300)
	}
	res.Content = []schema.Block{{Type: schema.BlockText, Text: fmt.Sprintf(
		"The result of %s was too large (%d bytes) and was saved to %s. First lines:\n%s\n...\nUse read_file with offset/limit or grep on %s to see more.",
		c.Name, text.Len(), p, strings.Join(lines, "\n"), p)}}
	return res, nil
}

var (
	_ agentkit.ToolProvider     = (*filesystem)(nil)
	_ agentkit.WrapToolCallHook = (*filesystem)(nil)
	_ agentkit.PromptProvider   = (*filesystem)(nil)
	_ agentkit.ChannelProvider  = (*filesystem)(nil)
)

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
