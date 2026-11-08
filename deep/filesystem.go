package deep

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

// File tool names (Deep Agents' harness tools).
const (
	ToolLs        = "ls"
	ToolReadFile  = "read_file"
	ToolWriteFile = "write_file"
	ToolEditFile  = "edit_file"
	ToolDelete    = "delete"
	ToolGlob      = "glob"
	ToolGrep      = "grep"
	ToolExecute   = "execute"
)

// FileTools are every file tool, in the order they are offered.
var FileTools = []string{ToolLs, ToolReadFile, ToolWriteFile, ToolEditFile, ToolDelete, ToolGlob, ToolGrep, ToolExecute}

// Operation is what a permission rule governs.
type Operation string

const (
	OpRead  Operation = "read"  // ls, read_file, glob, grep
	OpWrite Operation = "write" // write_file, edit_file, delete
)

// Permission is one filesystem permission rule (Deep Agents'
// permissions): the first rule whose operations and paths (globs, "**"
// spans directories) match decides; without a match the operation is
// allowed. Rules apply to the file tools, not to execute.
type Permission struct {
	Operations []Operation
	Paths      []string
	// Deny refuses; Ask pauses for a human decision (Deep Agents'
	// filesystem permission interrupts); otherwise the rule allows.
	Deny bool
	Ask  bool
}

// AskFor builds a rule that pauses matching operations for approval.
func AskFor(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths, Ask: true}
}

// Allow and Deny build permission rules.
func Allow(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths}
}
func Deny(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths, Deny: true}
}

// Read, Write and ReadWrite are operation sets for Allow / Deny.
var (
	Read      = []Operation{OpRead}
	Write     = []Operation{OpWrite}
	ReadWrite = []Operation{OpRead, OpWrite}
)

// matchPath reports whether virtual path p matches glob pattern pat
// ("/workspace/**" also matches "/workspace" itself).
func matchPath(pat, p string) bool {
	pat = cleanPath(pat)
	if strings.HasSuffix(pat, "/**") && p == strings.TrimSuffix(pat, "/**") {
		return true
	}
	return coding.MatchGlob(strings.TrimPrefix(pat, "/"), strings.TrimPrefix(p, "/"))
}

// allowed applies rules to op on p.
func allowed(rules []Permission, op Operation, p string) bool {
	ok, ask := decide(rules, op, p)
	return ok && !ask
}

// decide is the first matching rule's verdict: allowed, and whether it
// needs a human decision first.
func decide(rules []Permission, op Operation, p string) (ok, ask bool) {
	for _, r := range rules {
		if !slices.Contains(r.Operations, op) {
			continue
		}
		for _, pat := range r.Paths {
			if matchPath(pat, p) {
				return !r.Deny, r.Ask && !r.Deny
			}
		}
	}
	return true, false
}

// FilesystemConfig configures Filesystem.
type FilesystemConfig struct {
	// Backend keeps the files (nil = StateBackend).
	Backend Backend
	// Tools is an allowlist of file tools (nil = all; read_file is always
	// included). delete and execute are dropped when the backend cannot
	// delete / execute.
	Tools []string
	// Permissions are checked in order on every file operation.
	Permissions []Permission
	// OffloadTokens: tool results larger than this (default 20000 tokens,
	// ~4 bytes each; < 0 = never) are written to /large_tool_results/ and
	// replaced by the path and a preview of the first lines.
	OffloadTokens int
}

type filesystem struct {
	cfg   FilesystemConfig
	tools []tool.Tool
}

// Filesystem gives the agent file tools over a backend, governed by
// permission rules, and offloads large tool results to files (Deep Agents'
// FilesystemMiddleware). It is required scaffolding of the deep stack;
// pass a Filesystem with other settings to replace the default.
func Filesystem(cfg FilesystemConfig) agentkit.Middleware {
	if cfg.Backend == nil {
		cfg.Backend = StateBackend()
	}
	if cfg.OffloadTokens == 0 {
		cfg.OffloadTokens = 20000
	}
	f := &filesystem{cfg: cfg}
	want := func(name string) bool {
		return name == ToolReadFile || cfg.Tools == nil || slices.Contains(cfg.Tools, name)
	}
	_, canExec := cfg.Backend.(Executor)
	for _, t := range f.all() {
		name := t.Spec().Name
		if !want(name) || (name == ToolExecute && !canExec) {
			continue
		}
		f.tools = append(f.tools, t)
	}
	return f
}

func (*filesystem) Name() string                  { return NameFilesystem }
func (f *filesystem) Tools() []tool.Tool          { return f.tools }
func (*filesystem) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{Files} }
func (f *filesystem) has(name string) bool {
	return slices.ContainsFunc(f.tools, func(t tool.Tool) bool { return t.Spec().Name == name })
}
func (f *filesystem) can(op Operation, p string) bool { return allowed(f.cfg.Permissions, op, p) }

// gate checks op on p, pausing for approval when an Ask rule matches
// (approve proceeds, reject answers with the reviewer's message).
func (f *filesystem) gate(ctx context.Context, op Operation, p string) (tool.Result, bool, error) {
	ok, ask := decide(f.cfg.Permissions, op, p)
	if !ok {
		return denied(op, p), false, nil
	}
	if !ask {
		return tool.Result{}, true, nil
	}
	call := fmt.Sprintf("%s:%s", op, p)
	if c, ok := agentkit.CurrentToolCall(ctx); ok {
		call = c
	}
	d, err := kernel.InterruptAs[agentkit.Decision](ctx, agentkit.ApprovalRequest{CallID: call, Tool: "filesystem",
		Description: fmt.Sprintf("%s access to %s needs approval", op, p), Allowed: []agentkit.DecisionType{agentkit.Approve, agentkit.Reject}})
	if err != nil {
		return tool.Result{}, false, err
	}
	if d.Type != agentkit.Approve {
		agentkit.DenyTool(ctx)
		return tool.TextResult(strings.TrimSpace(fmt.Sprintf("permission denied by the reviewer: %s access to %s. %s", op, p, d.Message)), true), false, nil
	}
	return tool.Result{}, true, nil
}

func (f *filesystem) SystemPrompt(kernel.State) string {
	var names []string
	for _, t := range f.tools {
		names = append(names, "`"+t.Spec().Name+"`")
	}
	p := "## Files\nYou have a file system (absolute paths starting with /) with " + strings.Join(names, ", ") +
		". Use ls, glob and grep to find files, read_file before editing, and edit_file/write_file to save work. Keep long notes, plans and intermediate results in files instead of the conversation."
	if f.has(ToolExecute) {
		p += " Run shell commands (tests, builds, scripts) with execute."
	}
	if f.cfg.OffloadTokens > 0 {
		p += " Very large tool results are saved under /large_tool_results/; read or grep them when you need more than the preview."
	}
	return p
}

func denied(op Operation, p string) tool.Result {
	return tool.TextResult(fmt.Sprintf("permission denied: %s access to %s is not allowed", op, p), true)
}

func errResult(format string, args ...any) tool.Result {
	return tool.TextResult(fmt.Sprintf(format, args...), true)
}

type pathIn struct {
	Path string `json:"path,omitempty" desc:"absolute directory path (default /)"`
}

type fileIn struct {
	FilePath string `json:"file_path" desc:"absolute file path, e.g. /notes/plan.md"`
}

type readIn struct {
	FilePath string `json:"file_path" desc:"absolute file path"`
	Offset   int    `json:"offset,omitempty" desc:"first line to read (1-based)"`
	Limit    int    `json:"limit,omitempty" desc:"number of lines (default 2000)"`
}

type writeIn struct {
	FilePath string `json:"file_path" desc:"absolute file path"`
	Content  string `json:"content" desc:"the whole new content"`
}

type editIn struct {
	FilePath   string `json:"file_path" desc:"absolute file path"`
	OldString  string `json:"old_string" desc:"exact text to replace (must be unique unless replace_all)"`
	NewString  string `json:"new_string" desc:"replacement text"`
	ReplaceAll bool   `json:"replace_all,omitempty" desc:"replace every occurrence"`
}

type globIn struct {
	Pattern string `json:"pattern" desc:"glob, ** spans directories, e.g. **/*.md"`
	Path    string `json:"path,omitempty" desc:"directory to search (default /)"`
}

type grepIn struct {
	Pattern    string `json:"pattern" desc:"regular expression (RE2)"`
	Path       string `json:"path,omitempty" desc:"directory to search (default /)"`
	Glob       string `json:"glob,omitempty" desc:"only files matching this glob"`
	OutputMode string `json:"output_mode,omitempty" enum:"files_with_matches,content,count" desc:"files_with_matches (default), content (matching lines) or count"`
}

type execIn struct {
	Command        string `json:"command" desc:"shell command"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty" desc:"default 120"`
}

func (f *filesystem) all() []tool.Tool {
	b := f.cfg.Backend
	ro := tool.EffectReadOnly
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: ToolLs, Version: "1", Effect: ro, Description: "List a directory: entries with size and modification time; directories end with /."},
			func(ctx context.Context, _ tool.Call, in pathIn) (tool.Result, error) {
				dir := cleanPath(in.Path)
				if r, ok, err := f.gate(ctx, OpRead, dir); !ok {
					return r, err
				}
				entries, err := b.List(ctx, dir, false)
				if err != nil {
					return errResult("ls %s: %v", dir, err), nil
				}
				var out strings.Builder
				for _, e := range entries {
					if !f.can(OpRead, e.Path) {
						continue
					}
					if e.IsDir {
						fmt.Fprintf(&out, "%s/\n", e.Path)
					} else {
						fmt.Fprintf(&out, "%s\t%d\t%s\n", e.Path, e.Size, e.ModTime.Format(time.RFC3339))
					}
				}
				if out.Len() == 0 {
					return tool.TextResult("(empty)", false), nil
				}
				return tool.TextResult(strings.TrimRight(out.String(), "\n"), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolReadFile, Version: "1", Effect: ro, Description: "Read a file with line numbers (offset/limit for large files). Images and PDFs are returned as such."},
			func(ctx context.Context, _ tool.Call, in readIn) (tool.Result, error) {
				p := cleanPath(in.FilePath)
				if r, ok, err := f.gate(ctx, OpRead, p); !ok {
					return r, err
				}
				data, err := b.Read(ctx, p)
				if errors.Is(err, fs.ErrNotExist) {
					return errResult("%s does not exist", p), nil
				}
				if err != nil {
					return errResult("read %s: %v", p, err), nil
				}
				return coding.FormatRead(data, p, in.Offset, in.Limit), nil
			}),
		tool.Typed(tool.Spec{Name: ToolWriteFile, Version: "1", Effect: tool.EffectWorkspaceWrite, Idempotent: true, Description: "Create a file or replace its whole content."},
			func(ctx context.Context, _ tool.Call, in writeIn) (tool.Result, error) {
				p := cleanPath(in.FilePath)
				if r, ok, err := f.gate(ctx, OpWrite, p); !ok {
					return r, err
				}
				if err := b.Write(ctx, p, []byte(in.Content)); err != nil {
					return errResult("write %s: %v", p, err), nil
				}
				return tool.TextResult(fmt.Sprintf("wrote %s (%d bytes)", p, len(in.Content)), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolEditFile, Version: "1", Effect: tool.EffectWorkspaceWrite, Description: "Replace exact text in a file (old_string must be unique unless replace_all)."},
			func(ctx context.Context, _ tool.Call, in editIn) (tool.Result, error) {
				p := cleanPath(in.FilePath)
				if r, ok, err := f.gate(ctx, OpWrite, p); !ok {
					return r, err
				}
				data, err := b.Read(ctx, p)
				if errors.Is(err, fs.ErrNotExist) {
					return errResult("%s does not exist", p), nil
				}
				if err != nil {
					return errResult("read %s: %v", p, err), nil
				}
				out, n, fail := coding.ApplyEdit(data, p, in.OldString, in.NewString, in.ReplaceAll)
				if fail != nil {
					return *fail, nil
				}
				if err := b.Write(ctx, p, out); err != nil {
					return errResult("write %s: %v", p, err), nil
				}
				return tool.TextResult(fmt.Sprintf("edited %s (%d replacement(s))", p, n), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolDelete, Version: "1", Effect: tool.EffectWorkspaceWrite, Idempotent: true, Description: "Delete a file, or a directory and everything in it."},
			func(ctx context.Context, _ tool.Call, in fileIn) (tool.Result, error) {
				p := cleanPath(in.FilePath)
				if r, ok, err := f.gate(ctx, OpWrite, p); !ok {
					return r, err
				}
				if err := b.Delete(ctx, p); err != nil {
					return errResult("delete %s: %v", p, err), nil
				}
				return tool.TextResult("deleted "+p, false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolGlob, Version: "1", Effect: ro, Description: "Find files by glob pattern (** spans directories)."},
			func(ctx context.Context, _ tool.Call, in globIn) (tool.Result, error) {
				dir := cleanPath(in.Path)
				files, err := f.readable(ctx, dir)
				if err != nil {
					return errResult("glob: %v", err), nil
				}
				var out []string
				for _, fi := range files {
					if coding.MatchGlob(in.Pattern, strings.TrimPrefix(strings.TrimPrefix(fi.Path, dir), "/")) || coding.MatchGlob(strings.TrimPrefix(in.Pattern, "/"), strings.TrimPrefix(fi.Path, "/")) {
						out = append(out, fi.Path)
					}
				}
				if len(out) == 0 {
					return tool.TextResult("no files match", false), nil
				}
				return tool.TextResult(strings.Join(out, "\n"), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolGrep, Version: "1", Effect: ro, Description: "Search file contents with a regular expression."},
			func(ctx context.Context, _ tool.Call, in grepIn) (tool.Result, error) {
				re, err := regexp.Compile(in.Pattern)
				if err != nil {
					re = regexp.MustCompile(regexp.QuoteMeta(in.Pattern))
				}
				dir := cleanPath(in.Path)
				files, err := f.readable(ctx, dir)
				if err != nil {
					return errResult("grep: %v", err), nil
				}
				var out strings.Builder
				hits := 0
				for _, fi := range files {
					if in.Glob != "" && !coding.MatchGlob(in.Glob, strings.TrimPrefix(fi.Path, "/")) && !coding.MatchGlob(in.Glob, fi.Path[strings.LastIndex(fi.Path, "/")+1:]) {
						continue
					}
					data, err := b.Read(ctx, fi.Path)
					if err != nil || isBinary(data) {
						continue
					}
					n := 0
					for i, line := range strings.Split(string(data), "\n") {
						if !re.MatchString(line) {
							continue
						}
						n++
						if in.OutputMode == "content" {
							fmt.Fprintf(&out, "%s:%d:%s\n", fi.Path, i+1, clipLine(line))
						}
					}
					if n == 0 {
						continue
					}
					hits++
					switch in.OutputMode {
					case "count":
						fmt.Fprintf(&out, "%s:%d\n", fi.Path, n)
					case "content":
					default:
						fmt.Fprintf(&out, "%s\n", fi.Path)
					}
				}
				if hits == 0 {
					return tool.TextResult("no matches", false), nil
				}
				return tool.TextResult(strings.TrimRight(out.String(), "\n"), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolExecute, Version: "1", Effect: tool.EffectExec, Description: "Run a shell command in the sandbox; returns combined output and exit code."},
			func(ctx context.Context, _ tool.Call, in execIn) (tool.Result, error) {
				x, ok := b.(Executor)
				if !ok {
					return errResult("this backend cannot run commands"), nil
				}
				res, err := x.Execute(ctx, in.Command, time.Duration(in.TimeoutSeconds)*time.Second)
				if err != nil {
					return errResult("execute: %v", err), nil
				}
				return coding.BashResult(res.Output, res.ExitCode, res.TimedOut, time.Duration(in.TimeoutSeconds)*time.Second), nil
			}),
	}
}

// readable lists the files under dir the rules let the agent read.
func (f *filesystem) readable(ctx context.Context, dir string) ([]FileInfo, error) {
	files, err := f.cfg.Backend.List(ctx, dir, true)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(files, func(fi FileInfo) bool { return !f.can(OpRead, fi.Path) }), nil
}

func clipLine(s string) string {
	if r := []rune(s); len(r) > 300 {
		return string(r[:300]) + "..."
	}
	return s
}

func isBinary(data []byte) bool {
	n := min(len(data), 8000)
	return slices.Contains(data[:n], 0)
}

// WrapToolCall offloads large results: the full text goes to
// /large_tool_results/<call id>, the model sees the path and a preview.
func (f *filesystem) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	res, err := next(ctx, c)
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
	if text.Len()/4 <= f.cfg.OffloadTokens {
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
		lines[i] = clipLine(lines[i])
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
