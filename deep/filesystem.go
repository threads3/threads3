package deep

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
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
	// ToolApplyPatch edits several files in one call (the Codex patch
	// format, coding.ParsePatch); offered only when listed in Tools.
	ToolApplyPatch = "apply_patch"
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
// allowed. Rules apply to the file tools; on a sandboxed LocalShellBackend
// the literal-path Deny/Ask rules also confine execute (ShellRules).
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

// Allow builds a rule letting matching operations through.
func Allow(ops []Operation, paths ...string) Permission {
	return Permission{Operations: ops, Paths: paths}
}

// Deny builds a rule refusing matching operations.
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

// ShellRules compiles permission rules into OS-sandbox denials for the
// execute tool's shell, so a denied path is closed to `cat` as it is to
// read_file. Deny and Ask rules (a shell cannot ask) whose paths are a
// literal directory or file, optionally ending in "/**", become
// DenyRead / DenyWrite; Allow rules for reading that precede them and lie
// inside become AllowRead exceptions. Patterns with wildcards elsewhere
// ("/**/*.pem") cannot be expressed as sandbox paths and are left to the
// file tools (skipped lists them). The sandbox can be stricter than the
// file tools (an allowed write inside a denied directory), never looser.
func ShellRules(rules []Permission) (r backend.ShellRules, skipped []string) {
	var allowRead []string
	for _, rule := range rules {
		for _, pat := range rule.Paths {
			p, ok := literalPrefix(pat)
			if !ok {
				if rule.Deny || rule.Ask {
					skipped = append(skipped, pat)
				}
				continue
			}
			read, write := slices.Contains(rule.Operations, OpRead), slices.Contains(rule.Operations, OpWrite)
			if !rule.Deny && !rule.Ask {
				if read {
					allowRead = append(allowRead, p)
				}
				continue
			}
			if read {
				r.DenyRead = append(r.DenyRead, p)
				for _, a := range allowRead {
					if a != p && under(a, p) {
						r.AllowRead = append(r.AllowRead, a)
					}
				}
			}
			if write {
				r.DenyWrite = append(r.DenyWrite, p)
			}
		}
	}
	return r, skipped
}

// literalPrefix is the path a pattern covers when it is a literal path,
// optionally ending in "/**" (the path and everything below it).
func literalPrefix(pat string) (string, bool) {
	p := strings.TrimSuffix(cleanPath(pat), "/**")
	if p == "" || p == "/" || strings.ContainsAny(p, "*?[{") {
		return "", false
	}
	return p, true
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
	// estimated like the summarizer does; < 0 = never) are written to /large_tool_results/ and
	// replaced by the path and a preview of the first lines.
	OffloadTokens int
	// OffloadBinary keeps media out of the message history (Deep Agents'
	// offload_binary_content): images, PDFs, audio and video that tools
	// return or users send are written to BlobRoot/<sha256> (default
	// /blobs) in the backend, the history keeps a reference, and the
	// media are read back for each model call. No effect when BlobRoot
	// routes to StateBackend (state is the history); not for engine runs,
	// which offload to their own blob store.
	OffloadBinary bool
	BlobRoot      string
	// Dialect names the tools and their arguments: DialectDeepAgents
	// (default: ls, file_path, execute) or DialectCoding (the engine's
	// coding tools: list_dir, path, bash) — one implementation either way.
	Dialect string
}

// Tool dialects (FilesystemConfig.Dialect).
const (
	DialectDeepAgents = "deepagents"
	DialectCoding     = "coding"
)

// codingDialect maps tool → (presented name, argument renames, argument
// descriptions): paths are the working directory's, so the schema must not
// ask for absolute ones (models then write "/src/a.go" for src/a.go).
var codingDialect = map[string]struct {
	name   string
	fields map[string]string
	descs  map[string]string
}{
	ToolLs:        {"list_dir", nil, map[string]string{"path": codingDir}},
	ToolReadFile:  {"", map[string]string{"file_path": "path"}, map[string]string{"path": codingFile}},
	ToolWriteFile: {"", map[string]string{"file_path": "path"}, map[string]string{"path": codingFile}},
	ToolEditFile:  {"", map[string]string{"file_path": "path"}, map[string]string{"path": codingFile}},
	ToolDelete:    {"", map[string]string{"file_path": "path"}, map[string]string{"path": codingFile}},
	ToolGlob:      {"", nil, map[string]string{"path": codingSearch}},
	ToolGrep:      {"", nil, map[string]string{"path": codingSearch}},
	ToolExecute:   {"bash", map[string]string{"timeout_seconds": "timeout"}, nil},
}

const (
	codingFile   = "file path relative to the working directory, e.g. src/main.go (absolute paths must lie inside it)"
	codingDir    = "directory relative to the working directory (default: the working directory)"
	codingSearch = "directory to search, relative to the working directory (default: the working directory)"
)

type filesystem struct {
	cfg   FilesystemConfig
	tools []tool.Tool
	blobs *blobs // OffloadBinary (nil = off)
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
	// the rules also confine the shell, where the backend's sandbox can
	if sr, ok := cfg.Backend.(backend.ShellRestrictor); ok {
		if r, _ := ShellRules(cfg.Permissions); len(r.DenyRead)+len(r.DenyWrite) > 0 {
			cfg.Backend = sr.RestrictShell(r)
		}
	}
	f := &filesystem{cfg: cfg, blobs: newBlobs(cfg)}
	want := func(name string) bool {
		return name == ToolReadFile || cfg.Tools == nil && name != ToolApplyPatch || slices.Contains(cfg.Tools, name)
	}
	_, canExec := cfg.Backend.(Executor)
	for _, t := range f.all() {
		name := t.Spec().Name
		if !want(name) || (name == ToolExecute && !canExec) {
			continue
		}
		t = callScoped{t}
		if d, ok := codingDialect[name]; ok && cfg.Dialect == DialectCoding {
			t = tool.RenamedDescribed(t, d.name, d.fields, d.descs)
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
func (f *filesystem) mayRead(p string) bool { return allowed(f.cfg.Permissions, OpRead, p) }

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
	d, err := kernel.InterruptForAs[agentkit.Decision](ctx, "fs:"+call+":"+string(op)+":"+p, agentkit.ApprovalRequest{CallID: call, Tool: "filesystem",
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

type patchIn struct {
	Patch string `json:"patch" desc:"the whole patch, from *** Begin Patch to *** End Patch"`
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
			func(ctx context.Context, c tool.Call, in pathIn) (tool.Result, error) {
				dir := f.path(c, in.Path)
				if r, ok, err := f.gate(ctx, OpRead, dir); !ok {
					return r, err
				}
				entries, err := b.List(ctx, dir, false)
				if err != nil {
					return errResult("ls %s: %v", dir, err), nil
				}
				var out strings.Builder
				for _, e := range entries {
					if !f.mayRead(e.Path) {
						continue
					}
					if f.coding() { // the engine's list_dir: names, dirs first, files with sizes
						continue
					}
					if e.IsDir {
						fmt.Fprintf(&out, "%s/\n", e.Path)
					} else {
						fmt.Fprintf(&out, "%s\t%d\t%s\n", e.Path, e.Size, e.ModTime.Format(time.RFC3339))
					}
				}
				if f.coding() {
					var dirs, files []string
					for _, e := range entries {
						if !f.mayRead(e.Path) {
							continue
						}
						if e.IsDir {
							dirs = append(dirs, path.Base(e.Path)+"/")
						} else {
							files = append(files, fmt.Sprintf("%s\t%d", path.Base(e.Path), e.Size))
						}
					}
					slices.Sort(dirs)
					slices.Sort(files)
					fmt.Fprint(&out, strings.Join(append(dirs, files...), "\n"))
				}
				if out.Len() == 0 {
					return tool.TextResult("(empty)", false), nil
				}
				return tool.TextResult(strings.TrimRight(out.String(), "\n"), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolReadFile, Version: "1", Effect: ro, Description: "Read a file with line numbers (offset/limit for large files). Images and PDFs are returned as such."},
			func(ctx context.Context, c tool.Call, in readIn) (tool.Result, error) {
				p := f.path(c, in.FilePath)
				if r, ok, err := f.gate(ctx, OpRead, p); !ok {
					return r, err
				}
				if lr, ok := b.(LineReader); ok {
					// a window read where the file is (text files only;
					// media and binary files are read whole below)
					off, lim := coding.ReadWindow(in.Offset, in.Limit)
					w, err := lr.ReadLines(ctx, p, off, lim)
					switch {
					case errors.Is(err, fs.ErrNotExist):
						return errResult("%s does not exist", p), nil
					case err == nil && coding.ReadsAsText(p, w.Head):
						return coding.FormatLines(off, w.Lines, w.Total), nil
					case err != nil && !errors.Is(err, ErrUnsupported):
						return errResult("read %s: %v", p, err), nil
					}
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
			func(ctx context.Context, c tool.Call, in writeIn) (tool.Result, error) {
				p := f.path(c, in.FilePath)
				if r, ok, err := f.gate(ctx, OpWrite, p); !ok {
					return r, err
				}
				if err := b.Write(ctx, p, []byte(in.Content)); err != nil {
					return errResult("write %s: %v", p, err), nil
				}
				return tool.TextResult(fmt.Sprintf("wrote %s (%d bytes)", p, len(in.Content)), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolEditFile, Version: "1", Effect: tool.EffectWorkspaceWrite, Description: "Replace exact text in a file (old_string must be unique unless replace_all)."},
			func(ctx context.Context, c tool.Call, in editIn) (tool.Result, error) {
				p := f.path(c, in.FilePath)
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
		tool.Typed(tool.Spec{Name: ToolApplyPatch, Version: "1", Effect: tool.EffectWorkspaceWrite, Description: coding.ApplyPatchDescription},
			func(ctx context.Context, c tool.Call, in patchIn) (tool.Result, error) {
				ops, err := coding.ParsePatch(in.Patch)
				if err != nil {
					return errResult("apply_patch: %v", err), nil
				}
				resolve := func(p string) string { return f.path(c, p) }
				for _, op := range ops {
					for _, p := range []string{op.Path, op.MoveTo} {
						if p == "" {
							continue
						}
						if r, ok, err := f.gate(ctx, OpWrite, resolve(p)); !ok {
							return r, err
						}
					}
				}
				changes, err := coding.PlanPatch(ops, resolve, func(p string) ([]byte, error) { return b.Read(ctx, p) })
				if err != nil {
					return errResult("apply_patch: %v (nothing was changed)", err), nil
				}
				for i, ch := range changes {
					op, err := "write", error(nil)
					if ch.Delete {
						op, err = "delete", b.Delete(ctx, ch.Path)
					} else {
						err = b.Write(ctx, ch.Path, ch.Content)
					}
					if err != nil {
						return errResult("apply_patch: %s %s: %v; changed before the failure — %s", op, f.show(c, ch.Path), err, coding.PatchResult(changes[:i])), nil
					}
				}
				return tool.TextResult(coding.PatchResult(changes), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolDelete, Version: "1", Effect: tool.EffectWorkspaceWrite, Idempotent: true, Description: "Delete a file, or a directory and everything in it."},
			func(ctx context.Context, c tool.Call, in fileIn) (tool.Result, error) {
				p := f.path(c, in.FilePath)
				if r, ok, err := f.gate(ctx, OpWrite, p); !ok {
					return r, err
				}
				if err := b.Delete(ctx, p); err != nil {
					return errResult("delete %s: %v", p, err), nil
				}
				return tool.TextResult("deleted "+p, false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolGlob, Version: "1", Effect: ro, Description: "Find files by glob pattern (** spans directories)."},
			func(ctx context.Context, c tool.Call, in globIn) (tool.Result, error) {
				dir := f.path(c, in.Path)
				files, err := f.searchable(ctx, dir)
				if err != nil {
					return errResult("glob: %v", err), nil
				}
				var out []string
				for _, fi := range files {
					if coding.MatchGlob(in.Pattern, strings.TrimPrefix(strings.TrimPrefix(fi.Path, dir), "/")) || coding.MatchGlob(strings.TrimPrefix(in.Pattern, "/"), strings.TrimPrefix(fi.Path, "/")) {
						out = append(out, f.show(c, fi.Path))
					}
				}
				if len(out) == 0 {
					return tool.TextResult("no files match", false), nil
				}
				return tool.TextResult(capLines(out, maxListed, "files"), false), nil
			}),
		tool.Typed(tool.Spec{Name: ToolGrep, Version: "1", Effect: ro, Description: "Search file contents with a regular expression (skips " + strings.Join(IgnoredDirs, ", ") + " unless searched directly; .gitignore applies)."},
			func(ctx context.Context, c tool.Call, in grepIn) (tool.Result, error) {
				re, err := regexp.Compile(in.Pattern)
				if err != nil {
					re = regexp.MustCompile(regexp.QuoteMeta(in.Pattern))
				}
				dir := f.path(c, in.Path)
				if r, ok, err := f.gate(ctx, OpRead, dir); !ok {
					return r, err
				}
				matches, err := f.grep(ctx, re, dir, in.Glob)
				if err != nil {
					return errResult("grep: %v", err), nil
				}
				mode := in.OutputMode
				if f.coding() {
					if mode == "" {
						mode = "content" // the engine's grep shows matching lines
					}
					for i := range matches {
						matches[i].Path = f.show(c, matches[i].Path)
					}
				}
				return grepResult(matches, mode), nil
			}),
		tool.Typed(tool.Spec{Name: ToolExecute, Version: "1", Effect: tool.EffectExec, Description: "Run a shell command in the sandbox; returns combined output and exit code."},
			func(ctx context.Context, c tool.Call, in execIn) (tool.Result, error) {
				x, ok := b.(Executor)
				if !ok {
					return errResult("this backend cannot run commands"), nil
				}
				var live func([]byte)
				if c.Emit != nil {
					// tool.output events, like the engine's bash
					out := coding.NewOutputStream(c.CallID, c.Emit)
					defer out.Close()
					live = func(p []byte) { _, _ = out.Write(p) }
				}
				res, err := backend.ExecuteStream(ctx, x, in.Command, time.Duration(in.TimeoutSeconds)*time.Second, live)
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
	return slices.DeleteFunc(files, func(fi FileInfo) bool { return !f.mayRead(fi.Path) }), nil
}

// searchable is readable without the IgnoredDirs below dir.
func (f *filesystem) searchable(ctx context.Context, dir string) ([]FileInfo, error) {
	files, err := f.readable(ctx, dir)
	return slices.DeleteFunc(files, func(fi FileInfo) bool { return ignored(fi.Path, dir) }), err
}

const (
	maxGrepMatches = 500     // matching lines kept
	maxListed      = 1000    // paths listed by glob / grep
	maxGrepFile    = 4 << 20 // larger files are not scanned
	grepWorkers    = 8       // parallel reads of a backend without Grep
)

// grep finds the matching lines below dir: by the backend itself when it
// is a Grepper, else by reading the files concurrently.
func (f *filesystem) grep(ctx context.Context, re *regexp.Regexp, dir, glob string) ([]GrepMatch, error) {
	globOK := func(p string) bool {
		return glob == "" || coding.MatchGlob(glob, strings.TrimPrefix(p, "/")) || coding.MatchGlob(glob, p[strings.LastIndex(p, "/")+1:])
	}
	if g, ok := f.cfg.Backend.(Grepper); ok {
		ms, err := g.Grep(ctx, GrepQuery{Pattern: re.String(), Dir: dir, Glob: glob, Max: maxGrepMatches * 4})
		if err == nil {
			return slices.DeleteFunc(ms, func(m GrepMatch) bool {
				return !f.mayRead(m.Path) || ignored(m.Path, dir) || !globOK(m.Path)
			}), nil
		}
		if !errors.Is(err, ErrUnsupported) {
			return nil, err
		}
	}
	files, err := f.searchable(ctx, dir)
	if err != nil {
		return nil, err
	}
	files = slices.DeleteFunc(files, func(fi FileInfo) bool { return !globOK(fi.Path) || fi.Size > maxGrepFile })
	found := make([][]GrepMatch, len(files))
	var wg sync.WaitGroup
	sem := make(chan struct{}, grepWorkers)
	for i, fi := range files {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			data, err := f.cfg.Backend.Read(ctx, fi.Path)
			if err != nil || len(data) > maxGrepFile {
				return
			}
			coding.MatchLines(data, re, func(n int, line string) bool {
				found[i] = append(found[i], GrepMatch{Path: fi.Path, Line: n, Text: line})
				return true
			})
		})
	}
	wg.Wait()
	return slices.Concat(found...), ctx.Err()
}

// grepResult renders matches (sorted by path and line) in an output mode.
func grepResult(ms []GrepMatch, mode string) tool.Result {
	if len(ms) == 0 {
		return tool.TextResult("no matches", false)
	}
	slices.SortStableFunc(ms, func(a, b GrepMatch) int {
		if c := strings.Compare(a.Path, b.Path); c != 0 {
			return c
		}
		return a.Line - b.Line
	})
	var lines []string
	switch mode {
	case "content":
		for _, m := range ms {
			lines = append(lines, fmt.Sprintf("%s:%d:%s", m.Path, m.Line, clip.Ellipsis(m.Text, 300)))
		}
		return tool.TextResult(capLines(lines, maxGrepMatches, "matching lines"), false)
	case "count":
		for i := 0; i < len(ms); {
			j := i
			for j < len(ms) && ms[j].Path == ms[i].Path {
				j++
			}
			lines = append(lines, fmt.Sprintf("%s:%d", ms[i].Path, j-i))
			i = j
		}
	default:
		for i, m := range ms {
			if i == 0 || ms[i-1].Path != m.Path {
				lines = append(lines, m.Path)
			}
		}
	}
	return tool.TextResult(capLines(lines, maxListed, "files"), false)
}

// capLines joins at most max lines and says how many were left out.
func capLines(lines []string, max int, what string) string {
	if len(lines) <= max {
		return strings.Join(lines, "\n")
	}
	return strings.Join(lines[:max], "\n") + fmt.Sprintf("\n… %d more %s (narrow the pattern, glob or path)", len(lines)-max, what)
}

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
