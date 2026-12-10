// Package coding implements the built-in coding tool set: read_file,
// write_file, edit_file, list_dir, glob, grep, bash and todo_write.
package coding

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// ShellTools are the engine's non-file coding tools: bash (incl.
// run_in_background) and todo_write. The file tools (read_file,
// write_file, edit_file, list_dir, glob, grep) are deep.CodingFileTools
// over Workspace; deep.CodingTools returns the whole set.
func ShellTools() []tool.Tool { return ShellToolsWith(ShellConfig{}) }

// ShellConfig tunes bash; zero fields keep BashDefaultTimeout /
// BashMaxTimeout and scrub secret-looking inherited environment variables.
type ShellConfig struct {
	// DefaultTimeout applies when a call sets none; MaxTimeout caps what
	// a call may ask for (long jobs belong in run_in_background).
	DefaultTimeout, MaxTimeout time.Duration
	// DisableBackground removes run_in_background for agents without a
	// background process manager.
	DisableBackground bool
	// EnvPassthrough names environment variables that may be inherited even
	// when their names look secret-bearing. The default is deliberately
	// conservative: model-controlled shell commands receive ordinary build
	// variables such as PATH and HOME, but not API keys, tokens, passwords or
	// credentials from the agent process. A host that intentionally needs one
	// secret in subprocesses (for example a deployment token) should name it
	// here rather than disabling the boundary wholesale. Matching is exact
	// and case-sensitive because environment variable names are themselves
	// case-sensitive on the platforms where this package executes shells.
	EnvPassthrough []string
	// EnvOverrides replaces or adds exact environment variables after the
	// inherited environment has been scrubbed. Hosts use it for execution
	// topology rather than secrets: for example x/code redirects TMPDIR into
	// an agent-owned scratch root that the sandbox can expose without making
	// every other application's temporary files readable. Overrides are
	// authoritative even when the variable name looks secret-bearing, because
	// they are explicit host configuration rather than ambient inheritance.
	// Keys containing '=' or NUL and values containing NUL are ignored; such
	// strings cannot form a valid exec environment on any supported platform.
	EnvOverrides map[string]string
	// SandboxedEnvOverrides are additional exact replacements applied only
	// when the individual tool call carries a sandbox spec. They exist for
	// topology that compensates for sandbox isolation rather than for ordinary
	// process configuration: x/code, for example, redirects HOME and the XDG
	// homes into scratch only while a read-restricted sandbox hides the host
	// home. An explicitly approved outside_sandbox retry must see the host
	// configuration that justified the approval, so those variables must not
	// leak into the unsandboxed form of the same command. When a key appears in
	// both maps, the sandboxed value wins for sandboxed calls.
	SandboxedEnvOverrides map[string]string
}

// ShellToolsWith is ShellTools with a configured bash.
func ShellToolsWith(cfg ShellConfig) []tool.Tool {
	return []tool.Tool{bashTool{cfg: cfg}, todoWrite{}}
}

// resolvePath maps a model-supplied path onto the workspace: it is joined
// with workdir, cleaned and resolved through symlinks; anything escaping
// the workspace is rejected.
func resolvePath(workdir, p string) (string, error) {
	return resolvePathFollow(workdir, p, true)
}

// resolvePathNoFollowFinal is resolvePath except that a symlink in the final
// path component stays unresolved. Operations that remove a directory entry
// rather than the entry's contents need this distinction: unlinking a symlink
// must not delete the target it points to. Parent symlinks are still resolved
// so the containment answer describes the real directory being modified.
func resolvePathNoFollowFinal(workdir, p string) (string, error) {
	return resolvePathFollow(workdir, p, false)
}

func resolvePathFollow(workdir, p string, followFinal bool) (string, error) {
	if p == "" {
		return "", fmt.Errorf("empty path")
	}
	clean := filepath.Clean(p)
	var full string
	if filepath.IsAbs(clean) {
		full = clean
	} else {
		full = filepath.Join(workdir, clean)
	}
	full = filepath.Clean(full)

	var resolved string
	var err error
	if followFinal || filepath.Dir(full) == full {
		// Resolve symlinks on the deepest existing ancestor, then walk down.
		resolved, err = evalDeep(full)
	} else {
		var parent string
		parent, err = evalDeep(filepath.Dir(full))
		if err == nil {
			resolved = filepath.Join(parent, filepath.Base(full))
		}
	}
	if err != nil {
		return "", err
	}
	root, err := evalDeep(workdir)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace", p)
	}
	return resolved, nil
}

// evalDeep resolves symlinks on the deepest existing ancestor of p and
// rejoins the tail.
func evalDeep(p string) (string, error) {
	cur := p
	var tail []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("no existing ancestor for %q", p)
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
	resolved, err := filepath.EvalSymlinks(cur)
	if err != nil {
		return "", err
	}
	return filepath.Join(append([]string{resolved}, tail...)...), nil
}

func text(s string) tool.Result { return tool.TextResult(s, false) }
func errf(format string, a ...any) tool.Result {
	return tool.TextResult(fmt.Sprintf(format, a...), true)
}

const (
	readDefaultLimit = 2000
	lineMax          = 2000
	maxOutBytes      = 64 * 1024
)

// --- read_file --------------------------------------------------------------

// maxPDFBytes caps a PDF read_file passes to the model as a document.
const maxPDFBytes = 10 << 20

// FormatRead renders read_file output (cat -n style) — shared with remote
// executors so a sandboxed read looks exactly like a local one.
func FormatRead(data []byte, path string, offset, limit int) tool.Result {
	if mt := detectImageMediaType(path, data); mt != "" {
		if len(data) > 4<<20 {
			return errf("%s is an image larger than 4 MiB (%d bytes)", path, len(data))
		}
		return tool.Result{
			Content: []schema.Block{
				{Type: schema.BlockText, Text: fmt.Sprintf("read image %s (%s, %d bytes)", path, mt, len(data))},
				{Type: schema.BlockImage, MediaType: mt, Data: data},
			},
		}
	}
	if strings.HasPrefix(string(data), "%PDF-") {
		if len(data) > maxPDFBytes {
			return errf("%s is a PDF larger than %d MiB (%d bytes)", path, maxPDFBytes>>20, len(data))
		}
		// models that read PDFs natively get the document; others a note (adapters)
		return tool.Result{Content: []schema.Block{
			{Type: schema.BlockText, Text: fmt.Sprintf("read PDF %s (%d bytes)", path, len(data))},
			{Type: schema.BlockDocument, MediaType: "application/pdf", Data: data, Name: filepath.Base(path)},
		}}
	}
	if t, mt := detectAV(data); mt != "" {
		if len(data) > maxPDFBytes {
			return errf("%s is %s larger than %d MiB (%d bytes)", path, mt, maxPDFBytes>>20, len(data))
		}
		// models that take audio / video natively get it; others a note
		return tool.Result{Content: []schema.Block{
			{Type: schema.BlockText, Text: fmt.Sprintf("read %s %s (%s, %d bytes)", t, path, mt, len(data))},
			{Type: t, MediaType: mt, Data: data, Name: filepath.Base(path)},
		}}
	}
	if IsBinary(data) {
		return errf("%s is a binary file", path)
	}
	offset, limit = ReadWindow(offset, limit)
	lines := strings.Split(string(data), "\n")
	if offset > len(lines) {
		return FormatLines(offset, nil, len(lines))
	}
	return FormatLines(offset, lines[offset-1:min(len(lines), offset+limit-1)], len(lines))
}

// ReadWindow normalizes read_file's offset (1-based, default 1) and limit
// (default and maximum 2000 lines).
func ReadWindow(offset, limit int) (int, int) {
	if offset <= 0 {
		offset = 1
	}
	if limit <= 0 || limit > readDefaultLimit {
		limit = readDefaultLimit
	}
	return offset, limit
}

// ReadsAsText reports whether a file whose first bytes are head (at least
// 8 KiB, or the whole file) gets FormatRead's text rendering — not an
// image, PDF, audio/video or binary file.
func ReadsAsText(path string, head []byte) bool {
	if detectImageMediaType(path, head) != "" || strings.HasPrefix(string(head), "%PDF-") || IsBinary(head) {
		return false
	}
	_, mt := detectAV(head)
	return mt == ""
}

// LineMax is the longest line read_file shows (longer ones are clipped).
const LineMax = lineMax

// FormatLines renders a window of a text file exactly like FormatRead:
// lines are the file's lines from offset on (strings.Split on "\n"
// semantics), total the file's line count.
func FormatLines(offset int, lines []string, total int) tool.Result {
	if offset > total {
		return errf("offset %d beyond end of file (%d lines)", offset, total)
	}
	var buf bytes.Buffer
	for i, line := range lines {
		if len(line) > lineMax {
			line = clip.Bytes(line, lineMax) + "... [truncated]"
		}
		fmt.Fprintf(&buf, "%6d\t%s\n", offset+i, line)
	}
	if end := offset + len(lines) - 1; end < total {
		fmt.Fprintf(&buf, "... [%d more lines]\n", total-end)
	}
	return text(buf.String())
}

// IsBinary reports whether data looks binary (a NUL in the first 8 KiB).
func IsBinary(data []byte) bool {
	return bytes.IndexByte(data[:min(len(data), 8192)], 0) >= 0
}

// --- write_file -------------------------------------------------------------

// --- edit_file --------------------------------------------------------------

// ApplyEdit performs edit_file's replacement on data: the new content and
// the replacement count, or the error result the tool returns.
func ApplyEdit(data []byte, path, old, repl string, all bool) ([]byte, int, *tool.Result) {
	if old == "" {
		r := errf("old_string must not be empty")
		return nil, 0, &r
	}
	matches := bytes.Count(data, []byte(old))
	if matches == 0 {
		r := errf("old_string not found in %s", path)
		return nil, 0, &r
	}
	if matches > 1 && !all {
		r := errf("old_string occurs %d times in %s; it must be unique (or set replace_all)", matches, path)
		return nil, 0, &r
	}
	if all {
		return bytes.ReplaceAll(data, []byte(old), []byte(repl)), matches, nil
	}
	return bytes.Replace(data, []byte(old), []byte(repl), 1), 1, nil
}

// --- list_dir ---------------------------------------------------------------

// --- glob -------------------------------------------------------------------

// matchGlob matches path segments against pattern segments with ** support.
func matchGlob(pat, segs []string) bool {
	if len(pat) == 0 {
		return len(segs) == 0
	}
	if pat[0] == "**" {
		for i := 0; i <= len(segs); i++ {
			if matchGlob(pat[1:], segs[i:]) {
				return true
			}
		}
		return false
	}
	if len(segs) == 0 {
		return false
	}
	ok, err := pathMatch(pat[0], segs[0])
	if err != nil || !ok {
		return false
	}
	return matchGlob(pat[1:], segs[1:])
}

func pathMatch(pat, name string) (bool, error) {
	// MatchGlob normalizes both sides to slash-separated virtual paths before
	// segment matching. path.Match is therefore the correct primitive even on
	// Windows: filepath.Match would treat the escape character as a path
	// separator there, making literal glob metacharacters impossible to express.
	return path.Match(pat, name)
}

// --- grep -------------------------------------------------------------------

// IgnoredDirs are skipped by content and file searches below the searched
// directory (VCS metadata, dependencies, caches, the engine state dir).
var IgnoredDirs = backend.IgnoredDirs

// MatchLines calls fn for each line of text data matching re (1-based
// line numbers) until fn returns false; binary data has no lines.
func MatchLines(data []byte, re *regexp.Regexp, fn func(line int, text string) bool) {
	if IsBinary(data) {
		return
	}
	for i, line := range strings.Split(string(data), "\n") {
		if re.MatchString(line) && !fn(i+1, line) {
			return
		}
	}
}

// MatchGlob reports whether the slash-separated relative path matches the
// glob pattern ("**" spans directories) — glob's matcher, exported for
// remote executors.
func MatchGlob(pattern, rel string) bool {
	return matchGlob(strings.Split(filepath.ToSlash(pattern), "/"), strings.Split(filepath.ToSlash(rel), "/"))
}

// detectAV recognizes audio and video files by their content.
func detectAV(data []byte) (schema.BlockType, string) {
	switch {
	case len(data) < 12:
	case bytes.HasPrefix(data, []byte("RIFF")) && string(data[8:12]) == "WAVE":
		return schema.BlockAudio, "audio/wav"
	case bytes.HasPrefix(data, []byte("ID3")) || data[0] == 0xff && data[1]&0xe0 == 0xe0:
		return schema.BlockAudio, "audio/mpeg"
	case bytes.HasPrefix(data, []byte("OggS")):
		return schema.BlockAudio, "audio/ogg"
	case bytes.HasPrefix(data, []byte("fLaC")):
		return schema.BlockAudio, "audio/flac"
	case string(data[4:8]) == "ftyp" && (string(data[8:11]) == "M4A"):
		return schema.BlockAudio, "audio/mp4"
	case string(data[4:8]) == "ftyp":
		return schema.BlockVideo, "video/mp4"
	case bytes.HasPrefix(data, []byte{0x1a, 0x45, 0xdf, 0xa3}):
		return schema.BlockVideo, "video/webm"
	}
	return "", ""
}

func detectImageMediaType(p string, data []byte) string {
	if len(data) < 12 {
		return ""
	}
	ext := strings.ToLower(filepath.Ext(p))
	switch {
	case (ext == ".png" || ext == "") && bytes.HasPrefix(data, []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a}):
		return "image/png"
	case (ext == ".jpg" || ext == ".jpeg" || ext == "") && bytes.HasPrefix(data, []byte{0xff, 0xd8, 0xff}):
		return "image/jpeg"
	case (ext == ".gif" || ext == "") && (bytes.HasPrefix(data, []byte("GIF87a")) || bytes.HasPrefix(data, []byte("GIF89a"))):
		return "image/gif"
	case (ext == ".webp" || ext == "") && bytes.HasPrefix(data, []byte("RIFF")) && string(data[8:12]) == "WEBP":
		return "image/webp"
	}
	return ""
}
