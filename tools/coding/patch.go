package coding

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strings"
)

// --- apply_patch ------------------------------------------------------------
//
// The Codex patch format: several files changed in one call, each hunk
// located by its context lines instead of line numbers.
//
//	*** Begin Patch
//	*** Add File: path/new.go
//	+package x
//	*** Update File: path/old.go
//	*** Move to: path/renamed.go      (optional)
//	@@ func Example() {               (optional: a line the hunk follows)
//	 context
//	-removed
//	+added
//	*** End of File                   (optional: the hunk ends the file)
//	*** Delete File: path/gone.go
//	*** End Patch

// ApplyPatchDescription is the apply_patch tool description.
const ApplyPatchDescription = `Apply a patch that adds, updates, deletes or renames files — several files and hunks in one call. Format:
*** Begin Patch
*** Add File: <path>
+<every line of the new file, each prefixed with +>
*** Update File: <path>
*** Move to: <new path>   (optional rename)
@@ <optional: a line just above the change, e.g. the enclosing function signature>
 <context line (space prefix)>
-<removed line>
+<added line>
*** Delete File: <path>
*** End Patch
Each hunk needs enough unchanged context (normally 3 lines above and below) to be unique; line numbers are not used. Paths are relative to the working directory. The patch is checked as a whole before anything is written: if any hunk does not apply, nothing changes. If a backend write or delete fails after validation, already applied file changes are restored when possible and any rollback failure is reported. Directly patching a symbolic link is rejected because byte-level rollback cannot recreate the link entry.`

// PatchKind is what a patch does to one file.
type PatchKind string

// Patch kinds.
const (
	PatchAdd    PatchKind = "add"
	PatchUpdate PatchKind = "update"
	PatchDelete PatchKind = "delete"
)

// PatchOp is one file section of a patch.
type PatchOp struct {
	Kind PatchKind
	Path string
	// MoveTo renames an updated file.
	MoveTo string
	// Content is the new file of an add.
	Content string
	chunks  []patchChunk
}

type patchChunk struct {
	context  string // the @@ line: the hunk follows the first line equal to it
	old, new []string
	// ctx[i] is the index in old of new[i] when it is a context line, else -1:
	// context keeps the file's own text when it matched only loosely. src[i]
	// is the deleted line paired with an added replacement line, else -1. The
	// pairing is recorded while parsing because old and new lose the relative
	// order of '-' and '+' lines inside one edit block.
	ctx, src []int
	eof      bool
}

const (
	patchBegin  = "*** Begin Patch"
	patchEnd    = "*** End Patch"
	patchAdd    = "*** Add File: "
	patchDelete = "*** Delete File: "
	patchUpdate = "*** Update File: "
	patchMove   = "*** Move to: "
	patchEOF    = "*** End of File"
)

// ParsePatch parses a patch in the format above. A missing final
// "*** End Patch" is tolerated; anything else malformed is an error.
func ParsePatch(text string) ([]PatchOp, error) {
	lines := strings.Split(strings.ReplaceAll(strings.TrimSpace(text), "\r\n", "\n"), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != patchBegin {
		return nil, errors.New("the patch must start with \"*** Begin Patch\"")
	}
	lines = lines[1:]
	if n := len(lines); n > 0 && strings.TrimSpace(lines[n-1]) == patchEnd {
		lines = lines[:n-1]
	}
	var ops []PatchOp
	seen := map[string]bool{}
	claim := func(p string) error {
		if p == "" {
			return errors.New("a file header has no path")
		}
		if seen[p] {
			return fmt.Errorf("%s appears more than once in the patch", p)
		}
		seen[p] = true
		return nil
	}
	for i := 0; i < len(lines); {
		l := lines[i]
		switch {
		case strings.TrimSpace(l) == "":
			i++
		case strings.HasPrefix(l, patchAdd):
			op := PatchOp{Kind: PatchAdd, Path: strings.TrimSpace(l[len(patchAdd):])}
			if err := claim(op.Path); err != nil {
				return nil, err
			}
			var body []string
			for i++; i < len(lines) && !strings.HasPrefix(lines[i], "*** "); i++ {
				if !strings.HasPrefix(lines[i], "+") {
					return nil, fmt.Errorf("add %s: every line of a new file starts with +, got %q", op.Path, lines[i])
				}
				body = append(body, lines[i][1:])
			}
			if len(body) > 0 {
				op.Content = strings.Join(body, "\n") + "\n"
			}
			ops = append(ops, op)
		case strings.HasPrefix(l, patchDelete):
			op := PatchOp{Kind: PatchDelete, Path: strings.TrimSpace(l[len(patchDelete):])}
			if err := claim(op.Path); err != nil {
				return nil, err
			}
			ops = append(ops, op)
			i++
		case strings.HasPrefix(l, patchUpdate):
			op := PatchOp{Kind: PatchUpdate, Path: strings.TrimSpace(l[len(patchUpdate):])}
			if err := claim(op.Path); err != nil {
				return nil, err
			}
			i++
			if i < len(lines) && strings.HasPrefix(lines[i], patchMove) {
				op.MoveTo = strings.TrimSpace(lines[i][len(patchMove):])
				if op.MoveTo != op.Path {
					if err := claim(op.MoveTo); err != nil {
						return nil, err
					}
				}
				i++
			}
			var err error
			if op.chunks, i, err = parseChunks(lines, i, op.Path); err != nil {
				return nil, err
			}
			if len(op.chunks) == 0 && op.MoveTo == "" {
				return nil, fmt.Errorf("update %s: no hunks", op.Path)
			}
			ops = append(ops, op)
		default:
			return nil, fmt.Errorf("unexpected line %q: expected an *** Add File, *** Update File or *** Delete File header", l)
		}
	}
	if len(ops) == 0 {
		return nil, errors.New("the patch changes no files")
	}
	return ops, nil
}

func parseChunks(lines []string, i int, path string) ([]patchChunk, int, error) {
	var chunks []patchChunk
	var cur *patchChunk
	var pendingDeletes, pendingAdds []int
	for ; i < len(lines); i++ {
		l := lines[i]
		if l == patchEOF {
			if cur == nil {
				return nil, i, fmt.Errorf("update %s: *** End of File outside a hunk", path)
			}
			cur.eof = true
			continue
		}
		if strings.HasPrefix(l, "*** ") {
			break
		}
		if strings.HasPrefix(l, "@@") {
			chunks = append(chunks, patchChunk{context: strings.TrimSpace(strings.TrimPrefix(l, "@@"))})
			cur = &chunks[len(chunks)-1]
			pendingDeletes, pendingAdds = nil, nil
			continue
		}
		if cur == nil { // the first hunk may omit its @@ line
			chunks = append(chunks, patchChunk{})
			cur = &chunks[len(chunks)-1]
		}
		switch {
		case l == "" || l[0] == ' ': // "": an empty context line whose space was stripped
			cur.ctx = append(cur.ctx, len(cur.old))
			cur.src = append(cur.src, -1)
			cur.old, cur.new = append(cur.old, strings.TrimPrefix(l, " ")), append(cur.new, strings.TrimPrefix(l, " "))
			pendingDeletes, pendingAdds = nil, nil
		case l[0] == '-':
			oldIndex := len(cur.old)
			cur.old = append(cur.old, l[1:])
			if len(pendingAdds) > 0 {
				// A change block may be written addition-first. Pair those
				// additions with the following deletions in order; pairing is
				// one-to-one, so this deletion is not also offered to a later
				// addition.
				cur.src[pendingAdds[0]] = oldIndex
				pendingAdds = pendingAdds[1:]
			} else {
				pendingDeletes = append(pendingDeletes, oldIndex)
			}
		case l[0] == '+':
			source := -1
			if len(pendingDeletes) > 0 {
				source = pendingDeletes[0]
				pendingDeletes = pendingDeletes[1:]
			}
			cur.ctx = append(cur.ctx, -1)
			cur.src = append(cur.src, source)
			cur.new = append(cur.new, l[1:])
			if source < 0 {
				pendingAdds = append(pendingAdds, len(cur.new)-1)
			}
		default:
			return nil, i, fmt.Errorf("update %s: hunk lines start with ' ', '-' or '+', got %q", path, l)
		}
	}
	for n, c := range chunks {
		if len(c.old) == 0 && len(c.new) == 0 {
			return nil, i, fmt.Errorf("update %s: hunk %d is empty", path, n+1)
		}
	}
	return chunks, i, nil
}

// PatchChange is the outcome for one path: new content, or a deletion.
type PatchChange struct {
	Path    string
	Content []byte
	Delete  bool
	// Summary is "A path", "M path", "D path" or "R old -> new".
	Summary string
}

// PlanPatch computes every file change of ops without writing anything;
// read returns a file's content (fs.ErrNotExist when missing). resolve
// maps a patch path to the path passed to read and reported in changes.
// Any hunk that does not apply fails the whole patch.
func PlanPatch(ops []PatchOp, resolve func(string) string, read func(string) ([]byte, error)) ([]PatchChange, error) {
	var out []PatchChange
	exists := func(p string) (bool, error) {
		_, err := read(p)
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return err == nil, err
	}
	for _, op := range ops {
		p := resolve(op.Path)
		switch op.Kind {
		case PatchAdd:
			ok, err := exists(p)
			if err != nil {
				return nil, fmt.Errorf("add %s: %w", op.Path, err)
			}
			if ok {
				return nil, fmt.Errorf("add %s: the file already exists; use *** Update File", op.Path)
			}
			out = append(out, PatchChange{Path: p, Content: []byte(op.Content), Summary: "A " + op.Path})
		case PatchDelete:
			if _, err := read(p); err != nil {
				return nil, fmt.Errorf("delete %s: %w", op.Path, err)
			}
			out = append(out, PatchChange{Path: p, Delete: true, Summary: "D " + op.Path})
		case PatchUpdate:
			data, err := read(p)
			if err != nil {
				return nil, fmt.Errorf("update %s: %w", op.Path, err)
			}
			if IsBinary(data) {
				return nil, fmt.Errorf("update %s: binary file", op.Path)
			}
			content, err := applyChunks(string(data), op.chunks)
			if err != nil {
				return nil, fmt.Errorf("update %s: %w", op.Path, err)
			}
			if op.MoveTo == "" || resolve(op.MoveTo) == p {
				out = append(out, PatchChange{Path: p, Content: []byte(content), Summary: "M " + op.Path})
				continue
			}
			dst := resolve(op.MoveTo)
			ok, err := exists(dst)
			if err != nil {
				return nil, fmt.Errorf("move %s: %w", op.MoveTo, err)
			}
			if ok {
				return nil, fmt.Errorf("move %s -> %s: the target already exists", op.Path, op.MoveTo)
			}
			out = append(out, PatchChange{Path: dst, Content: []byte(content), Summary: "R " + op.Path + " -> " + op.MoveTo},
				PatchChange{Path: p, Delete: true})
		}
	}
	return out, nil
}

// applyChunks applies the hunks in order; each is searched from where the
// previous one ended, exactly first, then ignoring trailing and then
// surrounding whitespace. Line endings are part of the untouched bytes: the
// patch language itself has no way to say whether a line ended in LF or CRLF,
// so context lines keep their original ending instead of normalizing the file.
func applyChunks(content string, chunks []patchChunk) (string, error) {
	lines := splitPatchLines(content)
	finalTerminated := content == "" || strings.HasSuffix(content, "\n")
	texts := make([]string, len(lines))
	var lf, crlf int
	firstEnding := "\n"
	for i, line := range lines {
		texts[i] = line.text
		switch line.ending {
		case "\n":
			lf++
		case "\r\n":
			crlf++
		}
		if line.ending != "" && lf+crlf == 1 {
			firstEnding = line.ending
		}
	}
	// Added lines cannot be derived from source bytes. Use the file's
	// majority style (the first style on a tie) rather than letting one stray
	// CRLF turn every inserted line into CRLF in a mostly-LF file.
	preferred := firstEnding
	if crlf > lf {
		preferred = "\r\n"
	} else if lf > crlf {
		preferred = "\n"
	}
	type repl struct {
		at, n int
		new   []patchLine
	}
	var reps []repl
	cursor := 0
	for ci, c := range chunks {
		if c.context != "" {
			at := seek(texts, []string{c.context}, cursor, false)
			if at < 0 {
				return "", fmt.Errorf("hunk %d: the @@ line %q was not found; re-read the file and use an exact line", ci+1, c.context)
			}
			cursor = at + 1
		}
		if len(c.old) == 0 { // pure insertion: after the @@ line, else at the end
			at := len(lines)
			if c.context != "" {
				at = cursor
			}
			inserted := patchLines(c.new, preferred)
			if at == len(lines) && len(lines) > 0 && lines[len(lines)-1].ending == "" && len(inserted) > 0 {
				// The inserted text becomes the final unterminated line; the
				// formerly final line receives a separator in the repair pass.
				inserted[len(inserted)-1].ending = ""
			}
			reps = append(reps, repl{at, 0, inserted})
			continue
		}
		old, nw, ctx := c.old, c.new, c.ctx
		at := seek(texts, old, cursor, c.eof)
		if at < 0 && old[len(old)-1] == "" && len(nw) > 0 && nw[len(nw)-1] == "" && ctx[len(ctx)-1] == len(old)-1 {
			// a trailing empty context line the file does not have at its end
			old, nw, ctx = old[:len(old)-1], nw[:len(nw)-1], ctx[:len(ctx)-1]
			at = seek(texts, old, cursor, c.eof)
		}
		if at < 0 {
			return "", fmt.Errorf("hunk %d did not apply: these lines were not found (in order, after the previous hunk):\n%s\nRe-read the file and copy the context lines exactly", ci+1, clipLines(c.old, 12))
		}
		kept := make([]patchLine, len(nw))
		touchesEnd := at+len(old) == len(lines)
		finalOpen := len(lines) > 0 && lines[len(lines)-1].ending == ""
		for i, l := range nw {
			ending := preferred
			if ctx[i] >= 0 {
				src := lines[at+ctx[i]]
				l, ending = src.text, src.ending
			} else {
				if c.src[i] >= 0 {
					if sourceEnding := lines[at+c.src[i]].ending; sourceEnding != "" {
						ending = sourceEnding
					}
				}
				if touchesEnd && finalOpen && i == len(nw)-1 {
					ending = ""
				}
			}
			kept[i] = patchLine{text: l, ending: ending}
		}
		reps = append(reps, repl{at, len(old), kept})
		cursor = at + len(old)
	}
	for i := len(reps) - 1; i >= 0; i-- {
		r := reps[i]
		lines = append(lines[:r.at], append(append([]patchLine(nil), r.new...), lines[r.at+r.n:]...)...)
	}
	for i := 0; i+1 < len(lines); i++ {
		if lines[i].ending == "" {
			lines[i].ending = preferred
		}
	}
	if len(lines) > 0 {
		// Preserve the file-level final newline convention even when several
		// hunks change which logical line is last. Interior mixed endings are
		// still byte-exact; this only reconciles the artificially exposed or
		// replaced final line.
		last := len(lines) - 1
		if finalTerminated {
			if lines[last].ending == "" {
				lines[last].ending = preferred
			}
		} else if lines[last].text != "" {
			lines[last].ending = ""
		}
	}
	var out strings.Builder
	for _, line := range lines {
		out.WriteString(line.text)
		out.WriteString(line.ending)
	}
	return out.String(), nil
}

// patchLine is one logical source line without its terminator plus the exact
// terminator bytes that followed it. The final line's ending is empty when the
// file does not end in a newline.
type patchLine struct {
	text, ending string
}

func splitPatchLines(content string) []patchLine {
	var lines []patchLine
	for content != "" {
		nl := strings.IndexByte(content, '\n')
		if nl < 0 {
			lines = append(lines, patchLine{text: content})
			break
		}
		text, ending := content[:nl], "\n"
		if nl > 0 && content[nl-1] == '\r' {
			text, ending = content[:nl-1], "\r\n"
		}
		lines = append(lines, patchLine{text: text, ending: ending})
		content = content[nl+1:]
	}
	return lines
}

func patchLines(texts []string, ending string) []patchLine {
	lines := make([]patchLine, len(texts))
	for i, text := range texts {
		lines[i] = patchLine{text: text, ending: ending}
	}
	return lines
}

// seek finds pat in lines at or after start (eof: preferably ending at
// the last line), with decreasing strictness.
func seek(lines, pat []string, start int, eof bool) int {
	for _, norm := range []func(string) string{
		func(s string) string { return s },
		func(s string) string { return strings.TrimRight(s, " \t") },
		strings.TrimSpace,
	} {
		if eof {
			if at := len(lines) - len(pat); at >= start && matchAt(lines, pat, at, norm) {
				return at
			}
		}
		for at := start; at+len(pat) <= len(lines); at++ {
			if matchAt(lines, pat, at, norm) {
				return at
			}
		}
	}
	return -1
}

func matchAt(lines, pat []string, at int, norm func(string) string) bool {
	for i, p := range pat {
		if norm(lines[at+i]) != norm(p) {
			return false
		}
	}
	return true
}

func clipLines(ls []string, max int) string {
	if len(ls) > max {
		return strings.Join(ls[:max], "\n") + fmt.Sprintf("\n… (%d more lines)", len(ls)-max)
	}
	return strings.Join(ls, "\n")
}

// PatchPaths lists the files an apply_patch input ({"patch": ...})
// changes, including rename targets; nil when it does not parse.
func PatchPaths(input json.RawMessage) []string {
	var in struct {
		Patch string `json:"patch"`
	}
	if json.Unmarshal(input, &in) != nil {
		return nil
	}
	ops, err := ParsePatch(in.Patch)
	if err != nil {
		return nil
	}
	var out []string
	for _, op := range ops {
		out = append(out, op.Path)
		if op.MoveTo != "" && op.MoveTo != op.Path {
			out = append(out, op.MoveTo)
		}
	}
	return out
}

// PatchResult is apply_patch's success text.
func PatchResult(changes []PatchChange) string {
	var b bytes.Buffer
	b.WriteString("applied patch:")
	for _, c := range changes {
		if c.Summary != "" {
			b.WriteString("\n" + c.Summary)
		}
	}
	return b.String()
}
