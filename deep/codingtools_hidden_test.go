package deep_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/tool"
)

// hiddenWS is a workspace with a state dir (.threads3) holding a secret and a skills dir.
func hiddenWS(t *testing.T) (dir, state string) {
	t.Helper()
	dir = cWS(t)
	state = filepath.Join(dir, ".threads3")
	for _, d := range []string{state, filepath.Join(state, "skills", "greet")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(state, "server.token"), []byte("SECRET-TOKEN\n"), 0o600)
	os.WriteFile(filepath.Join(state, "skills", "greet", "SKILL.md"), []byte("skill needle\n"), 0o644)
	if err := os.Symlink(state, filepath.Join(dir, "sneaky")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(state, "server.token"), filepath.Join(dir, "tok-link")); err != nil {
		t.Fatal(err)
	}
	return dir, state
}

func runH(t *testing.T, name, dir, state, input string) (string, bool) {
	t.Helper()
	c := cCall(dir, input)
	c.HiddenPaths = []string{state}
	c.HiddenReadable = []string{filepath.Join(state, "skills")}
	res, err := cGet(name).Execute(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, bl := range res.Content {
		b.WriteString(bl.Text)
	}
	return b.String(), res.IsError
}

func cIn(m map[string]any) string { b, _ := json.Marshal(m); return string(b) }

func TestHiddenPathsCannotBeReadWrittenListedOrSearched(t *testing.T) {
	dir, state := hiddenWS(t)
	for _, p := range []string{".threads3/server.token", state + "/server.token", "sneaky/server.token", "tok-link", "./sub/../.threads3/server.token"} {
		if out, isErr := runH(t, "read_file", dir, state, cIn(map[string]any{"path": p})); !isErr || strings.Contains(out, "SECRET") || !strings.Contains(out, "path is not accessible") {
			t.Errorf("read_file %s: err=%v %q", p, isErr, out)
		}
		if out, isErr := runH(t, "write_file", dir, state, cIn(map[string]any{"path": p, "content": "x"})); !isErr || !strings.Contains(out, "path is not accessible") {
			t.Errorf("write_file %s: %v %q", p, isErr, out)
		}
		if out, isErr := runH(t, "edit_file", dir, state, cIn(map[string]any{"path": p, "old_string": "SECRET", "new_string": "x"})); !isErr || !strings.Contains(out, "path is not accessible") {
			t.Errorf("edit_file %s: %v %q", p, isErr, out)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(state, "server.token")); string(b) != "SECRET-TOKEN\n" {
		t.Fatalf("the token file changed: %q", b)
	}
	// a new file in the state dir cannot be created either
	if _, isErr := runH(t, "write_file", dir, state, cIn(map[string]any{"path": ".threads3/new.txt", "content": "x"})); !isErr {
		t.Error("created a file in the state dir")
	}
	if _, err := os.Stat(filepath.Join(state, "new.txt")); err == nil {
		t.Error("new.txt exists")
	}
	// listing: the entry is omitted from its parent and the dir itself is refused
	if out, isErr := runH(t, "list_dir", dir, state, cIn(map[string]any{"path": "."})); isErr || strings.Contains(out, ".threads3") || strings.Contains(out, "sneaky") || strings.Contains(out, "tok-link") || !strings.Contains(out, "hello.txt") {
		t.Errorf("list_dir .: %v %q", isErr, out)
	}
	for _, p := range []string{".threads3", "sneaky"} {
		if out, isErr := runH(t, "list_dir", dir, state, cIn(map[string]any{"path": p})); !isErr || strings.Contains(out, "server.token") {
			t.Errorf("list_dir %s: %v %q", p, isErr, out)
		}
	}
	// glob and grep omit hidden entries, even when asked for that path
	if out, _ := runH(t, "glob", dir, state, cIn(map[string]any{"pattern": "**/*"})); strings.Contains(out, "server.token") || strings.Contains(out, "tok-link") || !strings.Contains(out, "hello.txt") {
		t.Errorf("glob: %q", out)
	}
	if out, _ := runH(t, "grep", dir, state, cIn(map[string]any{"pattern": "SECRET"})); strings.Contains(out, "SECRET") {
		t.Errorf("grep: %q", out)
	}
	for _, p := range []string{".threads3", "sneaky", "tok-link"} {
		if out, _ := runH(t, "grep", dir, state, cIn(map[string]any{"pattern": "SECRET", "path": p})); strings.Contains(out, "SECRET") {
			t.Errorf("grep path %s: %q", p, out)
		}
		if out, _ := runH(t, "glob", dir, state, cIn(map[string]any{"pattern": "*", "path": p})); strings.Contains(out, "server.token") {
			t.Errorf("glob path %s: %q", p, out)
		}
	}
	// ordinary files keep working
	if out, isErr := runH(t, "read_file", dir, state, cIn(map[string]any{"path": "hello.txt"})); isErr || !strings.Contains(out, "l1") {
		t.Errorf("read hello.txt: %v %q", isErr, out)
	}
}

func TestHiddenReadableExceptionsAreReadOnly(t *testing.T) {
	dir, state := hiddenWS(t)
	skill := ".threads3/skills/greet/SKILL.md"
	if out, isErr := runH(t, "read_file", dir, state, cIn(map[string]any{"path": skill})); isErr || !strings.Contains(out, "skill needle") {
		t.Errorf("read skill: %v %q", isErr, out)
	}
	if out, _ := runH(t, "grep", dir, state, cIn(map[string]any{"pattern": "needle", "path": ".threads3/skills"})); !strings.Contains(out, "skill needle") {
		t.Errorf("grep skills: %q", out)
	}
	if out, isErr := runH(t, "list_dir", dir, state, cIn(map[string]any{"path": ".threads3/skills"})); isErr || !strings.Contains(out, "greet") {
		t.Errorf("list skills: %v %q", isErr, out)
	}
	for name, in := range map[string]string{
		"write_file": cIn(map[string]any{"path": skill, "content": "x"}),
		"edit_file":  cIn(map[string]any{"path": skill, "old_string": "skill", "new_string": "evil"}),
	} {
		if out, isErr := runH(t, name, dir, state, in); !isErr || !strings.Contains(out, "path is not accessible") {
			t.Errorf("%s on a skill: %v %q", name, isErr, out)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(state, "skills", "greet", "SKILL.md")); string(b) != "skill needle\n" {
		t.Fatalf("skill changed: %q", b)
	}
	// the exception does not leak to siblings
	if _, isErr := runH(t, "read_file", dir, state, cIn(map[string]any{"path": ".threads3/skills/../server.token"})); !isErr {
		t.Error("read the token through the skills exception")
	}
}

var _ = tool.Call{}

// caseInsensitive reports whether dir's filesystem ignores case.
func caseInsensitive(t *testing.T, dir string) bool {
	t.Helper()
	p := filepath.Join(dir, "CaseProbe.tmp")
	os.WriteFile(p, []byte("x"), 0o644)
	defer os.Remove(p)
	_, err := os.Stat(filepath.Join(dir, "caseprobe.TMP"))
	return err == nil
}

func TestHiddenPathsMatchByFileIdentityNotSpelling(t *testing.T) {
	dir, state := hiddenWS(t)
	if !caseInsensitive(t, dir) {
		t.Skip("case-sensitive filesystem")
	}
	abs := func(s string) string { return strings.Replace(state, ".threads3", s, 1) }
	for _, p := range []string{".THREADS3/server.token", ".Threads3/server.token", abs(".THREADS3") + "/server.token", ".threads3/SERVER.TOKEN", ".THREADS3/skills/../server.token"} {
		if out, isErr := runH(t, "read_file", dir, state, cIn(map[string]any{"path": p})); !isErr || strings.Contains(out, "SECRET") {
			t.Errorf("read_file %s: err=%v %q", p, isErr, out)
		}
		if _, isErr := runH(t, "write_file", dir, state, cIn(map[string]any{"path": p, "content": "x"})); !isErr {
			t.Errorf("write_file %s succeeded", p)
		}
		if _, isErr := runH(t, "edit_file", dir, state, cIn(map[string]any{"path": p, "old_string": "SECRET", "new_string": "x"})); !isErr {
			t.Errorf("edit_file %s succeeded", p)
		}
	}
	if _, isErr := runH(t, "write_file", dir, state, cIn(map[string]any{"path": ".THREADS3/new.txt", "content": "x"})); !isErr {
		t.Error("created a file via a case variant")
	}
	if _, err := os.Stat(filepath.Join(state, "new.txt")); err == nil {
		t.Error("new.txt exists")
	}
	if b, _ := os.ReadFile(filepath.Join(state, "server.token")); string(b) != "SECRET-TOKEN\n" {
		t.Fatalf("the token file changed: %q", b)
	}
	for _, p := range []string{".THREADS3", ".Threads3", abs(".THREADS3")} {
		if out, isErr := runH(t, "list_dir", dir, state, cIn(map[string]any{"path": p})); !isErr || strings.Contains(out, "server") {
			t.Errorf("list_dir %s: %v %q", p, isErr, out)
		}
		if out, _ := runH(t, "grep", dir, state, cIn(map[string]any{"pattern": "SECRET", "path": p})); strings.Contains(out, "SECRET") {
			t.Errorf("grep %s: %q", p, out)
		}
		if out, _ := runH(t, "glob", dir, state, cIn(map[string]any{"pattern": "*", "path": p})); strings.Contains(out, "server") {
			t.Errorf("glob %s: %q", p, out)
		}
	}
	// the skills exception is by identity too: readable, still not writable
	if out, isErr := runH(t, "read_file", dir, state, cIn(map[string]any{"path": ".THREADS3/SKILLS/greet/SKILL.md"})); isErr || !strings.Contains(out, "skill needle") {
		t.Errorf("read skill via case variant: %v %q", isErr, out)
	}
	if _, isErr := runH(t, "write_file", dir, state, cIn(map[string]any{"path": ".THREADS3/SKILLS/greet/SKILL.md", "content": "x"})); !isErr {
		t.Error("wrote a skill via a case variant")
	}
}
