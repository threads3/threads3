// Package commands loads custom slash-command templates from the project
// (.threads3/commands) and the user config dir (configDir/commands). A
// command named /name is expanded server-side into the prompt the user
// actually sends (Claude Code parity).
package commands

import (
	"fmt"
	"github.com/threads3/framework/i18n"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/threads3/framework/internal/frontmatter"
)

// Command is one named template.
type Command struct {
	Name         string `json:"name"` // e.g. "git:pr"
	Description  string `json:"description,omitempty"`
	ArgumentHint string `json:"argument_hint,omitempty"`
	Scope        string `json:"scope"` // "project" | "user"
	Path         string `json:"path"`
	Body         string `json:"-"`
}

// Result is the load outcome: commands plus non-fatal warnings.
type Result struct {
	Commands []Command `json:"commands"`
	Warnings []string  `json:"warnings,omitempty"`
}

const (
	maxCommands = 100
	maxFileSize = 32 << 10
)

var segRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,39}$`)

// Load collects commands from <workspace>/.threads3/commands and
// <configDir>/commands (deepest-first project overrides user on the same
// name). Either dir may be empty or missing.
func Load(configDir, workspace string) Result {
	var res Result
	var out []Command
	user := filepath.Join(configDir, "commands")
	out = collect(user, user, "user", &res, out)
	proj := filepath.Join(workspace, ".threads3", "commands")
	// second pass: project wins on name collisions
	base := len(out)
	out = collect(proj, proj, "project", &res, out)
	for i := base; i < len(out); i++ {
		if dup := earlier(out[i].Name, out[:i]); dup >= 0 {
			res.Warnings = append(res.Warnings, i18n.Sprintf("project command %q overrides the user command of the same name", out[i].Name))
			out = append(out[:dup], out[dup+1:]...)
			i--
		}
	}
	res.Commands = out
	return res
}

func earlier(name string, xs []Command) int {
	for i, c := range xs {
		if c.Name == name {
			return i
		}
	}
	return -1
}

func collect(root, dir, scope string, res *Result, out []Command) []Command {
	if len(out) >= maxCommands {
		res.Warnings = append(res.Warnings, i18n.T("100 commands reached: the rest are ignored"))
		return out
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	for _, e := range entries {
		p := filepath.Join(dir, e.Name())
		if e.IsDir() {
			out = collect(root, p, scope, res, out)
			continue
		}
		if !strings.HasSuffix(e.Name(), ".md") {
			continue
		}
		// symlinks escaping the command root are skipped
		if fi, err := os.Lstat(p); err == nil && fi.Mode()&os.ModeSymlink != 0 {
			if tgt, err := filepath.EvalSymlinks(p); err != nil || !strings.HasPrefix(tgt+string(filepath.Separator), dir+string(filepath.Separator)) {
				res.Warnings = append(res.Warnings, i18n.Sprintf("skipped symlink %s pointing outside", p))
				continue
			}
		}
		if st, err := os.Stat(p); err != nil || st.Size() > maxFileSize {
			res.Warnings = append(res.Warnings, i18n.Sprintf("skipped file %s (larger than 32 KiB)", p))
			continue
		}
		rel, _ := filepath.Rel(root, p)
		rel = strings.TrimSuffix(rel, ".md")
		parts := strings.Split(filepath.ToSlash(rel), "/")
		valid := true
		for _, seg := range parts {
			if !segRe.MatchString(seg) {
				valid = false
				break
			}
		}
		if !valid {
			res.Warnings = append(res.Warnings, i18n.Sprintf("skipped invalid command name %s", rel))
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		cmd := Command{Name: strings.Join(parts, ":"), Scope: scope, Path: p}
		fm, body := frontmatter.Split(string(data))
		cmd.Description = frontmatter.Field(fm, "description")
		cmd.ArgumentHint = frontmatter.Field(fm, "argument-hint")
		cmd.Body = strings.TrimLeft(body, "\r\n")
		out = append(out, cmd)
	}
	return out
}

// Expand renders the command's body for args: $ARGUMENTS → the whole
// argument string; $1…$9 → the Nth whitespace-split argument (quotes
// respected); with no placeholder and non-empty args, the args are appended.
func Expand(c Command, args string) string {
	body := c.Body
	args = strings.TrimSpace(args)
	if strings.Contains(body, "$ARGUMENTS") {
		body = strings.ReplaceAll(body, "$ARGUMENTS", args)
	}
	parts := splitArgs(args)
	for i := 1; i <= 9; i++ {
		ph := fmt.Sprintf("$%d", i)
		v := ""
		if i <= len(parts) {
			v = parts[i-1]
		}
		body = strings.ReplaceAll(body, ph, v)
	}
	if args != "" && body == c.Body {
		body += "\n\nArguments: " + args
	}
	return body
}

// splitArgs splits on whitespace, honouring single and double quotes.
func splitArgs(s string) []string {
	var out []string
	var cur strings.Builder
	var q rune
	for _, r := range s {
		switch {
		case q != 0:
			if r == q {
				q = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			q = r
		case r == ' ' || r == '\t' || r == '\n':
			if cur.Len() > 0 {
				out = append(out, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteRune(r)
		}
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}
