package e2b

import (
	"context"
	"errors"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/sandbox/remotebox"
)

func TestDeepProviderFilesAndExec(t *testing.T) {
	f, cl := newFake(t)
	var cmds []string
	f.run = func(sb, cmd string) (string, int) {
		cmds = append(cmds, cmd)
		switch {
		case strings.HasPrefix(cmd, "test -d"):
			return "f 5 1700000000.5 /home/user/workspace/notes.md\n", 0
		case strings.HasPrefix(cmd, "echo"):
			return "hello\n", 0
		}
		return "", 0
	}
	p := &DeepProvider{Client: cl}
	ctx := context.Background()
	sb, fresh, err := p.Open(ctx, "thread:a")
	if err != nil || !fresh {
		t.Fatalf("open: %v fresh=%v", err, fresh)
	}
	if err := sb.Write(ctx, "/notes.md", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if b, err := sb.Read(ctx, "/notes.md"); err != nil || string(b) != "hello" {
		t.Fatalf("read %q %v", b, err)
	}
	ls, err := sb.List(ctx, "/", true)
	if err != nil || len(ls) != 1 || ls[0].Path != "/notes.md" || ls[0].Size != 5 {
		t.Fatalf("list %+v %v", ls, err)
	}
	res, err := sb.Execute(ctx, "echo hello", time.Minute)
	if err != nil || res.Output != "hello\n" {
		t.Fatalf("exec %+v %v", res, err)
	}
	if sb.Delete(ctx, "/") == nil {
		t.Fatal("deleting the workspace root must be refused")
	}
	if _, fresh, _ := p.Open(ctx, "thread:a"); fresh {
		t.Fatal("a live sandbox must be reused")
	}
	if err := p.Close(ctx, "thread:a"); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(cmds[0], "mkdir -p '/home/user/workspace'") {
		t.Fatalf("workspace not created: %v", cmds)
	}
}

func TestDeepProviderGrep(t *testing.T) {
	f, cl := newFake(t)
	var got string
	f.run = func(sb, cmd string) (string, int) {
		if strings.Contains(cmd, "grep -rnIP") {
			got = cmd
			return "/home/user/workspace/src/a.go:3:func main() {\n/home/user/workspace/b.go:10:x:y\n", 0
		}
		return "", 0
	}
	p := &DeepProvider{Client: cl}
	ctx := context.Background()
	sb, _, err := p.Open(ctx, "thread:g")
	if err != nil {
		t.Fatal(err)
	}
	ms, err := sb.(interface {
		Grep(context.Context, deep.GrepQuery) ([]deep.GrepMatch, error)
	}).Grep(ctx, deep.GrepQuery{Pattern: "func|x", Dir: "/", Glob: "**/*.go", Max: 10})
	if err != nil || len(ms) != 2 || ms[0].Path != "/src/a.go" || ms[0].Line != 3 || ms[1].Text != "x:y" {
		t.Fatalf("grep %+v %v", ms, err)
	}
	for _, want := range []string{"--include='*.go'", "--exclude-dir='.git'", "-e 'func|x'", "| head -n 10"} {
		if !strings.Contains(got, want) {
			t.Fatalf("command %q lacks %q", got, want)
		}
	}
}

// parseLines agrees with strings.Split semantics on what sed prints.
func TestParseLines(t *testing.T) {
	sed := func(content string, from, to int) string {
		// sed -n 'from,top' | cut: every printed line ends with \n
		var b strings.Builder
		ls := strings.SplitAfter(content, "\n")
		for i, l := range ls {
			if n := i + 1; n >= from && n <= to && l != "" {
				b.WriteString(strings.TrimSuffix(l, "\n") + "\n")
			}
		}
		return b.String()
	}
	for _, content := range []string{"", "a", "a\n", "a\n\nb", "a\nb\n\n"} {
		all := strings.Split(content, "\n")
		for _, w := range [][2]int{{1, 1}, {1, 10}, {2, 2}, {3, 5}} {
			if w[0] > len(all) {
				continue
			}
			out := "OK\n\n" + strconv.Itoa(strings.Count(content, "\n")+1) + "\n" + sed(content, w[0], w[1])
			got, err := remotebox.ParseLines(out, w[0], w[1])
			want := all[w[0]-1 : min(len(all), w[1])]
			if err != nil || got.Total != len(all) || !slices.Equal(got.Lines, want) {
				t.Fatalf("%q %v: %+v %v, want %q", content, w, got, err, want)
			}
		}
	}
	if _, err := remotebox.ParseLines("NOFILE\n", 1, 1); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing: %v", err)
	}
}
