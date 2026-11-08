package e2b

import (
	"context"
	"strings"
	"testing"
	"time"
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
