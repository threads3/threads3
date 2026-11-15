package remotebox

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/backend"
	"github.com/threads3/framework/deep"
)

// DeepProvider serves deep agents' sandboxes (deep.SandboxProvider): one
// sandbox per key (thread or agent, deep.SandboxConfig.Scope). Virtual
// paths ("/src/main.go") live under Root inside the sandbox.
type DeepProvider struct {
	Driver   Driver
	TTL      time.Duration // default 30m, extended when a sandbox is reopened
	Internet bool
	Root     string // default /home/user/workspace

	mu    sync.Mutex
	boxes map[string]Instance
}

func (p *DeepProvider) ttl() time.Duration {
	if p.TTL > 0 {
		return p.TTL
	}
	return 30 * time.Minute
}

func (p *DeepProvider) root() string {
	if p.Root != "" {
		return p.Root
	}
	return "/home/user/workspace"
}

// Open returns key's sandbox, creating it (fresh) when none is live.
func (p *DeepProvider) Open(ctx context.Context, key string) (deep.Sandbox, bool, error) {
	p.mu.Lock()
	sb := p.boxes[key]
	p.mu.Unlock()
	if sb != nil {
		if err := sb.Keepalive(ctx, p.ttl()); err == nil {
			return &deepBox{p: p, sb: sb}, false, nil
		}
	}
	sb, err := p.Driver.Create(ctx, CreateOptions{TTL: p.ttl(), Internet: p.Internet, Labels: map[string]string{"threads3.key": key}})
	if err != nil {
		return nil, false, err
	}
	b := &deepBox{p: p, sb: sb}
	mctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if _, err := sb.Exec(mctx, "mkdir -p "+ShQuote(p.root()), "/", nil); err != nil { // the root is no cwd yet
		_ = sb.Kill(context.Background())
		return nil, false, err
	}
	p.mu.Lock()
	if p.boxes == nil {
		p.boxes = map[string]Instance{}
	}
	p.boxes[key] = sb
	p.mu.Unlock()
	return b, true, nil
}

// Close kills key's sandbox.
func (p *DeepProvider) Close(ctx context.Context, key string) error {
	p.mu.Lock()
	sb := p.boxes[key]
	delete(p.boxes, key)
	p.mu.Unlock()
	if sb == nil {
		return nil
	}
	return sb.Kill(ctx)
}

// deepBox is one sandbox as a deep.Sandbox.
type deepBox struct {
	p  *DeepProvider
	sb Instance
}

func (b *deepBox) name() string        { return strings.ToLower(b.p.Driver.Name()) }
func (b *deepBox) abs(p string) string { return path.Join(b.p.root(), path.Clean("/"+p)) }

func (b *deepBox) sh(ctx context.Context, cmd string, timeout time.Duration) (deep.ExecResult, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var out bytes.Buffer
	res, err := b.sb.Exec(ctx, cmd, b.p.root(), func(chunk []byte) {
		if out.Len() < 1<<20 {
			out.Write(chunk)
		}
	})
	return deep.ExecResult{Output: out.String(), ExitCode: res.ExitCode, TimedOut: res.TimedOut}, err
}

func (b *deepBox) Read(ctx context.Context, p string) ([]byte, error) {
	return b.sb.ReadFile(ctx, b.abs(p))
}

func (b *deepBox) Write(ctx context.Context, p string, data []byte) error {
	return b.sb.WriteFile(ctx, b.abs(p), data)
}

func (b *deepBox) Delete(ctx context.Context, p string) error {
	if path.Clean("/"+p) == "/" {
		return fmt.Errorf("%s: refusing to delete the workspace root", b.name())
	}
	res, err := b.sh(ctx, "rm -rf -- "+ShQuote(b.abs(p)), time.Minute)
	if err == nil && res.ExitCode != 0 {
		err = fmt.Errorf("%s: delete: %s", b.name(), strings.TrimSpace(res.Output))
	}
	return err
}

// List uses find: "<type> <size> <mtime> <path>" per entry.
func (b *deepBox) List(ctx context.Context, dir string, recursive bool) ([]deep.FileInfo, error) {
	depth := "-mindepth 1 -maxdepth 1"
	if recursive {
		depth = "-mindepth 1 -type f"
	}
	res, err := b.sh(ctx, fmt.Sprintf("test -d %[1]s || exit 0; find %[1]s %[2]s -printf '%%y %%s %%T@ %%p\\n'", ShQuote(b.abs(dir)), depth), time.Minute)
	if err != nil {
		return nil, err
	}
	if res.ExitCode != 0 {
		return nil, fmt.Errorf("%s: list: %s", b.name(), strings.TrimSpace(res.Output))
	}
	var out []deep.FileInfo
	for _, line := range strings.Split(strings.TrimSpace(res.Output), "\n") {
		f := strings.SplitN(line, " ", 4)
		if len(f) != 4 {
			continue
		}
		size, _ := strconv.ParseInt(f[1], 10, 64)
		secs, _ := strconv.ParseFloat(f[2], 64)
		rel := strings.TrimPrefix(f[3], b.p.root())
		if rel == "" {
			rel = "/"
		}
		out = append(out, deep.FileInfo{Path: rel, Size: size, IsDir: f[0] == "d", ModTime: time.Unix(int64(secs), 0).UTC()})
	}
	return out, nil
}

// GrepCommand is the sandbox grep of both hosts: Perl regexps (closest
// to the tools' RE2), recursive, binary files and the shared ignored
// directories skipped, "path:line:text" lines, at most max (0 = all).
// glob filters by base name (its last element).
func GrepCommand(pattern, target, glob string, max int) string {
	cmd := "grep -rnIP --color=never"
	for _, d := range deep.IgnoredDirs {
		cmd += " --exclude-dir=" + ShQuote(d)
	}
	if glob != "" {
		cmd += " --include=" + ShQuote(glob[strings.LastIndex(glob, "/")+1:])
	}
	cmd += " -e " + ShQuote(pattern) + " -- " + ShQuote(target)
	if max > 0 {
		cmd += fmt.Sprintf(" | head -n %d", max)
	}
	return cmd
}

// Grep runs one grep in the sandbox ("path:line:text" per match).
func (b *deepBox) Grep(ctx context.Context, q deep.GrepQuery) ([]deep.GrepMatch, error) {
	cmd := GrepCommand(q.Pattern, b.abs(q.Dir), q.Glob, q.Max)
	res, err := b.sh(ctx, "test -e "+ShQuote(b.abs(q.Dir))+" || exit 0; "+cmd, 2*time.Minute)
	if err != nil {
		return nil, err
	}
	if res.ExitCode > 1 { // 1 = no match
		return nil, fmt.Errorf("%s: grep: %s", b.name(), strings.TrimSpace(res.Output))
	}
	var out []deep.GrepMatch
	for _, line := range strings.Split(strings.TrimRight(res.Output, "\n"), "\n") {
		file, rest, ok := strings.Cut(line, ":")
		num, text, ok2 := strings.Cut(rest, ":")
		n, err := strconv.Atoi(num)
		if !ok || !ok2 || err != nil {
			continue
		}
		rel := strings.TrimPrefix(file, b.p.root())
		out = append(out, deep.GrepMatch{Path: path.Clean("/" + rel), Line: n, Text: text})
	}
	return out, nil
}

func (b *deepBox) Execute(ctx context.Context, command string, timeout time.Duration) (deep.ExecResult, error) {
	return b.ExecuteStream(ctx, command, timeout, nil)
}

// ExecuteStream implements deep.StreamExecutor.
func (b *deepBox) ExecuteStream(ctx context.Context, command string, timeout time.Duration, out func([]byte)) (deep.ExecResult, error) {
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var all bytes.Buffer
	res, err := b.sb.Exec(ctx, command, b.p.root(), func(chunk []byte) {
		if all.Len() < 1<<20 {
			all.Write(chunk)
		}
		if out != nil {
			out(chunk)
		}
	})
	return deep.ExecResult{Output: all.String(), ExitCode: res.ExitCode, TimedOut: res.TimedOut}, err
}

// ReadLines implements deep.LineReader with one command in the sandbox:
// the head (base64), the line count and the window (sed), lines cut at
// deep's MaxLine — only the window crosses the network.
func (b *deepBox) ReadLines(ctx context.Context, p string, offset, limit int) (deep.Lines, error) {
	end := offset + limit - 1
	cmd := fmt.Sprintf(`f=%s; [ -f "$f" ] || { echo NOFILE; exit 0; }; echo OK; head -c %d "$f" | base64 | tr -d '\n'; echo; echo $(( $(wc -l < "$f") + 1 )); sed -n '%d,%dp' "$f" | cut -b1-%d`,
		ShQuote(b.abs(p)), backend.HeadSize, offset, end, backend.MaxLine+1)
	res, err := b.sh(ctx, cmd, 2*time.Minute)
	if err != nil {
		return deep.Lines{}, err
	}
	if res.ExitCode != 0 {
		return deep.Lines{}, fmt.Errorf("%s: read: %s", b.name(), strings.TrimSpace(res.Output))
	}
	return ParseLines(res.Output, offset, end)
}

// ParseLines reads ReadLines' command output.
func ParseLines(out string, offset, end int) (deep.Lines, error) {
	status, rest, _ := strings.Cut(out, "\n")
	if status == "NOFILE" {
		return deep.Lines{}, fs.ErrNotExist
	}
	head64, rest, _ := strings.Cut(rest, "\n")
	count, window, _ := strings.Cut(rest, "\n")
	head, err := base64.StdEncoding.DecodeString(head64)
	total, err2 := strconv.Atoi(strings.TrimSpace(count))
	if status != "OK" || err != nil || err2 != nil {
		return deep.Lines{}, errors.New("read: unexpected output")
	}
	var lines []string
	if window = strings.TrimSuffix(window, "\n"); window != "" {
		lines = strings.Split(window, "\n")
	}
	// sed has no line after a final newline; strings.Split has an empty one
	for want := min(end, total) - offset + 1; len(lines) < want; {
		lines = append(lines, "")
	}
	return deep.Lines{Head: head, Lines: lines, Total: total}, nil
}

var _ deep.SandboxProvider = (*DeepProvider)(nil)
