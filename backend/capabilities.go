package backend

import (
	"bufio"
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/threads3/threads3/sandbox"
)

// LineReader is an optional Backend capability: a window of a file's
// lines read where the file is, so read_file with offset/limit on a large
// log neither loads it whole nor moves it over the network. ReadLines
// returns ErrUnsupported to let the caller Read the file instead.
type LineReader interface {
	ReadLines(ctx context.Context, path string, offset, limit int) (Lines, error)
}

// Lines is a window of a file (offset is 1-based): Head is the file's
// first HeadSize bytes (or all of it) for type detection, Lines the lines
// offset..offset+len-1 split on "\n" as strings.Split does (a trailing
// newline ends with an empty line), each at most MaxLine bytes plus one,
// Total the file's line count.
type Lines struct {
	Head  []byte
	Lines []string
	Total int
}

// HeadSize and MaxLine bound what ReadLines returns.
const (
	HeadSize = 8 << 10
	MaxLine  = 4 << 10
)

// ScanLines reads a window from r in one pass, keeping only the window.
func ScanLines(r io.Reader, offset, limit int) (Lines, error) {
	br := bufio.NewReaderSize(r, 64<<10)
	var out Lines
	head, err := br.Peek(HeadSize)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
		return out, err
	}
	out.Head = slices.Clone(head)
	n := 0
	for {
		n++
		keep := n >= offset && n < offset+limit
		var line []byte
		done := false
		for {
			frag, err := br.ReadSlice('\n')
			if keep && len(line) <= MaxLine {
				line = append(line, frag[:min(len(frag), MaxLine+1-len(line))]...)
			}
			if err == nil {
				break
			}
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if !errors.Is(err, io.EOF) {
				return out, err
			}
			done = true
			break
		}
		if keep {
			if len(line) > 0 && line[len(line)-1] == '\n' {
				line = line[:len(line)-1]
			}
			out.Lines = append(out.Lines, string(line))
		}
		if done {
			out.Total = n
			return out, nil
		}
	}
}

// ReadLines implements LineReader for a directory (os.Root).
func (b *dirBackend) ReadLines(_ context.Context, p string, offset, limit int) (Lines, error) {
	r, err := b.open()
	if err != nil {
		return Lines{}, err
	}
	defer r.Close()
	f, err := r.Open(rel(p))
	if err != nil {
		return Lines{}, err
	}
	defer f.Close()
	return ScanLines(f, offset, limit)
}

// ReadLines delegates to the backend serving p.
func (c *composite) ReadLines(ctx context.Context, p string, offset, limit int) (Lines, error) {
	if lr, ok := c.pick(p).(LineReader); ok {
		return lr.ReadLines(ctx, p, offset, limit)
	}
	return Lines{}, ErrUnsupported
}

// StreamExecutor is an optional Executor capability: the command's output
// as it is produced (the execute tool streams it live; a timed-out command
// keeps what it printed).
type StreamExecutor interface {
	ExecuteStream(ctx context.Context, command string, timeout time.Duration, out func([]byte)) (ExecResult, error)
}

// ExecuteStream runs command on x, streaming its output when x can.
func ExecuteStream(ctx context.Context, x Executor, command string, timeout time.Duration, out func([]byte)) (ExecResult, error) {
	if s, ok := x.(StreamExecutor); ok && out != nil {
		return s.ExecuteStream(ctx, command, timeout, out)
	}
	return x.Execute(ctx, command, timeout)
}

func (c *compositeExec) ExecuteStream(ctx context.Context, command string, timeout time.Duration, out func([]byte)) (ExecResult, error) {
	return ExecuteStream(ctx, c.def.(Executor), command, timeout, out)
}

// BatchWriter and BatchReader are optional Backend capabilities moving
// many files in one round trip (Deep Agents' upload_files /
// download_files), e.g. an archive into a remote sandbox.
type BatchWriter interface {
	WriteFiles(ctx context.Context, files map[string][]byte) error
}

// BatchReader reads many files in one round trip (see BatchWriter).
type BatchReader interface {
	// ReadFiles returns the files found (absent paths are left out).
	ReadFiles(ctx context.Context, paths []string) (map[string][]byte, error)
}

// batchConcurrency bounds the parallel fallback of WriteFiles / ReadFiles.
const batchConcurrency = 8

// WriteFiles writes files with b's BatchWriter, else up to 8 at a time.
func WriteFiles(ctx context.Context, b Backend, files map[string][]byte) error {
	if bw, ok := b.(BatchWriter); ok {
		return bw.WriteFiles(ctx, files)
	}
	paths := slices.Sorted(maps.Keys(files))
	return parallel(ctx, paths, func(ctx context.Context, p string) error {
		if err := b.Write(ctx, p, files[p]); err != nil {
			return errors.Join(errors.New(p), err)
		}
		return nil
	})
}

// ReadFiles reads paths with b's BatchReader, else up to 8 at a time;
// absent files are left out.
func ReadFiles(ctx context.Context, b Backend, paths []string) (map[string][]byte, error) {
	if br, ok := b.(BatchReader); ok {
		return br.ReadFiles(ctx, paths)
	}
	var mu sync.Mutex
	out := map[string][]byte{}
	err := parallel(ctx, paths, func(ctx context.Context, p string) error {
		data, err := b.Read(ctx, p)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return errors.Join(errors.New(p), err)
		}
		mu.Lock()
		out[p] = data
		mu.Unlock()
		return nil
	})
	return out, err
}

func parallel(ctx context.Context, items []string, fn func(context.Context, string) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sem := make(chan struct{}, batchConcurrency)
	var wg sync.WaitGroup
	for _, it := range items {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if err := fn(ctx, it); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// ShellRules are extra OS-sandbox denials for a backend's shell, as
// virtual paths (deep compiles its file permission rules into them).
type ShellRules struct {
	DenyRead, AllowRead, DenyWrite []string
}

// ShellRestrictor is a backend whose shell runs in an OS sandbox it can
// tighten (LocalShell, a Composite over one).
type ShellRestrictor interface {
	// RestrictShell returns the backend with r added to its sandbox.
	RestrictShell(r ShellRules) Backend
}

// RestrictShell adds r to a LocalShell's sandbox spec (paths below root);
// ModeNone (no sandbox) has nothing to enforce them and stays as is.
func (b *localShell) RestrictShell(r ShellRules) Backend {
	if b.spec.Mode == sandbox.ModeNone {
		return b
	}
	host := func(ps []string) []string {
		out := make([]string, len(ps))
		for i, p := range ps {
			out[i] = filepath.Join(b.root, filepath.FromSlash(Clean(p)))
		}
		return out
	}
	spec := b.spec
	spec.DenyRead = append(slices.Clone(spec.DenyRead), host(r.DenyRead)...)
	spec.AllowRead = append(slices.Clone(spec.AllowRead), host(r.AllowRead)...)
	spec.DenyWrite = append(slices.Clone(spec.DenyWrite), host(r.DenyWrite)...)
	return &localShell{dirBackend: b.dirBackend, spec: spec}
}

// RestrictShell restricts the default backend's shell (the one execute
// runs in).
func (c *compositeExec) RestrictShell(r ShellRules) Backend {
	sr, ok := c.def.(ShellRestrictor)
	if !ok {
		return c
	}
	return &compositeExec{&composite{def: sr.RestrictShell(r), routes: c.routes}}
}
