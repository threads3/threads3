package log

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// NewJSONL returns a Store keeping each session as JSON Lines files under
// dir/<id>/: session.v<N>.jsonl holds a header line and one entry per
// line, appended in place. A write handle owns its session through an
// in-process registry and, on Linux and macOS, an exclusive flock on
// dir/<id>/lock, so a second writer — another process too — gets
// ErrAlreadyOwned. A crash can leave an unterminated last line (an append
// that never completed): readers ignore it and the next writer truncates
// it; any other unreadable line is ErrCorrupt. Opening a log of an older
// format version migrates it — in memory for readers, into a new
// session.v<Version>.jsonl for writers (committed generations are never
// rewritten or deleted).
func NewJSONL(dir string) Store { return &jsonlStore{dir: dir, owners: map[string]bool{}} }

// formatVersion is Version (a variable so tests can exercise migrations).
var formatVersion = Version

// migration upgrades a log from its version to the next one: the header
// line and the entry lines, raw.
type migration func(header json.RawMessage, entries []json.RawMessage) (json.RawMessage, []json.RawMessage, error)

// migrations[v] migrates a version-v log to version v+1.
var migrations = map[int]migration{1: migrateV1V2}

// migrateV1V2 wraps v1's one-entry lines in batch arrays. Entry data itself
// is unchanged; v2 only changes the physical framing.
func migrateV1V2(header json.RawMessage, entries []json.RawMessage) (json.RawMessage, []json.RawMessage, error) {
	out := make([]json.RawMessage, len(entries))
	for i, raw := range entries {
		line := make([]byte, 0, len(raw)+2)
		line = append(line, '[')
		line = append(line, raw...)
		line = append(line, ']')
		out[i] = json.RawMessage(line)
	}
	return header, out, nil
}

var genName = regexp.MustCompile(`^session\.v([0-9]+)\.jsonl$`)

type jsonlStore struct {
	dir    string
	mu     sync.Mutex
	owners map[string]bool
}

type headerLine struct {
	Type string `json:"type"`
	Header
}

func threadDirName(id string) string {
	if validIDRe.MatchString(id) {
		return id
	}
	return "~" + base64.RawURLEncoding.EncodeToString([]byte(id))
}

func decodeThreadDirName(name string) (string, bool) {
	if !strings.HasPrefix(name, "~") {
		return name, true
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(name, "~"))
	if err != nil {
		return "", false
	}
	return string(raw), true
}

func (s *jsonlStore) sessDir(id string) string { return filepath.Join(s.dir, threadDirName(id)) }

func genPath(dir string, v int) string {
	return filepath.Join(dir, "session.v"+strconv.Itoa(v)+".jsonl")
}

// latest is the session's newest generation file and its version.
func latest(dir string) (string, int, error) {
	des, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", 0, ErrNotFound
	}
	if err != nil {
		return "", 0, err
	}
	best := -1
	for _, de := range des {
		if m := genName.FindStringSubmatch(de.Name()); m != nil {
			if v, err := strconv.Atoi(m[1]); err == nil && v > best {
				best = v
			}
		}
	}
	if best < 0 {
		return "", 0, ErrNotFound
	}
	return genPath(dir, best), best, nil
}

// own registers the in-process writer of id and takes its file lock.
func (s *jsonlStore) own(id string) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owners[id] {
		return nil, ErrAlreadyOwned
	}
	unlock, err := lockFile(filepath.Join(s.sessDir(id), "lock"))
	if err != nil {
		return nil, err
	}
	s.owners[id] = true
	return func() {
		unlock()
		s.mu.Lock()
		delete(s.owners, id)
		s.mu.Unlock()
	}, nil
}

func (s *jsonlStore) Create(ctx context.Context, h Header) (Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := newHeader(h)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return nil, err
	}
	dir := s.sessDir(h.ID)
	if err := os.Mkdir(dir, 0o700); errors.Is(err, fs.ErrExist) {
		return nil, ErrExists
	} else if err != nil {
		return nil, err
	}
	release, err := s.own(h.ID)
	if err != nil {
		return nil, err
	}
	path := genPath(dir, formatVersion)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o600)
	if err != nil {
		release()
		return nil, err
	}
	line, err := json.Marshal(headerLine{Type: "session", Header: h})
	if err == nil {
		_, err = f.Write(append(line, '\n'))
	}
	if err != nil {
		f.Close()
		release()
		return nil, err
	}
	return &jsonlHandle{st: s, header: h, access: ReadWrite, log: newLog(), path: path, f: f, release: release, newDir: true}, nil
}

func (s *jsonlStore) Open(ctx context.Context, id string, access Access) (Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validThreadRe.MatchString(id) || len(id) > 256 {
		return nil, ErrNotFound
	}
	dir := s.sessDir(id)
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	h := &jsonlHandle{st: s, access: access, log: newLog()}
	if access == ReadWrite {
		release, err := s.own(id)
		if err != nil {
			return nil, err
		}
		h.release = release
	}
	if err := h.load(dir); err != nil {
		h.releaseOwner()
		return nil, err
	}
	return h, nil
}

func (s *jsonlStore) Stat(ctx context.Context, id string) (Info, error) {
	if err := ctx.Err(); err != nil {
		return Info{}, err
	}
	if !validThreadRe.MatchString(id) || len(id) > 256 {
		return Info{}, ErrNotFound
	}
	path, v, err := latest(s.sessDir(id))
	if err != nil {
		return Info{}, err
	}
	fi, err := os.Stat(path)
	if err != nil {
		return Info{}, err
	}
	lg, err := readLog(path, v)
	if err != nil {
		return Info{}, err
	}
	return Info{Header: lg.header, Entries: int64(len(lg.entries)), Updated: fi.ModTime().UTC()}, nil
}

func (s *jsonlStore) List(ctx context.Context) ([]Info, error) {
	des, err := os.ReadDir(s.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	var out []Info
	for _, de := range des {
		if !de.IsDir() {
			continue
		}
		id, ok := decodeThreadDirName(de.Name())
		if !ok {
			continue
		}
		info, err := s.Stat(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("session %s: %w", de.Name(), err)
		}
		out = append(out, info)
	}
	sortInfos(out)
	return out, nil
}

func (s *jsonlStore) Delete(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !validThreadRe.MatchString(id) || len(id) > 256 {
		return nil
	}
	dir := s.sessDir(id)
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	release, err := s.own(id)
	if err != nil {
		return err
	}
	defer release()
	return os.RemoveAll(dir)
}

// loaded is a parsed log file.
type loaded struct {
	header  Header
	entries []Entry
	good    int64 // bytes of complete lines (a torn tail starts here)
	size    int64
	mode    fs.FileMode
}

// readLog parses a generation file of version v, migrating it to the
// current version when older (migrated logs report good = -1).
func readLog(path string, v int) (*loaded, error) {
	if v > formatVersion {
		return nil, fmt.Errorf("%w: %s is version %d, this build reads up to %d", ErrFutureVersion, filepath.Base(path), v, formatVersion)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines, good := splitLines(data)
	if len(lines) == 0 {
		return nil, fmt.Errorf("%w: %s has no header", ErrCorrupt, path)
	}
	head, rest := lines[0], lines[1:]
	migrated := false
	for ; v < formatVersion; v++ {
		m, ok := migrations[v]
		if !ok {
			return nil, fmt.Errorf("%w: no migration from version %d", ErrCorrupt, v)
		}
		if head, rest, err = m(head, rest); err != nil {
			return nil, fmt.Errorf("log: migrating version %d: %w", v, err)
		}
		migrated = true
	}
	var hl headerLine
	if err := json.Unmarshal(head, &hl); err != nil || hl.Type != "session" || hl.ID == "" {
		return nil, fmt.Errorf("%w: %s: bad header", ErrCorrupt, path)
	}
	hl.Header.Version = formatVersion
	lg := &loaded{header: hl.Header, good: good, size: int64(len(data))}
	if info, statErr := os.Stat(path); statErr == nil {
		lg.mode = info.Mode().Perm()
	}
	if migrated {
		lg.good = -1
	}
	lg.entries, err = parseEntries(rest, 0)
	return lg, err
}

// splitLines returns the complete ('\n'-terminated) lines of data and
// their total length; an unterminated tail is left out.
func splitLines(data []byte) ([]json.RawMessage, int64) {
	var lines []json.RawMessage
	var good int64
	for {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			return lines, good
		}
		if line := bytes.TrimSpace(data[:i]); len(line) > 0 {
			lines = append(lines, json.RawMessage(line))
		}
		good += int64(i + 1)
		data = data[i+1:]
	}
}

func parseEntries(lines []json.RawMessage, seq int64) ([]Entry, error) {
	out := make([]Entry, 0, len(lines))
	for i, l := range lines {
		var batch []Entry
		if err := json.Unmarshal(l, &batch); err != nil || len(batch) == 0 {
			return nil, fmt.Errorf("%w: entry batch line %d", ErrCorrupt, int(seq)+i+1)
		}
		for _, e := range batch {
			want := seq + int64(len(out))
			if e.ID == "" || e.Type == "" {
				return nil, fmt.Errorf("%w: entry batch line %d", ErrCorrupt, int(seq)+i+1)
			}
			if e.Seq != want {
				return nil, fmt.Errorf("%w: entry %s has seq %d, want %d", ErrCorrupt, e.ID, e.Seq, want)
			}
			out = append(out, e)
		}
	}
	return out, nil
}

type jsonlHandle struct {
	st      *jsonlStore
	mu      sync.Mutex
	header  Header
	access  Access
	closed  bool
	log     *log
	path    string   // generation file
	offset  int64    // read handles: bytes parsed so far (-1: migrated in memory)
	f       *os.File // write handles
	broken  error    // a failed write: the file may hold a partial line
	release func()
	newDir  bool // the session directory still needs an fsync
}

func (h *jsonlHandle) releaseOwner() {
	if h.release != nil {
		h.release()
		h.release = nil
	}
}

// load reads the session's newest generation; a writer migrates an older
// one into a new generation file and truncates a torn tail.
func (h *jsonlHandle) load(dir string) error {
	path, v, err := latest(dir)
	if err != nil {
		return err
	}
	lg, err := readLog(path, v)
	if err != nil {
		return err
	}
	h.header = lg.header
	for _, e := range lg.entries {
		h.log.add(e)
	}
	if h.access != ReadWrite {
		h.path, h.offset = path, lg.good
		return nil
	}
	if v < formatVersion {
		if path, err = publish(dir, lg); err != nil {
			return err
		}
	} else if lg.good < lg.size {
		if err := os.Truncate(path, lg.good); err != nil {
			return err
		}
	}
	h.path = path
	h.f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	return err
}

// publish writes lg as the current generation of the session in dir.
func publish(dir string, lg *loaded) (string, error) {
	path := genPath(dir, formatVersion)
	tmp := path + ".tmp"
	mode := lg.mode & 0o666
	if mode == 0 {
		mode = 0o644
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return "", err
	}
	if err := f.Chmod(mode); err != nil {
		f.Close()
		return "", err
	}
	var buf bytes.Buffer
	line, err := json.Marshal(headerLine{Type: "session", Header: lg.header})
	if err != nil {
		f.Close()
		return "", err
	}
	buf.Write(append(line, '\n'))
	for _, e := range lg.entries {
		line, err := json.Marshal([]Entry{e})
		if err != nil {
			f.Close()
			return "", err
		}
		buf.Write(append(line, '\n'))
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return "", err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	syncDir(dir)
	return path, nil
}

// refresh adds entries other handles appended since the last read.
func (h *jsonlHandle) refresh() error {
	if h.access == ReadWrite {
		return nil
	}
	path, v, err := latest(filepath.Dir(h.path))
	if err != nil {
		return err
	}
	if path != h.path || h.offset < 0 {
		lg, err := readLog(path, v)
		if err != nil {
			return err
		}
		for _, e := range lg.entries[min(len(h.log.entries), len(lg.entries)):] {
			h.log.add(e)
		}
		h.path, h.offset = path, lg.good
		return nil
	}
	f, err := os.Open(h.path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Seek(h.offset, io.SeekStart); err != nil {
		return err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	lines, good := splitLines(data)
	es, err := parseEntries(lines, int64(len(h.log.entries)))
	if err != nil {
		return err
	}
	for _, e := range es {
		h.log.add(e)
	}
	h.offset += good
	return nil
}

func (h *jsonlHandle) Header() Header { return cloneHeader(h.header) }
func (h *jsonlHandle) Access() Access { return h.access }

func (h *jsonlHandle) Len() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return int64(len(h.log.entries))
}

func (h *jsonlHandle) Read(ctx context.Context, from int64, n int) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrClosed
	}
	if err := h.refresh(); err != nil {
		return nil, err
	}
	return h.log.read(from, n), nil
}

func (h *jsonlHandle) Leaf() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.log.leaf
}

func (h *jsonlHandle) SetLeaf(id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	if err := h.refresh(); err != nil {
		return err
	}
	return h.log.setLeaf(id)
}

func (h *jsonlHandle) Append(ctx context.Context, es ...Entry) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case h.closed:
		return nil, ErrClosed
	case h.access != ReadWrite:
		return nil, ErrReadOnly
	case h.broken != nil:
		return nil, fmt.Errorf("log: an earlier write failed (reopen the log): %w", h.broken)
	}
	out, err := h.log.prepare(es, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if len(out) != 0 {
		line, err := json.Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		buf.Write(append(line, '\n'))
	}
	if _, err := h.f.Write(buf.Bytes()); err != nil {
		h.broken = err
		return nil, err
	}
	h.log.commit(out)
	return slices.Clone(out), nil
}

func (h *jsonlHandle) Flush(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	return h.flush(ctx)
}

func (h *jsonlHandle) flush(ctx context.Context) error {
	if h.f == nil {
		return ctx.Err()
	}
	if err := h.f.Sync(); err != nil {
		return err
	}
	if h.newDir {
		syncDir(filepath.Dir(h.path))
		syncDir(h.st.dir)
		h.newDir = false
	}
	return ctx.Err()
}

func (h *jsonlHandle) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	var err error
	if h.f != nil {
		if h.broken == nil {
			err = h.flush(context.Background())
		}
		if cerr := h.f.Close(); err == nil {
			err = cerr
		}
	}
	h.releaseOwner()
	return err
}

// syncDir makes a directory's entries durable (best effort: not every
// platform can fsync a directory).
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}
