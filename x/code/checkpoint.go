package code

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Checkpoint is a whole-worktree recovery commit. Ignored files are not
// captured; undoing a checkpoint restores tracked and ordinary untracked
// files and removes non-ignored files created after it. Inode/hard-link
// topology is not part of the recovery contract.
type Checkpoint struct {
	ID      string
	Commit  string
	Message string
}

const checkpointRefPrefix = "refs/worktree/threads3/checkpoints/"

// ErrCheckpointNotFound marks an exact checkpoint ID that is well formed but
// absent from this linked worktree. It is intentionally separate from Git or
// object-reading errors: callers that create safety backups before destructive
// recovery need to reject an unresolved operator target without treating a
// transient repository failure as a user typo.
var ErrCheckpointNotFound = errors.New("threads3 checkpoint not found")

func checkpointIndexRef(id string) string { return checkpointRefPrefix + id + "-index" }
func checkpointMetaRef(id string) string  { return checkpointRefPrefix + id + "-meta" }

// CheckpointRefs returns the exact linked-worktree refs that make one checkpoint
// portable. Host-owned migration or backup transport must copy all three refs
// together: the commit ref carries the worktree snapshot, the index ref carries
// the staged-index companion needed by undo, and the metadata ref preserves the
// operator-readable checkpoint record. The checkpoint namespace remains an
// implementation contract; callers must not construct or rewrite those refs by
// string concatenation because future recovery versions may change their shape.
func CheckpointRefs(id string) (commit, index, meta string, err error) {
	if !validCheckpointID(id) {
		return "", "", "", fmt.Errorf("malformed checkpoint id %q", id)
	}
	base := checkpointRefPrefix + id
	return base, checkpointIndexRef(id), checkpointMetaRef(id), nil
}

func gitCmd(ctx context.Context, dir string, env []string, args ...string) *exec.Cmd {
	// Recovery operations must not execute repository-configured hooks. Blob
	// contents are copied with --no-filters, so clean/smudge filters do not
	// execute either. Replacement refs are mutable history rewriting rather
	// than part of checkpoint object identity, so object lookup must ignore
	// them as well; otherwise restoring a content-addressed checkpoint could
	// silently produce whichever bytes a later replace ref substituted.
	args = append([]string{"--no-replace-objects", "-c", "core.hooksPath=" + os.DevNull}, args...)
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	return cmd
}

func gitRaw(ctx context.Context, dir string, env []string, args ...string) ([]byte, error) {
	cmd := gitCmd(ctx, dir, env, args...)
	var out, errb bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errb.String()))
	}
	return out.Bytes(), nil
}

func gitOutput(ctx context.Context, dir string, env []string, args ...string) (string, error) {
	out, err := gitRaw(ctx, dir, env, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func gitBlobSize(ctx context.Context, workdir, oid string) (int64, error) {
	out, err := gitOutput(ctx, workdir, nil, "cat-file", "-s", oid)
	if err != nil {
		return 0, err
	}
	size, err := strconv.ParseInt(out, 10, 64)
	if err != nil || size < 0 {
		return 0, fmt.Errorf("malformed git blob size %q", out)
	}
	return size, nil
}

// hashBlobReader hashes bytes with Git's blob object format while streaming the
// input. Recovery uses this for exact comparisons so a large ignored replacement
// or checkpoint blob does not need to be resident in memory merely to prove that
// leaving the current file untouched is exact.
func hashBlobReader(ctx context.Context, workdir string, input io.Reader) (string, error) {
	cmd := gitCmd(ctx, workdir, nil, "hash-object", "--no-filters", "--stdin")
	var out, errb bytes.Buffer
	cmd.Stdin = input
	cmd.Stdout = &out
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git hash-object: %w: %s", err, strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func zsplitRaw(out []byte) []string {
	out = bytes.TrimSuffix(out, []byte{0})
	if len(out) == 0 {
		return nil
	}
	parts := bytes.Split(out, []byte{0})
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		res = append(res, string(p))
	}
	sort.Strings(res)
	return res
}

type indexEntry struct {
	mode, oid, stage, path string
}

func readIndexEntries(ctx context.Context, workdir string) (map[string]indexEntry, error) {
	out, err := gitRaw(ctx, workdir, nil, "ls-files", "-s", "-z")
	if err != nil {
		return nil, err
	}
	res := map[string]indexEntry{}
	for _, rec := range bytes.Split(bytes.TrimSuffix(out, []byte{0}), []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		tab := bytes.IndexByte(rec, '\t')
		if tab < 0 {
			continue
		}
		meta := strings.Fields(string(rec[:tab]))
		if len(meta) != 3 {
			continue
		}
		e := indexEntry{mode: meta[0], oid: meta[1], stage: meta[2], path: string(rec[tab+1:])}
		res[e.path] = e
	}
	return res, nil
}

func hashObjectBytes(ctx context.Context, workdir string, data []byte) (string, error) {
	cmd := gitCmd(ctx, workdir, nil, "hash-object", "-w", "--no-filters", "--stdin")
	var out, errb bytes.Buffer
	cmd.Stdin = bytes.NewReader(data)
	cmd.Stdout = &out
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git hash-object: %w: %s", err, strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func hashFiles(ctx context.Context, workdir string, paths []string) (map[string]string, error) {
	res := make(map[string]string, len(paths))
	if len(paths) == 0 {
		return res, nil
	}
	root, err := os.OpenRoot(workdir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	type result struct {
		path, oid string
		err       error
	}
	jobs := make(chan string)
	results := make(chan result)
	workers := min(4, len(paths))
	for range workers {
		go func() {
			for p := range jobs {
				f, err := root.Open(filepath.FromSlash(p))
				if err != nil {
					results <- result{path: p, err: err}
					continue
				}
				cmd := gitCmd(ctx, workdir, nil, "hash-object", "-w", "--no-filters", "--stdin")
				var out, errb bytes.Buffer
				cmd.Stdin = f
				cmd.Stdout = &out
				cmd.Stderr = &errb
				runErr := cmd.Run()
				_ = f.Close()
				if runErr != nil {
					results <- result{path: p, err: fmt.Errorf("git hash-object: %w: %s", runErr, strings.TrimSpace(errb.String()))}
				} else {
					results <- result{path: p, oid: strings.TrimSpace(out.String())}
				}
			}
		}()
	}
	go func() {
		for _, p := range paths {
			jobs <- p
		}
		close(jobs)
	}()
	var firstErr error
	for range paths {
		r := <-results
		if r.err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("hash %s: %w", r.path, r.err)
			}
			continue
		}
		res[r.path] = r.oid
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return res, nil
}

func hasSymlinkParent(workdir, p string) (bool, error) {
	parent := filepath.Dir(filepath.FromSlash(p))
	if parent == "." {
		return false, nil
	}
	cur := workdir
	for part := range strings.SplitSeq(parent, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		st, err := os.Lstat(cur)
		if err != nil {
			return false, err
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return true, nil
		}
	}
	return false, nil
}

func snapshotWorktree(ctx context.Context, workdir, tmp string) (string, string, error) {
	listed, err := gitRaw(ctx, workdir, nil, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return "", "", err
	}
	index, err := readIndexEntries(ctx, workdir)
	if err != nil {
		return "", "", err
	}
	paths := zsplitRaw(listed)
	var regular []string
	type item struct {
		mode, oid, path string
		perm            os.FileMode
	}
	var items []item
	pending := map[string]bool{}
	for _, p := range paths {
		full := filepath.Join(workdir, filepath.FromSlash(p))
		st, err := os.Lstat(full)
		if err != nil {
			continue
		}
		if st.Mode().IsRegular() {
			if symlink, err := hasSymlinkParent(workdir, p); err != nil {
				continue
			} else if symlink {
				return "", "", fmt.Errorf("checkpoint path %q is below a symlinked directory", p)
			}
		}
		if st.IsDir() {
			if e := index[p]; e.mode == "160000" && e.stage == "0" {
				items = append(items, item{mode: e.mode, oid: e.oid, path: p})
			}
			continue
		}
		if st.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(full)
			if err != nil {
				return "", "", err
			}
			oid, err := hashObjectBytes(ctx, workdir, []byte(target))
			if err != nil {
				return "", "", err
			}
			items = append(items, item{mode: "120000", oid: oid, path: p})
			continue
		}
		if !st.Mode().IsRegular() {
			continue
		}
		regular = append(regular, p)
		pending[p] = true
		mode := "100644"
		if st.Mode().Perm()&0o111 != 0 {
			mode = "100755"
		}
		items = append(items, item{mode: mode, path: p, perm: st.Mode().Perm()})
	}
	hashes, err := hashFiles(ctx, workdir, regular)
	if err != nil {
		return "", "", err
	}
	var indexInfo bytes.Buffer
	kept := items[:0]
	for _, it := range items {
		if pending[it.path] {
			oid, ok := hashes[it.path]
			if !ok {
				return "", "", fmt.Errorf("missing object for %q", it.path)
			}
			it.oid = oid
		}
		kept = append(kept, it)
		fmt.Fprintf(&indexInfo, "%s %s\t%s\x00", it.mode, it.oid, it.path)
	}
	var modeData bytes.Buffer
	for _, it := range items {
		if it.mode == "100644" || it.mode == "100755" {
			modeData.WriteString(it.path)
			modeData.WriteByte(0)
			fmt.Fprintf(&modeData, "%o", it.perm)
			modeData.WriteByte(0)
		}
	}
	env := []string{"GIT_INDEX_FILE=" + filepath.Join(tmp, "index")}
	cmd := gitCmd(ctx, workdir, env, "update-index", "-z", "--index-info")
	cmd.Stdin = &indexInfo
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", "", fmt.Errorf("git update-index: %w: %s", err, strings.TrimSpace(string(out)))
	}
	tree, err := gitOutput(ctx, workdir, env, "write-tree")
	if err != nil {
		return "", "", err
	}
	modeBlob, err := hashObjectBytes(ctx, workdir, modeData.Bytes())
	if err != nil {
		return "", "", err
	}
	return tree, modeBlob, nil
}

func requireGitWorktreeRoot(ctx context.Context, workdir string) error {
	raw, err := gitRaw(ctx, workdir, nil, "rev-parse", "--show-toplevel")
	if err != nil {
		return err
	}
	top := strings.TrimSuffix(string(raw), "\n")
	abs, err := filepath.Abs(workdir)
	if err != nil {
		return err
	}
	a, err1 := filepath.EvalSymlinks(abs)
	b, err2 := filepath.EvalSymlinks(top)
	if err1 != nil || err2 != nil || a != b {
		return fmt.Errorf("checkpoints require the workspace to be the git worktree root (%s)", top)
	}
	out, err := gitRaw(ctx, workdir, nil, "ls-files", "-t", "-z")
	if err != nil {
		return err
	}
	for _, rec := range zsplitRaw(out) {
		if strings.HasPrefix(rec, "S ") {
			return errors.New("checkpoints do not support sparse or skip-worktree entries")
		}
	}
	index, err := readIndexEntries(ctx, workdir)
	if err != nil {
		return err
	}
	for _, e := range index {
		if e.mode == "160000" {
			return fmt.Errorf("checkpoints do not support submodule %q", e.path)
		}
	}
	return nil
}

// CreateCheckpoint records the worktree in a recovery commit without
// modifying the working tree or index. A temporary index is used to include
// ordinary untracked files while respecting ignore rules. Blob bytes are
// copied without Git filters, so creating a checkpoint never executes a
// repository-configured filter or hook.
func CreateCheckpoint(ctx context.Context, workdir, message string) (*Checkpoint, error) {
	if err := requireGitWorktreeRoot(ctx, workdir); err != nil {
		return nil, err
	}
	if message == "" {
		message = "threads3 checkpoint"
	}
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	for i := range 8 {
		raw[i] = byte(uint64(time.Now().UnixNano()) >> (56 - 8*i))
	}
	id := hex.EncodeToString(raw[:])
	tmp, err := os.MkdirTemp("", "threads3-git-index-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	tree, modeBlob, err := snapshotWorktree(ctx, workdir, tmp)
	if err != nil {
		return nil, err
	}
	indexTree, err := gitOutput(ctx, workdir, nil, "write-tree")
	if err != nil {
		return nil, fmt.Errorf("checkpoint requires a merge-conflict-free index: %w", err)
	}
	head := true
	if _, err := gitOutput(ctx, workdir, nil, "rev-parse", "--verify", "HEAD"); err != nil {
		head = false
	}
	commitEnv := []string{
		"GIT_AUTHOR_NAME=threads3",
		"GIT_AUTHOR_EMAIL=threads3@localhost",
		"GIT_COMMITTER_NAME=threads3",
		"GIT_COMMITTER_EMAIL=threads3@localhost",
	}
	commitTree := func(tree, msg string) (string, error) {
		args := []string{"commit-tree", tree}
		if head {
			args = append(args, "-p", "HEAD")
		}
		args = append(args, "-m", msg)
		return gitOutput(ctx, workdir, commitEnv, args...)
	}
	commit, err := commitTree(tree, "threads3 checkpoint: "+message)
	if err != nil {
		return nil, err
	}
	indexCommit, err := commitTree(indexTree, "threads3 checkpoint index: "+message)
	if err != nil {
		return nil, err
	}
	metaIndex := filepath.Join(tmp, "meta-index")
	metaEnv := []string{"GIT_INDEX_FILE=" + metaIndex}
	if _, err := gitOutput(ctx, workdir, metaEnv, "read-tree", "--empty"); err != nil {
		return nil, err
	}
	metaInfo := "100644 " + modeBlob + "\t.threads3-modes\x00"
	cmd := gitCmd(ctx, workdir, metaEnv, "update-index", "-z", "--index-info")
	cmd.Stdin = strings.NewReader(metaInfo)
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("git update-index: %w: %s", err, strings.TrimSpace(string(out)))
	}
	metaTree, err := gitOutput(ctx, workdir, metaEnv, "write-tree")
	if err != nil {
		return nil, err
	}
	metaCommit, err := commitTree(metaTree, "threads3 checkpoint metadata: "+message)
	if err != nil {
		return nil, err
	}
	if _, err := gitOutput(ctx, workdir, nil, "update-ref", checkpointMetaRef(id), metaCommit); err != nil {
		return nil, err
	}
	if _, err := gitOutput(ctx, workdir, nil, "update-ref", checkpointIndexRef(id), indexCommit); err != nil {
		return nil, err
	}
	if _, err := gitOutput(ctx, workdir, nil, "update-ref", checkpointRefPrefix+id, commit); err != nil {
		return nil, err
	}
	return &Checkpoint{ID: id, Commit: commit, Message: message}, nil
}

// LookupCheckpoint resolves one exact checkpoint ID in this linked worktree.
// refs/worktree is per-worktree, unlike ordinary refs, so an ID created in one
// task worktree is correctly reported as absent in another worktree of the
// same repository. The lookup reads only the primary recovery ref; index and
// permission metadata remain optional compatibility data consumed by undo.
func LookupCheckpoint(ctx context.Context, workdir, id string) (*Checkpoint, error) {
	if err := requireGitWorktreeRoot(ctx, workdir); err != nil {
		return nil, err
	}
	if !validCheckpointID(id) {
		return nil, fmt.Errorf("invalid checkpoint id %q", id)
	}
	ref := checkpointRefPrefix + id
	args := []string{"for-each-ref", "--format=%(refname) %(objectname) %(subject)", ref}
	cmd := gitCmd(ctx, workdir, nil, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	// for-each-ref can exit successfully while omitting exactly the requested
	// corrupt loose ref and printing only a warning. A missing checkpoint is an
	// operator-input condition, but a corrupt checkpoint is repository damage;
	// conflating them would let hosts skip safety validation precisely when the
	// recovery namespace needs manual repair.
	for _, line := range strings.Split(stderr.String(), "\n") {
		broken, ok := strings.CutPrefix(strings.TrimSpace(line), "warning: ignoring broken ref ")
		if ok && broken == ref {
			return nil, fmt.Errorf("malformed checkpoint ref %s: %s", ref, strings.TrimSpace(stderr.String()))
		}
	}
	out := strings.TrimSpace(stdout.String())
	if out == "" {
		return nil, fmt.Errorf("%w %q", ErrCheckpointNotFound, id)
	}
	fields := strings.Fields(out)
	if len(fields) < 2 || fields[0] != ref {
		return nil, errors.New("malformed checkpoint ref")
	}
	cp := &Checkpoint{ID: id, Commit: fields[1]}
	if len(fields) > 2 {
		cp.Message = strings.Join(fields[2:], " ")
	}
	return cp, nil
}

// LatestCheckpoint returns the most recently created checkpoint ref of this
// linked worktree (refs/worktree is per-worktree, unlike ordinary refs).
func LatestCheckpoint(ctx context.Context, workdir string) (*Checkpoint, error) {
	out, err := gitOutput(ctx, workdir, nil, "for-each-ref", "--sort=-refname", "--format=%(refname) %(objectname) %(subject)", checkpointRefPrefix)
	if err != nil {
		return nil, err
	}
	if out == "" {
		return nil, errors.New("no threads3 checkpoint")
	}
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || strings.HasSuffix(fields[0], "-index") || strings.HasSuffix(fields[0], "-meta") {
			continue
		}
		cp := &Checkpoint{ID: strings.TrimPrefix(fields[0], checkpointRefPrefix), Commit: fields[1]}
		if len(fields) > 2 {
			cp.Message = strings.Join(fields[2:], " ")
		}
		return cp, nil
	}
	return nil, errors.New("malformed checkpoint ref")
}

type treeEntry struct {
	mode, typ, oid, path string
}

func readTree(ctx context.Context, workdir, commit string) ([]treeEntry, error) {
	out, err := gitRaw(ctx, workdir, nil, "ls-tree", "-r", "-z", commit)
	if err != nil {
		return nil, err
	}
	var res []treeEntry
	for _, rec := range bytes.Split(bytes.TrimSuffix(out, []byte{0}), []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		tab := bytes.IndexByte(rec, '\t')
		if tab < 0 {
			return nil, errors.New("malformed git tree record")
		}
		meta := strings.Fields(string(rec[:tab]))
		if len(meta) != 3 {
			return nil, errors.New("malformed git tree metadata")
		}
		res = append(res, treeEntry{mode: meta[0], typ: meta[1], oid: meta[2], path: string(rec[tab+1:])})
	}
	return res, nil
}

func safeTreePath(p string) bool {
	if p == "" || strings.ContainsRune(p, 0) || filepath.IsAbs(filepath.FromSlash(p)) || filepath.VolumeName(filepath.FromSlash(p)) != "" {
		return false
	}
	for part := range strings.SplitSeq(strings.ReplaceAll(p, "\\", "/"), "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func validCheckpointID(id string) bool {
	if len(id) != 24 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func prepareCheckpointParent(root *os.Root, rel string) error {
	parent := filepath.Dir(rel)
	if parent == "." {
		return nil
	}
	cur := ""
	for part := range strings.SplitSeq(parent, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		if cur == "" {
			cur = part
		} else {
			cur = filepath.Join(cur, part)
		}
		st, err := root.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if err := root.Mkdir(cur, 0o755); err != nil {
					return err
				}
				continue
			}
			return err
		}
		if st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
			continue
		}
		if err := root.Remove(cur); err != nil {
			return err
		}
		if err := root.Mkdir(cur, 0o755); err != nil {
			return err
		}
	}
	return nil
}

func readCheckpointModes(ctx context.Context, workdir, id string) map[string]os.FileMode {
	out := map[string]os.FileMode{}
	data, err := gitRaw(ctx, workdir, nil, "cat-file", "blob", checkpointMetaRef(id)+":.threads3-modes")
	if err != nil {
		return out
	}
	for len(data) > 0 {
		nul := bytes.IndexByte(data, 0)
		if nul < 0 {
			break
		}
		path := string(data[:nul])
		data = data[nul+1:]
		nul = bytes.IndexByte(data, 0)
		if nul < 0 {
			break
		}
		if mode, err := strconv.ParseUint(string(data[:nul]), 8, 32); err == nil && mode <= 0o777 {
			out[path] = os.FileMode(mode)
		}
		data = data[nul+1:]
	}
	return out
}

func validateCheckpointConflicts(root *os.Root, entries []treeEntry) error {
	for _, e := range entries {
		if e.typ != "blob" || !safeTreePath(e.path) {
			continue
		}
		rel := filepath.FromSlash(e.path)
		parent := filepath.Dir(rel)
		if parent != "." {
			cur := ""
			for part := range strings.SplitSeq(parent, string(filepath.Separator)) {
				if part == "" || part == "." {
					continue
				}
				if cur == "" {
					cur = part
				} else {
					cur = filepath.Join(cur, part)
				}
				st, err := root.Lstat(cur)
				if err == nil && (!st.IsDir() || st.Mode()&os.ModeSymlink != 0) {
					return fmt.Errorf("checkpoint parent %s is occupied by a post-checkpoint file; remove it and retry undo", cur)
				}
			}
		}
		st, err := root.Lstat(rel)
		if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			continue
		}
		children, err := fs.ReadDir(root.FS(), rel)
		if err != nil {
			return err
		}
		if len(children) != 0 {
			return fmt.Errorf("cannot replace non-empty directory %s without risking ignored files; remove it and retry undo", rel)
		}
	}
	return nil
}

func checkpointFilePerm(executable bool, checkpointPerm os.FileMode, hasCheckpointPerm bool, existing os.FileInfo) os.FileMode {
	perm := os.FileMode(0o600)
	if executable {
		perm = 0o700
	}
	if hasCheckpointPerm {
		return checkpointPerm & 0o777
	}
	if existing != nil && existing.Mode().IsRegular() {
		perm = existing.Mode().Perm()
		if executable {
			if perm&0o400 != 0 {
				perm |= 0o100
			}
			if perm&0o040 != 0 {
				perm |= 0o010
			}
			if perm&0o004 != 0 {
				perm |= 0o001
			}
			if perm&0o111 == 0 {
				perm |= 0o100
			}
		} else {
			perm &^= 0o111
		}
	}
	return perm
}

// unchangedCheckpointBlob reports whether the ignored path already contains the
// exact checkpointed blob and permission bits that undo would write. This check
// must include permissions as well as bytes: ignored files are absent from
// safety checkpoints, so even chmodding an ignored file into the checkpointed
// state would mutate outside the recoverable state.
func unchangedCheckpointBlob(ctx context.Context, workdir string, root *os.Root, rel, oid string, executable, symlink bool, checkpointPerm os.FileMode, hasCheckpointPerm bool) (bool, error) {
	existing, err := root.Lstat(rel)
	if err != nil {
		return false, err
	}
	if symlink {
		if existing.Mode()&os.ModeSymlink == 0 {
			return false, nil
		}
		target, err := root.Readlink(rel)
		if err != nil {
			return false, err
		}
		hash, err := hashBlobReader(ctx, workdir, strings.NewReader(target))
		if err != nil {
			return false, err
		}
		return hash == oid, nil
	}
	if !existing.Mode().IsRegular() {
		return false, nil
	}
	if existing.Mode().Perm() != checkpointFilePerm(executable, checkpointPerm, hasCheckpointPerm, existing) {
		return false, nil
	}
	wantSize, err := gitBlobSize(ctx, workdir, oid)
	if err != nil {
		return false, err
	}
	if existing.Size() != wantSize {
		return false, nil
	}
	file, err := root.Open(rel)
	if err != nil {
		return false, err
	}
	hash, hashErr := hashBlobReader(ctx, workdir, file)
	closeErr := file.Close()
	if hashErr != nil {
		return false, hashErr
	}
	if closeErr != nil {
		return false, closeErr
	}
	return hash == oid, nil
}

func writeCheckpointFile(root *os.Root, rel string, data []byte, executable bool, checkpointPerm os.FileMode, hasCheckpointPerm bool) error {
	var existing os.FileInfo
	if st, err := root.Lstat(rel); err == nil {
		existing = st
	}
	if existing != nil && existing.IsDir() && existing.Mode()&os.ModeSymlink == 0 {
		entries, err := fs.ReadDir(root.FS(), rel)
		if err != nil {
			return err
		}
		if len(entries) != 0 {
			return fmt.Errorf("cannot replace non-empty directory %s without risking ignored files; remove it and retry undo", rel)
		}
	}
	perm := checkpointFilePerm(executable, checkpointPerm, hasCheckpointPerm, existing)
	if existing != nil && existing.Mode().IsRegular() {
		cur, err := root.ReadFile(rel)
		if err == nil && bytes.Equal(cur, data) {
			if existing.Mode().Perm() == perm {
				return nil
			}
			if !multipleLinks(existing) {
				return root.Chmod(rel, perm)
			}
		}
	}
	if existing != nil {
		if existing.IsDir() && existing.Mode()&os.ModeSymlink == 0 {
			if err := root.RemoveAll(rel); err != nil {
				return err
			}
		} else if err := root.Remove(rel); err != nil {
			return err
		}
	}
	if err := root.WriteFile(rel, data, perm); err != nil {
		return err
	}
	return root.Chmod(rel, perm)
}

// UndoCheckpoint restores a checkpoint without deleting files that are
// ignored before or after recovery. An existing ignored file is not overwritten
// even when the checkpoint contains an older ordinary-untracked copy of the
// same path, because recovery checkpoints cannot contain that ignored current
// content and overwriting it would be irreversible. If that content is required
// for exact recovery (checkpoint-tracked data or ignore rules that control
// cleanup), UndoCheckpoint fails before mutating the worktree rather than
// reporting a successful partial restore.
func UndoCheckpoint(ctx context.Context, workdir, id string) error {
	if err := requireGitWorktreeRoot(ctx, workdir); err != nil {
		return err
	}
	if id == "" {
		cp, err := LatestCheckpoint(ctx, workdir)
		if err != nil {
			return err
		}
		id = cp.ID
	}
	if !validCheckpointID(id) {
		return fmt.Errorf("invalid checkpoint id %q", id)
	}
	checkpoint, err := LookupCheckpoint(ctx, workdir, id)
	if err != nil {
		return err
	}
	commit := checkpoint.Commit
	entries, err := readTree(ctx, workdir, commit)
	if err != nil {
		return err
	}
	keep := map[string]bool{}
	modes := readCheckpointModes(ctx, workdir, id)
	root, err := os.OpenRoot(workdir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := validateCheckpointConflicts(root, entries); err != nil {
		return err
	}
	ignored, err := gitRaw(ctx, workdir, nil, "ls-files", "-z", "--others", "--ignored", "--exclude-standard")
	if err != nil {
		return err
	}
	ignoredBefore := map[string]bool{}
	for _, path := range zsplitRaw(ignored) {
		keep[path] = true
		ignoredBefore[path] = true
	}
	indexSource := commit
	if indexCommit, err := gitOutput(ctx, workdir, nil, "rev-parse", "--verify", checkpointIndexRef(id)); err == nil {
		indexSource = indexCommit
	}
	indexEntries, err := readTree(ctx, workdir, indexSource)
	if err != nil {
		return err
	}
	checkpointTracked := map[string]bool{}
	for _, e := range indexEntries {
		checkpointTracked[e.path] = true
	}
	for _, e := range entries {
		if e.typ != "blob" || !ignoredBefore[e.path] {
			continue
		}
		// Ignored ordinary-untracked blobs can be omitted from the restore, but
		// two shapes require exactness. A checkpoint-tracked path must re-enter
		// the index with its checkpoint bytes, while an ignore-rule file
		// determines which other files survive cleanup. When the existing blob
		// already matches exactly, omitting the write is exact recovery. When it
		// differs, skipping would make a successful undo diverge from the
		// checkpoint and overwriting would be unrecoverable because no safety
		// checkpoint can contain the ignored bytes. Fail before any mutation.
		tracked := checkpointTracked[e.path]
		ignoreRules := e.path == ".gitignore" || strings.HasSuffix(e.path, "/.gitignore")
		if !tracked && !ignoreRules {
			continue
		}
		mode, hasMode := modes[e.path]
		unchanged, err := unchangedCheckpointBlob(ctx, workdir, root, filepath.FromSlash(e.path), e.oid, e.mode == "100755", e.mode == "120000", mode, hasMode)
		if err != nil {
			return fmt.Errorf("inspect ignored checkpoint file %s: %w", e.path, err)
		}
		if unchanged {
			continue
		}
		if tracked {
			return fmt.Errorf("cannot restore checkpoint-tracked file %s while it is ignored", e.path)
		}
		return fmt.Errorf("cannot restore ignored ignore-rule file %s without changing cleanup semantics", e.path)
	}
	for _, e := range entries {
		if !safeTreePath(e.path) {
			return fmt.Errorf("unsafe checkpoint path %q", e.path)
		}
		keep[e.path] = true
		if e.typ != "blob" {
			continue
		}
		if ignoredBefore[e.path] {
			// Checkpoints intentionally do not capture ignored files. Ordinary
			// untracked data is preserved rather than overwritten, and the
			// preflight above has already proven that any tracked or ignore-rule
			// blob reaching this branch is byte-for-byte identical to the
			// checkpoint, so leaving it untouched is exact recovery.
			continue
		}
		data, err := gitRaw(ctx, workdir, nil, "cat-file", "blob", e.oid)
		if err != nil {
			return err
		}
		rel := filepath.FromSlash(e.path)
		if err := prepareCheckpointParent(root, rel); err != nil {
			return err
		}
		if e.mode == "120000" {
			if _, err := root.Lstat(rel); err == nil {
				if err := root.Remove(rel); err != nil {
					return err
				}
			}
			if err := root.Symlink(string(data), rel); err != nil {
				return fmt.Errorf("restore symlink %s: %w", e.path, err)
			}
			continue
		}
		mode, hasMode := modes[e.path]
		if err := writeCheckpointFile(root, rel, data, e.mode == "100755", mode, hasMode); err != nil {
			return err
		}
	}
	if _, err := gitOutput(ctx, workdir, nil, "read-tree", indexSource); err != nil {
		return err
	}
	// List after the ignore rules have been restored: a file ignored at the
	// checkpoint must survive even when the turn temporarily removed the rule.
	after, err := gitRaw(ctx, workdir, nil, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return err
	}
	for _, p := range zsplitRaw(after) {
		if keep[p] || p == "" {
			continue
		}
		rel := filepath.FromSlash(p)
		st, err := root.Lstat(rel)
		if err != nil || st.IsDir() {
			continue
		}
		if err := root.Remove(rel); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove post-checkpoint file %s: %w", p, err)
		}
	}
	return nil
}
