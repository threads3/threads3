package assets

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// GitStore stores each asset as a plain file in a dedicated git worktree.
// Versions are commit hashes; mutable labels are refs under
// refs/threads3-assets/. It uses the git command-line tool. Cross-process
// write locking uses OS file locks where available and is process-local elsewhere.
type GitStore struct {
	root       string
	lockPath   string
	ignoreStat bool
	fileMode   bool
	mu         sync.Mutex
}

var _ LabelStore = (*GitStore)(nil)

type gitMeta struct {
	MediaType string            `json:"media_type,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// NewGitStore opens the git worktree at root. The repository should be
// dedicated to assets because Put creates commits with the git author
// identity from the environment or repository config. Assets are checked out at
// assets/<kind>/<name>/content with metadata in the sibling asset.json.
func NewGitStore(root string) (*GitStore, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("assets: git root: %w", err)
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("%w git root is not a directory", ErrInvalid)
	}
	g := &GitStore{root: abs}
	inside, err := g.git(context.Background(), "rev-parse", "--is-inside-work-tree")
	if err != nil {
		return nil, err
	}
	if inside != "true" {
		return nil, fmt.Errorf("%w git root is not a worktree", ErrInvalid)
	}
	prefix, err := g.git(context.Background(), "rev-parse", "--show-prefix")
	if err != nil {
		return nil, err
	}
	if prefix != "" {
		return nil, fmt.Errorf("%w git root must be the worktree top-level", ErrInvalid)
	}
	lockPath, err := g.git(context.Background(), "rev-parse", "--git-path", "threads3-assets.lock")
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(lockPath) {
		lockPath = filepath.Join(abs, lockPath)
	}
	g.lockPath = lockPath
	if ignoreStat, err := g.git(context.Background(), "config", "--type=bool", "--get", "core.ignoreStat"); err == nil {
		g.ignoreStat = ignoreStat == "true"
	}
	g.fileMode = runtime.GOOS != "windows"
	if fileMode, err := g.git(context.Background(), "config", "--type=bool", "--get", "core.filemode"); err == nil {
		g.fileMode = fileMode == "true"
	}
	return g, nil
}

func (g *GitStore) git(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = g.root
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("assets: git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

func validGitVersion(version string) bool {
	if len(version) != 40 && len(version) != 64 {
		return false
	}
	for _, c := range version {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (g *GitStore) headCommit(ctx context.Context) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "rev-parse", "--verify", "--quiet", "HEAD")
	cmd.Dir = g.root
	out, err := cmd.CombinedOutput()
	if err == nil {
		return strings.TrimSpace(string(out)), nil
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return "", nil
	}
	return "", fmt.Errorf("assets: git rev-parse HEAD: %w: %s", err, strings.TrimSpace(string(out)))
}

func gitLiteralPaths(paths ...string) []string {
	out := make([]string, len(paths))
	for i, p := range paths {
		out[i] = ":(literal)" + filepath.ToSlash(p)
	}
	return out
}

func assetPath(kind, name string) string {
	return path.Join("assets", kind, name, "content")
}
func metaPath(p string) string { return path.Join(path.Dir(p), "asset.json") }

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

type gitEntry struct {
	mode   string
	object string
}

func parseGitTreeEntries(out string) map[string]gitEntry {
	entries := map[string]gitEntry{}
	for _, item := range strings.Split(out, "\x00") {
		if item == "" {
			continue
		}
		left, path, ok := strings.Cut(item, "\t")
		if !ok {
			continue
		}
		fields := strings.Fields(left)
		if len(fields) >= 3 {
			entries[path] = gitEntry{mode: fields[0], object: fields[2]}
		}
	}
	return entries
}

func (g *GitStore) filteredCheckoutBytes(ctx context.Context, slash string) ([]byte, error) {
	return g.gitBytes(ctx, "cat-file", "--filters", "--path="+slash, "HEAD:"+slash)
}

func (g *GitStore) filteredBlobBytes(ctx context.Context, slash, blob string) ([]byte, error) {
	return g.gitBytes(ctx, "cat-file", "--filters", "--path="+slash, blob)
}

func parseGitIndexEntries(out string) map[string]gitEntry {
	entries := map[string]gitEntry{}
	for _, item := range strings.Split(out, "\x00") {
		if item == "" {
			continue
		}
		left, path, ok := strings.Cut(item, "\t")
		if !ok {
			continue
		}
		fields := strings.Fields(left)
		if len(fields) >= 2 {
			entries[path] = gitEntry{mode: fields[0], object: fields[1]}
		}
	}
	return entries
}

func parseGitFileFlags(out string) map[string]byte {
	flags := map[string]byte{}
	for _, item := range strings.Split(out, "\x00") {
		if len(item) < 3 || item[1] != ' ' {
			continue
		}
		flags[item[2:]] = item[0]
	}
	return flags
}

func (g *GitStore) assetModes(ctx context.Context, paths ...string) (map[string]string, error) {
	modes := map[string]string{}
	for _, p := range paths {
		modes[filepath.ToSlash(p)] = "100644"
	}
	literals := gitLiteralPaths(paths...)
	treeEntries := map[string]gitEntry{}
	head, err := g.headCommit(ctx)
	if err != nil {
		return nil, err
	}
	if head != "" {
		out, err := g.gitBytes(ctx, append([]string{"ls-tree", "-z", "HEAD", "--"}, literals...)...)
		if err != nil {
			return nil, err
		}
		treeEntries = parseGitTreeEntries(string(out))
	}
	out, err := g.gitBytes(ctx, append([]string{"ls-files", "-s", "-z", "--"}, literals...)...)
	if err != nil {
		return nil, err
	}
	indexEntries := parseGitIndexEntries(string(out))
	for _, p := range paths {
		slash := filepath.ToSlash(p)
		if entry := treeEntries[slash]; entry.mode != "" {
			modes[slash] = entry.mode
		}
		if entry := indexEntries[slash]; entry.mode != "" {
			modes[slash] = entry.mode
		}
	}
	return modes, nil
}

func gitCheckoutMode(mode string) os.FileMode {
	if mode == "100755" {
		return 0o755
	}
	return 0o644
}

// worktreeDirty compares the checkout with either git's filtered worktree
// representation of HEAD or the raw blob, so conversion artifacts and
// pre-conversion checkouts are clean while byte edits remain visible even
// when git's diff machinery would hide them. Exact
// expected bytes/blob ids are the one exception: they are the residue of an
// interrupted Put retry.
func (g *GitStore) worktreeDirty(ctx context.Context, expected map[string][]byte, expectedBlobs, expectedModes map[string]string, paths ...string) (bool, error) {
	literals := gitLiteralPaths(paths...)
	treeEntries := map[string]gitEntry{}
	head, err := g.headCommit(ctx)
	if err != nil {
		return false, err
	}
	if head != "" {
		out, err := g.gitBytes(ctx, append([]string{"ls-tree", "-z", "HEAD", "--"}, literals...)...)
		if err != nil {
			return false, err
		}
		treeEntries = parseGitTreeEntries(string(out))
	}
	out, err := g.gitBytes(ctx, append([]string{"ls-files", "-s", "--debug", "-z", "--"}, literals...)...)
	if err != nil {
		return false, err
	}
	indexEntries := parseGitIndexDebugEntries(string(out))
	flagOut, err := g.gitBytes(ctx, append([]string{"ls-files", "-v", "-z", "--"}, literals...)...)
	if err != nil {
		return false, err
	}
	fileFlags := parseGitFileFlags(string(flagOut))
	for _, p := range paths {
		slash := filepath.ToSlash(p)
		if flag := fileFlags[slash]; flag != 0 && flag != 'H' && !(g.ignoreStat && flag == 'h') {
			return true, nil
		}
		info, statErr := os.Lstat(filepath.Join(g.root, p))
		fileExists := true
		if statErr != nil {
			if !errors.Is(statErr, os.ErrNotExist) {
				return false, statErr
			}
			fileExists = false
		}
		if fileExists && !info.Mode().IsRegular() {
			return true, nil
		}
		var fileData []byte
		if fileExists {
			fileData, err = os.ReadFile(filepath.Join(g.root, p))
			if err != nil {
				return false, err
			}
		}
		indexEntry := indexEntries[slash]
		headEntry := treeEntries[slash]
		if fileExists && g.fileMode && headEntry.object != "" {
			wantExec := headEntry.mode == "100755"
			gotExec := info.Mode().Perm()&0o111 != 0
			if wantExec != gotExec {
				return true, nil
			}
		}
		if fileExists && expected != nil && bytes.Equal(fileData, expected[slash]) {
			expectedEntry := gitEntry{mode: expectedModes[slash], object: expectedBlobs[slash]}
			if indexEntry.gitEntry == headEntry || indexEntry.gitEntry == expectedEntry {
				continue
			}
		}
		if fileExists && indexEntry.statValid && int64(len(fileData)) != indexEntry.statSize {
			return true, nil
		}
		if indexEntry.gitEntry != headEntry {
			return true, nil
		}
		if headEntry.object != "" {
			if !fileExists {
				return true, nil
			}
			filtered, err := g.filteredCheckoutBytes(ctx, slash)
			if err != nil {
				return false, err
			}
			raw, err := g.gitBytes(ctx, "cat-file", "blob", headEntry.object)
			if err != nil {
				return false, err
			}
			if !bytes.Equal(fileData, filtered) && !bytes.Equal(fileData, raw) {
				return true, nil
			}
			continue
		}
		if fileExists && indexEntry.object == "" {
			return true, nil // untracked files are outside the index diff
		}
	}
	return false, nil
}

// Put implements Store. It writes the exact content and metadata bytes as
// git blobs, then creates one commit object without applying worktree text
// conversion or filters. Unchanged content returns the most recent commit
// for the asset without creating a new commit. The worktree copy is for
// inspection; the object database is the source of truth.
func (g *GitStore) Put(ctx context.Context, a Asset, msg string) (Ref, error) {
	if err := validateAsset(a); err != nil {
		return Ref{}, err
	}
	if err := validateMessage(msg); err != nil {
		return Ref{}, err
	}
	if strings.TrimSpace(msg) == "" {
		msg = "Update " + a.Kind + "/" + a.Name
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	unlock, err := lockFile(ctx, g.lockPath)
	if err != nil {
		return Ref{}, err
	}
	defer unlock()

	rel := assetPath(a.Kind, a.Name)
	metaRel := metaPath(rel)
	paths := []string{filepath.ToSlash(rel), filepath.ToSlash(metaRel)}
	meta, err := json.Marshal(gitMeta{MediaType: a.MediaType, Metadata: a.Metadata})
	if err != nil {
		return Ref{}, err
	}
	meta = append(meta, '\n')
	contentBlob, err := g.hashObject(ctx, a.Data)
	if err != nil {
		return Ref{}, err
	}
	metaBlob, err := g.hashObject(ctx, meta)
	if err != nil {
		return Ref{}, err
	}
	contentCheckout, err := g.filteredBlobBytes(ctx, paths[0], contentBlob)
	if err != nil {
		return Ref{}, err
	}
	metaCheckout, err := g.filteredBlobBytes(ctx, paths[1], metaBlob)
	if err != nil {
		return Ref{}, err
	}
	expected := map[string][]byte{paths[0]: contentCheckout, paths[1]: metaCheckout}
	expectedBlobs := map[string]string{paths[0]: contentBlob, paths[1]: metaBlob}
	targetModes, err := g.assetModes(ctx, rel, metaRel)
	if err != nil {
		return Ref{}, err
	}
	// Refreshing stat information can rewrite the index blob when a raw text
	// asset is inconsistent with the configured clean filter; only refresh
	// exact round-trips and leave those rare checkouts without stat metadata.
	refreshable := true
	for path, blob := range expectedBlobs {
		clean, err := g.gitInput(ctx, expected[path], nil, "hash-object", "--path="+path, "--stdin")
		if err != nil {
			if ctx.Err() != nil {
				return Ref{}, ctx.Err()
			}
			refreshable = false
			break
		}
		if clean != blob {
			refreshable = false
			break
		}
	}
	dirty, err := g.worktreeDirty(ctx, expected, expectedBlobs, targetModes, rel, metaRel)
	if err != nil {
		return Ref{}, err
	}
	if dirty {
		return Ref{}, fmt.Errorf("assets: git worktree has uncommitted changes for %s/%s", a.Kind, a.Name)
	}

	head, err := g.headCommit(ctx)
	if err != nil {
		return Ref{}, err
	}
	indexFile, err := os.CreateTemp(filepath.Dir(g.lockPath), "index-*")
	if err != nil {
		return Ref{}, err
	}
	indexPath := indexFile.Name()
	indexFile.Close()
	if err := os.Remove(indexPath); err != nil {
		return Ref{}, err
	}
	defer os.Remove(indexPath)
	indexEnv := []string{"GIT_INDEX_FILE=" + indexPath}
	if head != "" {
		if _, err := g.gitInput(ctx, nil, indexEnv, "read-tree", head); err != nil {
			return Ref{}, err
		}
	}
	indexed, err := g.gitInput(ctx, nil, indexEnv, append([]string{"ls-files", "-s", "-z", "--"}, gitLiteralPaths(rel, metaRel)...)...)
	if err != nil {
		return Ref{}, err
	}
	existing := parseGitIndexEntries(indexed)
	unchanged := existing[paths[0]].object == contentBlob && existing[paths[1]].object == metaBlob && head != ""
	version := ""
	commit := ""
	if unchanged {
		version, err = g.git(ctx, append([]string{"log", "-1", "--format=%H", "--"}, gitLiteralPaths(rel, metaRel)...)...)
		if err != nil {
			return Ref{}, err
		}
	} else {
		info := gitIndexInfo(targetModes[paths[0]], paths[0], contentBlob) + gitIndexInfo(targetModes[paths[1]], paths[1], metaBlob)
		if _, err := g.gitInput(ctx, []byte(info), indexEnv, "update-index", "-z", "--index-info"); err != nil {
			return Ref{}, err
		}
		tree, err := g.gitInput(ctx, nil, indexEnv, "write-tree")
		if err != nil {
			return Ref{}, err
		}
		args := []string{"commit-tree", tree}
		if head != "" {
			args = append(args, "-p", head)
		}
		commit, err = g.gitInput(ctx, []byte(msg), nil, args...)
		if err != nil {
			return Ref{}, err
		}
	}
	if unchanged && version == "" {
		return Ref{}, fmt.Errorf("%w: %s/%s", ErrNotFound, a.Kind, a.Name)
	}

	// Updating HEAD is the publishing step. Keep it last so checkout or
	// real-index failures leave no visible version behind; a retry recognizes
	// the exact expected files above and completes the same write.
	if err := writeFileAtomic(filepath.Join(g.root, rel), contentCheckout, gitCheckoutMode(targetModes[paths[0]])); err != nil {
		return Ref{}, err
	}
	if err := writeFileAtomic(filepath.Join(g.root, metaRel), metaCheckout, gitCheckoutMode(targetModes[paths[1]])); err != nil {
		return Ref{}, err
	}
	info := gitIndexInfo(targetModes[paths[0]], paths[0], contentBlob) + gitIndexInfo(targetModes[paths[1]], paths[1], metaBlob)
	if _, err := g.gitInput(ctx, []byte(info), nil, "update-index", "-z", "--index-info"); err != nil {
		return Ref{}, err
	}
	if refreshable {
		refreshInput := []byte(paths[0] + "\x00" + paths[1] + "\x00")
		if _, err := g.gitInput(ctx, refreshInput, nil, "update-index", "-q", "--really-refresh", "-z", "--stdin"); err != nil {
			return Ref{}, err
		}
	}
	if commit != "" {
		if _, err := g.git(ctx, "update-ref", "HEAD", commit); err != nil {
			return Ref{}, err
		}
		version = commit
	}
	return Ref{Kind: a.Kind, Name: a.Name, Version: version, Digest: Digest(a.Data)}, nil
}

func gitIndexInfo(mode, path, blob string) string {
	return mode + " " + blob + " 0\t" + path + "\x00"
}

type gitIndexEntry struct {
	gitEntry
	statValid bool
	statSize  int64
}

func parseGitIndexDebugEntries(out string) map[string]gitIndexEntry {
	entries := map[string]gitIndexEntry{}
	data := []byte(out)
	for len(data) > 0 {
		nul := bytes.IndexByte(data, 0)
		if nul < 0 {
			break
		}
		header := string(data[:nul])
		data = data[nul+1:]
		left, path, ok := strings.Cut(header, "\t")
		if !ok {
			break
		}
		fields := strings.Fields(left)
		if len(fields) < 2 {
			break
		}
		entry := gitIndexEntry{gitEntry: gitEntry{mode: fields[0], object: fields[1]}}
		for range 5 {
			nl := bytes.IndexByte(data, byte('\n'))
			if nl < 0 {
				break
			}
			line := string(data[:nl])
			data = data[nl+1:]
			if value, ok := strings.CutPrefix(line, "  mtime: "); ok && value != "0:0" {
				entry.statValid = true
			}
			if value, ok := strings.CutPrefix(line, "  size: "); ok {
				sizeText, _, _ := strings.Cut(value, "\t")
				if size, err := strconv.ParseInt(sizeText, 10, 64); err == nil {
					entry.statSize = size
				}
			}
		}
		entries[path] = entry
	}
	return entries
}

func (g *GitStore) hashObject(ctx context.Context, data []byte) (string, error) {
	return g.gitInput(ctx, data, nil, "hash-object", "-w", "--stdin")
}

func (g *GitStore) gitInput(ctx context.Context, input []byte, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = g.root
	if input != nil {
		cmd.Stdin = bytes.NewReader(input)
	}
	if len(env) != 0 {
		cmd.Env = append(os.Environ(), env...)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("assets: git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// Get implements Store. A concrete version is a commit hash; "latest" or
// an empty version reads the newest commit touching the asset, never
// uncommitted worktree edits.
func (g *GitStore) Get(ctx context.Context, ref Ref) (Asset, error) {
	if err := ValidateRef(ref); err != nil {
		return Asset{}, err
	}
	if exactVersion(ref) && !validGitVersion(ref.Version) {
		return Asset{}, fmt.Errorf("%w git version %q", ErrInvalid, ref.Version)
	}
	if !exactVersion(ref) && ref.Digest != "" {
		history, err := g.History(ctx, ref.Kind, ref.Name)
		if err != nil {
			return Asset{}, err
		}
		for _, v := range history {
			if v.Ref.Digest == ref.Digest {
				return g.Get(ctx, v.Ref)
			}
		}
		return Asset{}, fmt.Errorf("%w: %s/%s digest %s", ErrNotFound, ref.Kind, ref.Name, ref.Digest)
	}
	rel := assetPath(ref.Kind, ref.Name)
	version := ref.Version
	if !exactVersion(ref) {
		head, err := g.headCommit(ctx)
		if err != nil {
			return Asset{}, err
		}
		if head == "" {
			return Asset{}, fmt.Errorf("%w: %s/%s", ErrNotFound, ref.Kind, ref.Name)
		}
		version, err = g.git(ctx, append([]string{"log", "-1", "--format=%H", "--"}, gitLiteralPaths(rel, metaPath(rel))...)...)
		if err != nil {
			return Asset{}, err
		}
		if version == "" {
			return Asset{}, fmt.Errorf("%w: %s/%s", ErrNotFound, ref.Kind, ref.Name)
		}
	}
	data, err := g.gitBytes(ctx, "show", version+":"+filepath.ToSlash(rel))
	if err != nil {
		return Asset{}, fmt.Errorf("%w: %s/%s@%s", ErrNotFound, ref.Kind, ref.Name, version)
	}
	digest := Digest(data)
	if err := digestMismatch(ref, digest); err != nil {
		return Asset{}, err
	}
	a := Asset{Kind: ref.Kind, Name: ref.Name, Version: version, Digest: digest, Data: data}
	if version != "" {
		if rawTime, err := g.git(ctx, "show", "-s", "--format=%ct", version); err == nil {
			if unix, err := strconv.ParseInt(rawTime, 10, 64); err == nil {
				a.CreatedAt = time.Unix(unix, 0).UTC()
			}
		}
	}
	raw, err := g.gitBytes(ctx, "show", version+":"+filepath.ToSlash(metaPath(rel)))
	if err != nil {
		return Asset{}, fmt.Errorf("assets: metadata for %s/%s@%s: %w", ref.Kind, ref.Name, version, ErrNotFound)
	}
	var meta gitMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return Asset{}, fmt.Errorf("assets: invalid metadata for %s/%s@%s: %w", ref.Kind, ref.Name, version, err)
	}
	a.MediaType = meta.MediaType
	a.Metadata = meta.Metadata
	return copyAsset(a), nil
}

func (g *GitStore) gitBytes(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = g.root
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return out, nil
}

// History implements Store, newest first.
func (g *GitStore) History(ctx context.Context, kind, name string) ([]Version, error) {
	if err := ValidateKind(kind); err != nil {
		return nil, err
	}
	if err := ValidateName(name); err != nil {
		return nil, err
	}
	head, err := g.headCommit(ctx)
	if err != nil {
		return nil, err
	}
	if head == "" {
		return nil, nil
	}
	rel := assetPath(kind, name)
	out, err := g.git(ctx, append([]string{"log", "--format=%H%x00%ct", "--"}, gitLiteralPaths(rel, metaPath(rel))...)...)
	if err != nil {
		return nil, err
	}
	if out == "" {
		return nil, nil
	}
	var versions []Version
	for _, line := range strings.Split(out, "\n") {
		parts := strings.SplitN(line, "\x00", 2)
		if len(parts) != 2 {
			continue
		}
		unix, _ := strconv.ParseInt(parts[1], 10, 64)
		asset, err := g.Get(ctx, Ref{Kind: kind, Name: name, Version: parts[0]})
		if err != nil {
			return nil, err
		}
		rawCommit, err := g.gitBytes(ctx, "cat-file", "commit", parts[0])
		if err != nil {
			return nil, err
		}
		message := ""
		if _, body, ok := bytes.Cut(rawCommit, []byte("\n\n")); ok {
			message = string(body)
		}
		versions = append(versions, Version{Ref: asset.Ref(), Message: message, CreatedAt: time.Unix(unix, 0).UTC()})
	}
	return versions, nil
}

func gitLabelRef(kind, name, label string) string {
	h := sha256.Sum256([]byte(kind + "\x00" + name + "\x00" + label))
	return "refs/threads3-assets/" + hex.EncodeToString(h[:])
}

// Label implements Store.
func (g *GitStore) Label(ctx context.Context, ref Ref, label string) error {
	if err := ValidateLabel(label); err != nil {
		return err
	}
	if !exactVersion(ref) || !validGitVersion(ref.Version) {
		return fmt.Errorf("%w label target version", ErrInvalid)
	}
	history, err := g.History(ctx, ref.Kind, ref.Name)
	if err != nil {
		return err
	}
	found := false
	for _, v := range history {
		if v.Ref.Version == ref.Version {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("%w: %s/%s@%s", ErrNotFound, ref.Kind, ref.Name, ref.Version)
	}
	if _, err := g.Get(ctx, ref); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	unlock, err := lockFile(ctx, g.lockPath)
	if err != nil {
		return err
	}
	defer unlock()
	_, err = g.git(ctx, "update-ref", gitLabelRef(ref.Kind, ref.Name, label), ref.Version)
	return err
}

// ResolveLabel implements LabelStore.
func (g *GitStore) ResolveLabel(ctx context.Context, kind, name, label string) (Ref, error) {
	if err := ValidateKind(kind); err != nil {
		return Ref{}, err
	}
	if err := ValidateName(name); err != nil {
		return Ref{}, err
	}
	if err := ValidateLabel(label); err != nil {
		return Ref{}, err
	}
	version, err := g.git(ctx, "rev-parse", gitLabelRef(kind, name, label))
	if err != nil || version == "" {
		return Ref{}, fmt.Errorf("%w: label %s on %s/%s", ErrNotFound, label, kind, name)
	}
	a, err := g.Get(ctx, Ref{Kind: kind, Name: name, Version: version})
	if err != nil {
		return Ref{}, err
	}
	return a.Ref(), nil
}
