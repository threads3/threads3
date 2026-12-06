package code

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// Checkpoint is a whole-worktree recovery commit. Ignored files are not
// captured; undoing a checkpoint restores tracked and ordinary untracked
// files and removes non-ignored files created after it.
type Checkpoint struct {
	ID      string
	Commit  string
	Message string
}

const checkpointRefPrefix = "refs/threads3/checkpoints/"

func gitOutput(ctx context.Context, dir string, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// CreateCheckpoint records the worktree in a recovery commit without
// modifying the working tree or index. A temporary index is used to include
// ordinary untracked files while respecting ignore rules.
func CreateCheckpoint(ctx context.Context, workdir, message string) (*Checkpoint, error) {
	if message == "" {
		message = "threads3 checkpoint"
	}
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	id := hex.EncodeToString(raw[:])
	tmp, err := os.MkdirTemp("", "threads3-git-index-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	env := []string{"GIT_INDEX_FILE=" + filepath.Join(tmp, "index")}
	head := true
	if _, err := gitOutput(ctx, workdir, nil, "rev-parse", "--verify", "HEAD"); err != nil {
		head = false
	}
	if head {
		if _, err := gitOutput(ctx, workdir, env, "read-tree", "HEAD"); err != nil {
			return nil, err
		}
	} else if _, err := gitOutput(ctx, workdir, env, "read-tree", "--empty"); err != nil {
		return nil, err
	}
	if _, err := gitOutput(ctx, workdir, env, "add", "-A"); err != nil {
		return nil, err
	}
	tree, err := gitOutput(ctx, workdir, env, "write-tree")
	if err != nil {
		return nil, err
	}
	args := []string{"commit-tree", tree}
	if head {
		args = append(args, "-p", "HEAD")
	}
	args = append(args, "-m", "threads3 checkpoint: "+message)
	commitEnv := []string{
		"GIT_AUTHOR_NAME=threads3",
		"GIT_AUTHOR_EMAIL=threads3@localhost",
		"GIT_COMMITTER_NAME=threads3",
		"GIT_COMMITTER_EMAIL=threads3@localhost",
	}
	commit, err := gitOutput(ctx, workdir, commitEnv, args...)
	if err != nil {
		return nil, err
	}
	if _, err := gitOutput(ctx, workdir, nil, "update-ref", checkpointRefPrefix+id, commit); err != nil {
		return nil, err
	}
	return &Checkpoint{ID: id, Commit: commit, Message: message}, nil
}

// LatestCheckpoint returns the most recently created checkpoint ref.
func LatestCheckpoint(ctx context.Context, workdir string) (*Checkpoint, error) {
	out, err := gitOutput(ctx, workdir, nil, "for-each-ref", "--sort=-creatordate", "--format=%(refname) %(objectname) %(subject)", checkpointRefPrefix)
	if err != nil {
		return nil, err
	}
	if out == "" {
		return nil, errors.New("no threads3 checkpoint")
	}
	fields := strings.Fields(strings.SplitN(out, "\n", 2)[0])
	if len(fields) < 2 {
		return nil, errors.New("malformed checkpoint ref")
	}
	ref := fields[0]
	cp := &Checkpoint{ID: strings.TrimPrefix(ref, checkpointRefPrefix), Commit: fields[1]}
	if len(fields) > 2 {
		cp.Message = strings.Join(fields[2:], " ")
	}
	return cp, nil
}

func zsplit(out string) []string {
	if out == "" {
		return nil
	}
	parts := strings.Split(strings.TrimSuffix(out, "\x00"), "\x00")
	sort.Strings(parts)
	return parts
}

// UndoCheckpoint restores a checkpoint. Files that are neither tracked nor
// ordinary untracked files (notably ignored build output) are left alone.
func UndoCheckpoint(ctx context.Context, workdir, id string) error {
	if id == "" {
		cp, err := LatestCheckpoint(ctx, workdir)
		if err != nil {
			return err
		}
		id = cp.ID
	}
	ref := checkpointRefPrefix + id
	commit, err := gitOutput(ctx, workdir, nil, "rev-parse", "--verify", ref)
	if err != nil {
		return err
	}
	before, err := gitOutput(ctx, workdir, nil, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return err
	}
	incp, err := gitOutput(ctx, workdir, nil, "ls-tree", "-r", "-z", "--name-only", commit)
	if err != nil {
		return err
	}
	if _, err := gitOutput(ctx, workdir, nil, "restore", "--source", commit, "--worktree", "--staged", "--", "."); err != nil {
		return err
	}
	keep := map[string]bool{}
	for _, p := range zsplit(incp) {
		keep[p] = true
	}
	for _, p := range zsplit(before) {
		if keep[p] || p == "" {
			continue
		}
		if err := os.Remove(filepath.Join(workdir, filepath.FromSlash(p))); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove post-checkpoint file %s: %w", p, err)
		}
	}
	return nil
}
