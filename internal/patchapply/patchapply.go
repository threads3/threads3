// Package patchapply executes validated coding patches with compensating
// rollback over the small file-operation surface shared by local and remote
// coding workspaces.
package patchapply

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"time"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/tools/coding"
)

// Backend is the mutation surface needed by apply_patch. Listing and exact
// directory probes stay optional capabilities: rollback only requires the
// three operations below, but implementations that can expose type information
// are consulted before a missing path is treated as a regular file.
type Backend interface {
	Read(ctx context.Context, path string) ([]byte, error)
	Write(ctx context.Context, path string, data []byte) error
	Delete(ctx context.Context, path string) error
}

// directoryChecker is an optional exact type probe for backends whose
// primary interface cannot distinguish a missing file from a directory.
type directoryChecker interface {
	IsDirectory(ctx context.Context, path string) (bool, error)
}

// symlinkChecker is an optional exact type probe. Symlinks cannot be
// represented by the byte-oriented rollback snapshot, so deleting one cannot
// be compensated faithfully.
type symlinkChecker interface {
	IsSymlink(ctx context.Context, path string) (bool, error)
}

// listBackend is the standard backend.Backend listing surface. Several
// remote ReadFile implementations intentionally test "is a regular file"
// and report directories as fs.ErrNotExist; without this check, rollback of
// a failed add could mistake a pre-existing directory for a file it created
// and recursively delete user data.
type listBackend interface {
	List(ctx context.Context, dir string, recursive bool) ([]backend.FileInfo, error)
}

// OperationFailure describes a backend write/delete failure after a patch
// had already been validated. Err is the operation failure. RollbackErr is
// non-nil when compensation itself failed; in that case the workspace may
// contain a mixture of original and patched bytes and the error must not be
// presented as a clean rollback.
type OperationFailure struct {
	Operation   string
	Path        string
	Err         error
	RollbackErr error
}

func (e *OperationFailure) Error() string {
	if e.RollbackErr != nil {
		return fmt.Sprintf("%s %s: %v; rollback incomplete: %v", e.Operation, e.Path, e.Err, e.RollbackErr)
	}
	return fmt.Sprintf("%s %s: %v; rolled back the whole patch", e.Operation, e.Path, e.Err)
}

// Unwrap exposes both the original operation failure and any rollback
// failure to errors.Is/errors.As without deciding which one is more
// important for a machine consumer.
func (e *OperationFailure) Unwrap() []error {
	if e.RollbackErr != nil {
		return []error{e.Err, e.RollbackErr}
	}
	return []error{e.Err}
}

type fileState struct {
	content []byte
	exists  bool
}

// Apply plans and executes ops as one logical file operation. resolve maps
// patch-relative paths to backend paths; display maps them back for errors.
// Passing nil display uses the backend path itself.
//
// The Backend protocol is not transactional, so atomicity here means:
//
//  1. every target is snapshotted before validation;
//  2. validation reads only that snapshot, never a second version;
//  3. any validation failure returns before the first write;
//  4. an operational write/delete failure triggers reverse-order
//     compensation for every operation attempted, including the failed one
//     because a backend write may have partially replaced its destination;
//  5. rollback is detached from caller cancellation but bounded to two
//     minutes, so neither cancellation nor a dead backend can silently turn a
//     partial patch into permanent corruption or an endless tool call.
//
// This cannot serialize concurrent external writers or restore metadata that
// Backend does not expose (for example file modes). Rollback removes created
// files, but empty parent directories created as a write side effect may
// remain because the minimal Backend contract cannot prove whether they were
// newly created or already existed. Callers that need strict concurrency
// control must provide it underneath Backend.
func Apply(ctx context.Context, b Backend, ops []coding.PatchOp, resolve, display func(string) string) ([]coding.PatchChange, error) {
	if display == nil {
		display = func(p string) string { return p }
	}
	var paths []string
	seen := map[string]string{}
	claim := func(raw, resolved string) error {
		if previous, ok := seen[resolved]; ok {
			return fmt.Errorf("%q and %q both resolve to %s", previous, raw, display(resolved))
		}
		seen[resolved] = raw
		paths = append(paths, resolved)
		return nil
	}
	var destructive []string
	destructiveSeen := map[string]bool{}
	markDestructive := func(p string) {
		if !destructiveSeen[p] {
			destructiveSeen[p] = true
			destructive = append(destructive, p)
		}
	}
	for _, op := range ops {
		source := resolve(op.Path)
		if err := claim(op.Path, source); err != nil {
			return nil, fmt.Errorf("%w (nothing was changed)", err)
		}
		// ParsePatch does not compare paths after resolve; catching aliases here
		// prevents two operations in one supposedly atomic patch from racing for
		// the same backend file. A move-to-self is not a second operation.
		if op.MoveTo != "" {
			destination := resolve(op.MoveTo)
			if destination != source {
				if err := claim(op.MoveTo, destination); err != nil {
					return nil, fmt.Errorf("%w (nothing was changed)", err)
				}
				markDestructive(source)
			}
		}
		if op.Kind == coding.PatchDelete {
			markDestructive(source)
		}
	}
	for _, p := range destructive {
		isLink, err := inspectSymlink(ctx, b, p)
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w (nothing was changed)", display(p), err)
		}
		if isLink {
			return nil, fmt.Errorf("%s is a symbolic link; apply_patch cannot delete or move it atomically (nothing was changed)", display(p))
		}
	}
	states, err := snapshot(ctx, b, paths, display)
	if err != nil {
		return nil, fmt.Errorf("prepare rollback: %w (nothing was changed)", err)
	}
	changes, err := coding.PlanPatch(ops, resolve, stateReader(states))
	if err != nil {
		return nil, fmt.Errorf("%w (nothing was changed)", err)
	}
	for i, ch := range changes {
		operation, opErr := "write", error(nil)
		if ch.Delete {
			operation, opErr = "delete", b.Delete(ctx, ch.Path)
		} else {
			opErr = b.Write(ctx, ch.Path, ch.Content)
		}
		if opErr == nil {
			continue
		}
		failure := &OperationFailure{Operation: operation, Path: display(ch.Path), Err: opErr}
		// Include i: the failed write/delete is not specified to be atomic on
		// every backend, so even the current path may hold partial replacement
		// data or other partial mutation side effects.
		if rollbackErr := rollback(ctx, b, states, changes[:i+1], display); rollbackErr != nil {
			failure.RollbackErr = rollbackErr
		}
		return nil, failure
	}
	return changes, nil
}

// snapshot reads every destination exactly once and records absence as a
// distinct state. Validation and rollback must share this map: interpreting
// one version and restoring another can silently discard an external edit.
func snapshot(ctx context.Context, b Backend, paths []string, display func(string) string) (map[string]fileState, error) {
	states := make(map[string]fileState, len(paths))
	for _, p := range paths {
		if _, ok := states[p]; ok {
			continue
		}
		data, err := b.Read(ctx, p)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			isDir, inspectErr := inspectDirectory(ctx, b, p)
			switch {
			case inspectErr != nil:
				return nil, fmt.Errorf("inspect %s: %w", display(p), inspectErr)
			case isDir:
				return nil, fmt.Errorf("%s is a directory", display(p))
			}
			states[p] = fileState{}
		case err != nil:
			return nil, fmt.Errorf("read current %s: %w", display(p), err)
		default:
			// Backend implementations are not required to return a fresh copy,
			// so copy the bytes before writes can mutate a shared buffer.
			states[p] = fileState{content: append([]byte(nil), data...), exists: true}
		}
	}
	return states, nil
}

// inspectSymlink answers whether p itself is a symlink when the backend can
// prove it. Backends without the probe ordinarily have no symlink concept;
// treating the answer as false keeps apply_patch available on those virtual
// filesystems while POSIX-like backends fail closed for links.
func inspectSymlink(ctx context.Context, b Backend, p string) (bool, error) {
	checker, ok := b.(symlinkChecker)
	if !ok {
		return false, nil
	}
	isLink, err := checker.IsSymlink(ctx, p)
	if errors.Is(err, backend.ErrUnsupported) {
		return false, nil
	}
	return isLink, err
}

// inspectDirectory answers whether p is a directory when the backend can
// prove it. Backends without either optional surface return false: their
// delete implementations may still be recursive, but most local/store/state
// backends do expose List, and remote executor adapters expose IsDirectory.
func inspectDirectory(ctx context.Context, b Backend, p string) (bool, error) {
	if p == "/" {
		return true, nil
	}
	if checker, ok := b.(directoryChecker); ok {
		isDir, err := checker.IsDirectory(ctx, p)
		if !errors.Is(err, backend.ErrUnsupported) {
			return isDir, err
		}
	}
	lister, ok := b.(listBackend)
	if !ok {
		return false, nil
	}
	entries, err := lister.List(ctx, path.Dir(p), false)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.Path == p {
			return entry.IsDir, nil
		}
	}
	return false, nil
}

func stateReader(states map[string]fileState) func(string) ([]byte, error) {
	return func(p string) ([]byte, error) {
		state := states[p]
		if !state.exists {
			return nil, fs.ErrNotExist
		}
		return append([]byte(nil), state.content...), nil
	}
}

// rollback restores the original state of every attempted change in reverse
// order. Reverse order matters for renames, whose plan writes the destination
// before deleting the source. Cleanup is detached from caller cancellation but
// bounded, so a dead backend fails compensation explicitly instead of hanging.
func rollback(ctx context.Context, b Backend, states map[string]fileState, applied []coding.PatchChange, display func(string) string) error {
	return rollbackWithTimeout(ctx, b, states, applied, display, 2*time.Minute)
}

func rollbackWithTimeout(ctx context.Context, b Backend, states map[string]fileState, applied []coding.PatchChange, display func(string) string, timeout time.Duration) error {
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	var errs []error
	for i := len(applied) - 1; i >= 0; i-- {
		if err := rollbackCtx.Err(); err != nil {
			errs = append(errs, fmt.Errorf("stop remaining restores: %w", err))
			break
		}
		p := applied[i].Path
		state, ok := states[p]
		if !ok {
			continue
		}
		var err error
		if state.exists {
			err = b.Write(rollbackCtx, p, state.content)
		} else {
			err = b.Delete(rollbackCtx, p)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("restore %s: %w", display(p), err))
		}
	}
	return errors.Join(errs...)
}
