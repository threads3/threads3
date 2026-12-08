// Package patchapply executes validated coding patches with compensating
// rollback over the small file-operation surface shared by local and remote
// coding workspaces.
package patchapply

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/threads3/threads3/tools/coding"
)

// Backend is the mutation surface needed by apply_patch. It intentionally
// does not include listing or execution: rollback only has to know how to
// inspect, replace and remove files.
type Backend interface {
	Read(ctx context.Context, path string) ([]byte, error)
	Write(ctx context.Context, path string, data []byte) error
	Delete(ctx context.Context, path string) error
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
//  5. rollback uses a non-cancelled context so caller cancellation does not
//     turn a partial patch into permanent corruption.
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
			}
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
// before deleting the source. Cleanup deliberately uses context.WithoutCancel:
// abandoning rollback because the caller cancelled would leave the partial
// patch behind, which is exactly what apply_patch must avoid.
func rollback(ctx context.Context, b Backend, states map[string]fileState, applied []coding.PatchChange, display func(string) string) error {
	rollbackCtx := context.WithoutCancel(ctx)
	var errs []error
	for i := len(applied) - 1; i >= 0; i-- {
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
