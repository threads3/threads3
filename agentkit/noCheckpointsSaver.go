package agentkit

import (
	"context"
	"errors"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// ErrNoCheckpoints is returned by every kernel-checkpoint operation on a
// session-mode agent: the session log is the history, and checkpoint writes
// would silently go nowhere.
var ErrNoCheckpoints = errors.New("agentkit: session mode keeps no kernel checkpoints (the log is the history) — use agentkit.AppendHost or session.Fork for history operations")

// noCheckpointsSaver fails every saver operation loud: session-mode agents
// compile their graph for topology and invoke-time typing only.
type noCheckpointsSaver struct{}

func (noCheckpointsSaver) Put(context.Context, checkpoint.Checkpoint) error { return ErrNoCheckpoints }
func (noCheckpointsSaver) Get(context.Context, string, string) (*checkpoint.Checkpoint, error) {
	return nil, ErrNoCheckpoints
}
func (noCheckpointsSaver) List(context.Context, string, int) ([]checkpoint.Checkpoint, error) {
	return nil, ErrNoCheckpoints
}
func (noCheckpointsSaver) PutRecord(context.Context, string, string, checkpoint.Record) error {
	return ErrNoCheckpoints
}
func (noCheckpointsSaver) Records(context.Context, string, string) ([]checkpoint.Record, error) {
	return nil, ErrNoCheckpoints
}
func (noCheckpointsSaver) DeleteThread(context.Context, string) error { return ErrNoCheckpoints }
