package main

import (
	"context"
	"encoding/json"

	"github.com/threads3/threads3/runtime"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

// Backend is the terminal-facing surface shared by the local client and
// the remote HTTP client, so run/repl/resume/runs behave identically in
// both modes.
type Backend interface {
	Submit(ctx context.Context, req runtime.SubmitRequest) (runtime.RunRef, error)
	Get(ctx context.Context, runID string) (runtime.RunView, error)
	Watch(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error)
	Cancel(ctx context.Context, runID string) error
	Decide(ctx context.Context, d runtime.Decision) error
	ResolveOperation(ctx context.Context, r runtime.Resolution) (store.ReconciliationRecord, error)
	ProvideInput(ctx context.Context, runID, node string, value json.RawMessage) error
	ListRuns(ctx context.Context, limit int) ([]store.RunRecord, error)
}
