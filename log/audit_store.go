package log

import (
	"context"
	"crypto/ed25519"
	"errors"
)

// CheckpointConfig configures CheckpointingStore.
type CheckpointConfig struct {
	Private ed25519.PrivateKey
	KeyID   string
	// Every checkpoints after a batch that crosses a multiple of Every log
	// entries (for example every 100 entries with 100).
	Every int64
}

// CheckpointingStore wraps store so write handles periodically append a
// signed checkpoint entry. Checkpoint creation happens in the same write
// handle immediately after the triggering append; if signing or that append
// fails, Append reports the error even though the triggering entries may
// already be visible, matching the log's append/flush durability split.
func CheckpointingStore(store Store, cfg CheckpointConfig) Store {
	return &checkpointStore{store: store, cfg: cfg}
}

type checkpointStore struct {
	store Store
	cfg   CheckpointConfig
}

func (s *checkpointStore) Create(ctx context.Context, h Header) (Handle, error) {
	inner, err := s.store.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	return &checkpointHandle{Handle: inner, cfg: s.cfg, thread: inner.Header().ID}, nil
}

func (s *checkpointStore) Open(ctx context.Context, id string, access Access) (Handle, error) {
	inner, err := s.store.Open(ctx, id, access)
	if err != nil {
		return nil, err
	}
	if access != ReadWrite {
		return inner, nil
	}
	return &checkpointHandle{Handle: inner, cfg: s.cfg, thread: id}, nil
}

func (s *checkpointStore) Stat(ctx context.Context, id string) (Info, error) {
	return s.store.Stat(ctx, id)
}
func (s *checkpointStore) List(ctx context.Context) ([]Info, error) { return s.store.List(ctx) }
func (s *checkpointStore) Delete(ctx context.Context, id string) error {
	return s.store.Delete(ctx, id)
}

type checkpointHandle struct {
	Handle
	cfg    CheckpointConfig
	thread string
}

func (h *checkpointHandle) Append(ctx context.Context, es ...Entry) ([]Entry, error) {
	if len(h.cfg.Private) != ed25519.PrivateKeySize {
		return nil, errors.New("log: checkpointing store requires an ed25519 private key")
	}
	out, err := h.Handle.Append(ctx, es...)
	if err != nil || len(out) == 0 || h.cfg.Every <= 0 {
		return out, err
	}
	last := out[len(out)-1]
	before := (last.Seq + 1) - int64(len(out))
	after := last.Seq + 1
	if AuditCheckpoint.Is(last) || before/h.cfg.Every == after/h.cfg.Every {
		return out, nil
	}
	entries, err := h.Read(ctx, 0, 0)
	if err != nil {
		return out, err
	}
	checkpoint, err := SignCheckpoint(h.cfg.Private, h.cfg.KeyID, h.thread, entries)
	if err != nil {
		return out, err
	}
	if _, err := h.Handle.Append(ctx, checkpoint); err != nil {
		return out, err
	}
	return out, nil
}
