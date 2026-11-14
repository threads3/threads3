package runtime

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

const (
	maxToolStateValue = 64 << 10
	interpStateKey    = "tool:js_eval"
)

// interpState carries a js_eval call's updated state so it commits
// atomically with the tool step in projectWritesTx.
var interpState = kernel.NewChannel[json.RawMessage]("engine_interp_state")

func checkInterpState(raw json.RawMessage) error {
	if len(raw) > maxToolStateValue {
		return fmt.Errorf("%s state exceeds 64 KiB", interpName)
	}
	return nil
}

func (e *Engine) loadInterpState(ctx context.Context, scope, taskID string) (json.RawMessage, error) {
	if taskID == "" {
		return nil, nil
	}
	var out json.RawMessage
	err := e.readTx(ctx, func(tx store.Tx) error {
		rec, err := tx.Kernel().KVGet(ctx, taskStateScope, scope+"/"+taskID, interpStateKey)
		if schema.CodeOf(err) == schema.CodeNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		out = rec.Value
		return nil
	})
	return out, err
}

func (e *Engine) saveInterpStateTx(ctx context.Context, tx store.Tx, scope, taskID string, raw json.RawMessage) error {
	if taskID == "" || len(raw) == 0 {
		return nil
	}
	if err := checkInterpState(raw); err != nil {
		return err
	}
	return tx.Kernel().KVPut(ctx, &store.KVRecord{
		Scope:     taskStateScope,
		Namespace: scope + "/" + taskID,
		Key:       interpStateKey,
		Value:     raw,
		Vector:    json.RawMessage("null"),
		UpdatedAt: e.now(),
	})
}
