package agentkit

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/log"
)

// hostAppendTypes is the entry vocabulary a host may write outside a
// run: conversation content and edits — never scheduler records, which
// would forge execution state.
var hostAppendTypes = map[string]bool{
	log.Message.Name():     true,
	log.Injected.Name():    true,
	log.Compaction.Name():  true,
	log.ContextEdit.Name(): true,
	log.Label.Name():       true,
}

// AppendHost writes host entries into a session-mode thread's log while
// no run is in flight: virtual exchanges stitched at a run boundary, a
// host-side compaction, handoff edits. The entries go in as one batch
// claimed by a trailing host record, so recovery treats them exactly
// like a worker's result batch — intentional — instead of hiding them
// as the torn half of an append. A batch cut mid-write (no host record)
// IS hidden, the same rule torn worker entries follow.
//
// The session is single-writer: AppendHost opens its own handle, so it
// fails fast (log.ErrAlreadyOwned) if a run of the thread is live in
// any process. Writes are flushed before the handle closes.
func AppendHost(ctx context.Context, st log.Store, thread string, entries ...log.Entry) error {
	if len(entries) == 0 {
		return fmt.Errorf("agentkit: AppendHost with no entries")
	}
	for i := range entries {
		if !hostAppendTypes[entries[i].Type] {
			return fmt.Errorf("agentkit: AppendHost entry %d of type %q: hosts write conversation, not scheduler state", i, entries[i].Type)
		}
		if entries[i].ID == "" {
			entries[i].ID = entryID()
		}
	}
	h, err := st.Open(ctx, SessionID(thread), log.ReadWrite)
	if err != nil {
		return err
	}
	defer h.Close()
	ids := make([]string, len(entries))
	for i, e := range entries {
		ids[i] = e.ID
	}
	batch := append(append([]log.Entry{}, entries...), recHost.MustNew(hostRec{Entries: ids}))
	if _, err := h.Append(ctx, batch...); err != nil {
		return err
	}
	return h.Flush(ctx)
}
