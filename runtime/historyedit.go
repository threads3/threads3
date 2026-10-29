package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/internal/tokens"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// HistoryMessage is one stored message of the active context.
type HistoryMessage struct {
	Seq     int64
	Message schema.Message
}

// HistoryEdit is a middleware's proposal to fold the start of the stored
// active context into a summary — what LangChain middleware does by
// returning new messages from a node hook, made durable: the middleware
// only proposes; the engine validates the result and commits it at the
// turn boundary in one transaction (new records for the summary and the
// kept tail, a moved context start, a history.edited event), the same way
// context compaction commits. The folded records stay in the store
// (audits, transcripts and forks still see them); recovery reads the
// committed context and never re-runs the proposal.
type HistoryEdit struct {
	// ThroughSeq folds every active message with Seq <= ThroughSeq.
	ThroughSeq int64 `json:"through_seq"`
	// Summary becomes the first (user) message of the new context.
	Summary string `json:"summary"`
	// Archive stores the folded transcript as a blob and points the
	// summary at it (read_blob), when the engine has a blob store.
	Archive bool `json:"archive,omitempty"`
	// Reason is recorded on the history.edited event.
	Reason string `json:"reason,omitempty"`
}

// History returns the stored active context this call was built from
// (oldest first, read-only: the blocks are shared with the engine).
// Empty outside the engine unless set with SetHistory.
func (c *ModelCall) History() []HistoryMessage { return c.history }

// SetHistory sets what History returns (tests and contract checks; the
// engine sets it before the hooks run).
func (c *ModelCall) SetHistory(h []HistoryMessage) { c.history = h }

// ProposeHistoryEdit, from before_agent / before_model, asks the engine to
// fold the active context through e.ThroughSeq into e.Summary. One
// proposal per call (the first wins). When it is valid the engine commits
// it and prepares the turn again on the new context — so a hook must not
// propose again once its fold is in place (derive the proposal from the
// history, e.g. "a marker not yet folded"). An invalid proposal (unknown
// seq, a tail that breaks tool_use/tool_result pairing, a second edit in
// the same turn) is noted and dropped, or fails the run when mw fails
// closed. Pending state writes of a preparation that ends in an edit are
// discarded: the turn is prepared again.
func (c *ModelCall) ProposeHistoryEdit(mw string, e HistoryEdit) {
	if !c.permit(PermHistoryEdit) {
		return
	}
	if c.edit != nil {
		c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: "history edit ignored: " + c.editBy + " already proposed one", Decision: DecisionNote})
		return
	}
	c.edit, c.editBy = &e, mw
	c.notes = append(c.notes, MiddlewareNote{Middleware: mw, Hook: c.hook, Note: fmt.Sprintf("proposed folding the history through seq %d", e.ThroughSeq), Decision: DecisionHistoryEdit})
}

type historyEditedData struct {
	Middleware       string `json:"middleware"`
	Reason           string `json:"reason,omitempty"`
	ReplacedFromSeq  int64  `json:"replaced_from_seq"`
	ReplacedToSeq    int64  `json:"replaced_to_seq"`
	ContextStartSeq  int64  `json:"context_start_seq"`
	SummaryMessageID string `json:"summary_message_id"`
	EstBefore        int64  `json:"est_tokens_before"`
	EstAfter         int64  `json:"est_tokens_after"`
	Archive          string `json:"archive,omitempty"`
}

// historyEdits remembers the turn of each run's last applied edit while
// its worker lives: at most one edit per turn, so a hook re-proposing on
// its own result cannot loop the worker (a restarted worker allows one
// more edit at most).
var historyEdits sync.Map // runID → turn

// buildHistoryEdit validates a proposal against the active context and
// returns the new context.
func buildHistoryEdit(active []store.MessageRecord, ed HistoryEdit, summaryText string, now time.Time) ([]schema.Message, int, error) {
	if ed.Summary == "" {
		return nil, 0, errors.New("empty summary")
	}
	cut := -1
	for i, mr := range active {
		if mr.Seq == ed.ThroughSeq {
			cut = i
		}
	}
	if cut < 0 {
		return nil, 0, fmt.Errorf("seq %d is not in the active context", ed.ThroughSeq)
	}
	first := schema.Message{ID: id.New("msg"), Role: schema.RoleUser, CreatedAt: now,
		Content: []schema.Block{{Type: schema.BlockText, Text: summaryText}}}
	out := []schema.Message{first}
	for _, mr := range active[cut+1:] {
		out = append(out, mr.Message)
	}
	if err := validateProtocol(out); err != nil {
		return nil, 0, fmt.Errorf("the kept tail would break the conversation: %v", err)
	}
	return out, cut, nil
}

// applyHistoryEdit commits mcall's proposal. It returns (exit, applied):
// applied=true means the worker re-loops to prepare the turn again.
func (e *Engine) applyHistoryEdit(ctx context.Context, scope, runID string, version int64, run store.RunRecord,
	active []store.MessageRecord, mws []Middleware, mcall *ModelCall, activity *time.Time) (exit, applied bool) {
	ed := *mcall.edit
	reject := func(err error) (bool, bool) {
		mcall.notes = append(mcall.notes, MiddlewareNote{Middleware: mcall.editBy, Hook: "history_edit", Note: "history edit rejected: " + err.Error(), Decision: DecisionError})
		for _, m := range mws {
			if m.Name() == mcall.editBy && failsClosed(m, false) {
				e.recordMiddlewareNotes(scope, run.TaskID, runID, mcall.notes)
				e.failRun(scope, runID, middlewareFailure(mcall.editBy, "history_edit", err))
				return true, false
			}
		}
		return false, false
	}
	if t, ok := historyEdits.Load(runID); ok && t.(int) == run.Turn {
		return reject(errors.New("the history was already edited this turn"))
	}
	summary := ed.Summary
	var archive string
	if ed.Archive && e.cfg.Blobs != nil {
		var folded []schema.Message
		for _, mr := range active {
			if mr.Seq <= ed.ThroughSeq {
				folded = append(folded, mr.Message)
			}
		}
		if ref, err := e.cfg.Blobs.Put(ctx, []byte(renderCompactedTranscript(folded))); err == nil {
			archive = ref
			summary += "\n[Full transcript of the folded history archived at " + ref + " — call read_blob with that ref if you need exact earlier details.]"
		}
	}
	newMsgs, cut, err := buildHistoryEdit(active, ed, summary, e.now())
	if err != nil {
		return reject(err)
	}
	estBefore, estAfter := tokens.Messages(messageViews(active)), tokens.Messages(newMsgs)
	err = e.transactRetry(ctx, func() {}, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if cur.Version != version || cur.OwnerEpoch != e.epoch || cur.CancelRequested {
			return errDiscard
		}
		if pend, err := tx.Inputs().AcceptedSteer(ctx, scope, runID); err != nil {
			return err
		} else if len(pend) > 0 {
			return errDiscard
		}
		e.accActive(&cur, activity)
		if archive != "" {
			if err := tx.BlobRefs().Register(ctx, scope, runID, archive); err != nil {
				return err
			}
		}
		var firstSeq int64
		for _, nm := range newMsgs {
			seq, err := tx.Messages().NextSeq(ctx, scope, runID)
			if err != nil {
				return err
			}
			if firstSeq == 0 {
				firstSeq = seq
			}
			if err := tx.Messages().Append(ctx, &store.MessageRecord{RunID: runID, Seq: seq, Message: nm}); err != nil {
				return err
			}
		}
		cur.ContextStartSeq = firstSeq
		cur.UpdatedAt = e.now()
		e.appendEventTx(tx, &schema.Event{Scope: scope, TaskID: cur.TaskID, RunID: runID, Type: schema.EventHistoryEdited,
			Data: eventData(historyEditedData{Middleware: mcall.editBy, Reason: ed.Reason, ReplacedFromSeq: active[0].Seq,
				ReplacedToSeq: active[cut].Seq, ContextStartSeq: firstSeq, SummaryMessageID: newMsgs[0].ID,
				EstBefore: estBefore, EstAfter: estAfter, Archive: archive})})
		return tx.Runs().Update(ctx, &cur, version)
	})
	// the turn is prepared again: this preparation's state writes would
	// count twice
	if mcall.State != nil {
		mcall.State.mu.Lock()
		mcall.State.pending = nil
		mcall.State.mu.Unlock()
	}
	switch {
	case err == nil:
		historyEdits.Store(runID, run.Turn)
		e.recordMiddlewareNotes(scope, run.TaskID, runID, mcall.notes)
		e.publishRunEvents(scope, runID)
		return false, true
	case errors.Is(err, errDiscard):
		return false, true // the run moved on; the next boundary re-reads it
	default:
		e.log.Error("history edit commit", "run", runID, "err", err)
		if e.ctx.Err() == nil && ctx.Err() == nil {
			e.failRun(scope, runID, err)
		}
		return true, false
	}
}
