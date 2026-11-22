package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

const (
	// compactStrategyVersion stamps ContextManifest.StrategyVersion.
	compactStrategyVersion = "v2"
	// verbatimCapTokens bounds preserved user text (estimated tokens).
	verbatimCapTokens = 8000
	// compactKeepMessages is the recent tail a compaction keeps (with
	// prebuilt.Cut: the last two turns of a tool loop).
	compactKeepMessages = 4
)

// The compaction core (trigger, cut, summarizer request, transcript) is
// agentkit/prebuilt's, shared with the request-only Summarization; the
// engine persists the result as the run's new context.

type contextCompactingData struct {
	ContextStartSeq int64 `json:"context_start_seq"`
	EstTokens       int64 `json:"est_tokens"`
}

// ContextCompactedData is the payload of a context.compacted event (hosts
// decode it with this type so producer and consumers share the field names).
type ContextCompactedData struct {
	ReplacedFromSeq  int64  `json:"replaced_from_seq"`
	ReplacedToSeq    int64  `json:"replaced_to_seq"`
	ContextStartSeq  int64  `json:"context_start_seq"`
	SummaryMessageID string `json:"summary_message_id"`
	EstBefore        int64  `json:"est_tokens_before"`
	EstAfter         int64  `json:"est_tokens_after"`
	KeptUserTexts    int    `json:"kept_user_texts"`
	DroppedUserTexts int    `json:"dropped_user_texts"`
}

// compactionNeeded: the estimate is over prebuilt.ContextLimit for the
// window (at = Config.CompactAt, 0 = 0.85, negative = never).
func compactionNeeded(est, maxOut, window int64, at float64) bool {
	if window <= 0 || at < 0 {
		return false
	}
	return est > prebuilt.ContextLimit(window, maxOut, at)
}

// compactLimits is a run's compaction trigger (Definition.Compaction over
// Config.CompactAt): at = the window share that triggers (<0 never),
// forced = the share above which a context that cannot be compacted fails
// the run (never below the engine's own, so an agent lowering the share
// only compacts earlier), tokens = an earlier token trigger (0 = none).
type compactLimits struct {
	at, forced float64
	tokens     int64
}

func (e *Engine) compactLimitsFor(def agent.Definition) compactLimits {
	l := compactLimits{at: e.cfg.CompactAt, forced: e.cfg.CompactAt}
	c := def.Compaction
	if c == nil || e.cfg.CompactAt < 0 {
		return l // none set, or the host manages the context itself
	}
	if c.At > 0 {
		l.at = c.At
		if c.At > orDefaultAt(e.cfg.CompactAt) {
			l.forced = c.At
		}
	}
	l.tokens = c.MaxTokens
	return l
}

func orDefaultAt(at float64) float64 {
	if at <= 0 {
		return prebuilt.DefaultCompactAt
	}
	return at
}

// need reports whether the estimate triggers a compaction and whether it
// is forced (over the hard share). An unforced (soft) one is skipped when
// there is nothing worth compacting instead of failing the run.
func (l compactLimits) need(est, maxOut, window int64) (need, forced bool) {
	if window <= 0 {
		return false, false
	}
	forced = compactionNeeded(est, maxOut, window, l.forced)
	need = forced || compactionNeeded(est, maxOut, window, l.at) || (l.tokens > 0 && l.at >= 0 && est > l.tokens)
	return need, forced
}

// pickVerbatim keeps the earliest user text plus the most recent ones
// until the estimated cap, dropping middle content.
func pickVerbatim(texts []string, cap int64) (kept []string, dropped int) {
	if len(texts) == 0 {
		return nil, 0
	}
	kept = []string{texts[0]}
	used := tokens.Text(texts[0])
	var tail []string
	for i := len(texts) - 1; i >= 1; i-- {
		t := texts[i]
		if used+tokens.Text(t) > cap {
			break
		}
		tail = append([]string{t}, tail...)
		used += tokens.Text(t)
	}
	kept = append(kept, tail...)
	return kept, len(texts) - len(kept)
}

// estimateContext estimates the active-context token count: when the
// last manifest belongs to the current context generation and carries
// actual input usage, est = actual + estimated tokens of messages added
// since; otherwise the whole active context is estimated.
func (e *Engine) estimateContext(ctx context.Context, scope, runID string, active []store.MessageRecord) int64 {
	full := tokens.Messages(messageViews(active))
	var mans []store.ManifestRecord
	_ = e.readTx(ctx, func(tx store.Tx) error {
		var err error
		mans, err = tx.Manifests().ListByRun(ctx, scope, runID)
		return err
	})
	if len(active) == 0 {
		return full
	}
	effStart := active[0].Seq
	for i := len(mans) - 1; i >= 0; i-- {
		m := mans[i]
		if m.ActualInputTokens <= 0 || m.ContextStartSeq != effStart {
			continue
		}
		est := m.ActualInputTokens
		for _, mr := range active {
			if mr.Seq > m.LastSeq {
				est += tokens.Message(mr.Message)
			}
		}
		return est
	}
	return full
}

// compactNow performs a compaction at the model-turn boundary: it emits
// context.compacting, calls the model without tools, validates the new
// context and commits it (new message records + context_start_seq +
// manifest + context.compacted) in one transaction. It returns true
// when the worker should exit (failure or engine closing), false to
// re-loop.
func (e *Engine) compactNow(ctx context.Context, scope, runID string, version int64,
	run store.RunRecord, active []store.MessageRecord, m model.Model,
	estBefore int64, activity *time.Time, lim compactLimits, soft bool) bool {

	msgs := messageViews(active)
	tailStart := prebuilt.Cut(msgs, 0, compactKeepMessages)
	if !slices.ContainsFunc(msgs[:tailStart], func(m schema.Message) bool { return m.Role == schema.RoleAssistant }) {
		if soft {
			return false // an agent's early trigger: nothing to compact yet
		}
		e.failOverflow(scope, runID, "context overflow: no complete turn before the kept tail, cannot compact")
		return true
	}
	if soft && tokens.Messages(msgs[:tailStart]) < estBefore/4 {
		return false // the kept tail is most of it: compacting would gain little, every turn
	}
	preTail, tail := active[:tailStart], active[tailStart:]

	// context.compacting lands before the call.
	e.logTx("emit context.compacting", runID, e.transact(ctx, func(tx store.Tx) error {
		return e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: runID,
			Type: schema.EventContextCompacting,
			Data: eventData(contextCompactingData{
				ContextStartSeq: active[0].Seq, EstTokens: estBefore}),
		})
	}))
	e.publishRunEvents(scope, runID)

	// Verbatim user text (non-tool_result text blocks of pre-tail user
	// messages), capped at 8k est tokens: first + most recent.
	var texts []string
	for _, mr := range preTail {
		if mr.Message.Role != schema.RoleUser {
			continue
		}
		for _, b := range mr.Message.Content {
			if b.Type == schema.BlockText && strings.TrimSpace(b.Text) != "" {
				texts = append(texts, b.Text)
			}
		}
	}
	kept, dropped := pickVerbatim(texts, verbatimCapTokens)

	// The compaction call: the run's model, the shared summarizer request.
	preMsgs := msgs[:tailStart]
	req := prebuilt.SummaryRequest(prompt(e.cfg.Prompts.Compaction, prebuilt.CompactionPrompt), preMsgs)
	var cmsg *schema.Message
	ioCtx, capt := e.modelIOCapture(ctx, run.Definition)
	streamErr := model.Retry(ioCtx, e.cfg.Retry, func(ctx context.Context) error {
		var err error
		cmsg, err = prebuilt.Summarize(ctx, m, req)
		return err
	})
	if info := m.Info(); capt != nil {
		e.saveModelIO(scope, run.TaskID, runID, "compact", "", info.Provider+"/"+info.Model, capt)
	}
	switch {
	case streamErr != nil:
		if e.ctx.Err() != nil {
			return true // engine closing; leave the run for recovery
		}
		e.failOverflow(scope, runID, "context compaction failed: "+streamErr.Error())
		return true
	case cmsg == nil:
		e.failOverflow(scope, runID, "context compaction returned no message")
		return true
	}
	var summary strings.Builder
	for _, b := range cmsg.Content {
		if b.Type == schema.BlockText {
			summary.WriteString(b.Text)
		}
	}

	// New context: first user msg (verbatim texts + <summary>), then the
	// preserved tail of the last two complete turns.
	first := schema.Message{
		ID: id.New("msg"), Role: schema.RoleUser, CreatedAt: e.now(),
	}
	for _, t := range kept {
		first.Content = append(first.Content,
			schema.Block{Type: schema.BlockText, Text: t})
	}
	var archiveRef string
	if e.cfg.Blobs != nil {
		if ref, err := e.cfg.Blobs.Put(ctx, []byte(prebuilt.Transcript(preMsgs))); err == nil {
			archiveRef = ref
		}
	}
	sumText := "<summary>\n" + summary.String() + "\n</summary>"
	if archiveRef != "" {
		sumText += "\n[Full pre-compaction transcript archived at " + archiveRef + " — call read_blob with that ref if you need exact earlier details.]"
	}
	first.Content = append(first.Content, schema.Block{Type: schema.BlockText, Text: sumText})
	newMsgs := []schema.Message{first}
	for _, mr := range tail {
		newMsgs = append(newMsgs, mr.Message)
	}
	if err := validateProtocol(newMsgs); err != nil {
		e.failRun(scope, runID, schema.Errorf(schema.CodeInternal,
			"compacted context violates protocol: %v", err))
		return true
	}
	estAfter := tokens.Messages(newMsgs)
	maxOut := int64(run.Definition.MaxOutputTokens)
	window := int64(m.Capabilities().MaxContext)
	// A single required item larger than the window, or a context that
	// still overflows after compaction, fails instead of looping.
	for _, nm := range newMsgs {
		if tokens.Message(nm) > window {
			e.failOverflow(scope, runID, "context overflow: message exceeds the context window")
			return true
		}
	}
	if compactionNeeded(estAfter, maxOut, window, lim.forced) {
		e.failOverflow(scope, runID, "context overflow: still over threshold after compaction")
		return true
	}

	// transactRetry preserves errDiscard semantics: every attempt
	// re-reads the run and re-validates version/owner epoch, so a
	// moved-on run still discards the compaction result while a sibling
	// CAS loss retries. The callback captures no mutable state — every
	// record it writes is rebuilt inside the attempt.
	err := e.transactRetry(ctx, func() {}, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if cur.Version != version || cur.OwnerEpoch != e.epoch {
			return errDiscard
		}
		e.accActive(&cur, activity)
		if cur.CancelRequested {
			return errDiscard // boundary finalizes cancelled
		}
		if pend, err := tx.Inputs().AcceptedSteer(ctx, scope, runID); err != nil {
			return err
		} else if len(pend) > 0 {
			return errDiscard // new input arrived; redo the turn
		}

		if archiveRef != "" {
			if err := tx.BlobRefs().Register(ctx, scope, runID, archiveRef); err != nil {
				return err
			}
		}
		var firstSeq int64
		for _, nm := range newMsgs {
			seq, err := e.msgs(tx).NextSeq(ctx, scope, runID)
			if err != nil {
				return err
			}
			if firstSeq == 0 {
				firstSeq = seq
			}
			if err := e.msgs(tx).Append(ctx, &store.MessageRecord{
				RunID: runID, Seq: seq, Message: nm,
			}); err != nil {
				return err
			}
		}
		oldStart := active[0].Seq
		replacedTo := preTail[len(preTail)-1].Seq
		cur.ContextStartSeq = firstSeq
		// The compaction call consumes a turn and counts toward token
		// budgets like a normal call.
		cur.Usage.Add(cmsg.Usage)
		cur.Turn++
		cur.UpdatedAt = e.now()
		info := m.Info()
		if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{
			Scope: scope, RunID: runID, Turn: cur.Turn, Kind: "compact",
			Model:             info.Provider + "/" + info.Model,
			ContextStartSeq:   oldStart,
			LastSeq:           active[len(active)-1].Seq,
			MessageCount:      len(preTail),
			EstTokens:         estBefore,
			ActualInputTokens: actualInput(cmsg.Usage),
			KeptUserTexts:     len(kept),
			DroppedUserTexts:  dropped,
			StrategyVersion:   compactStrategyVersion,
			CreatedAt:         e.now(),
		}); err != nil {
			return err
		}
		if err := e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: cur.TaskID, RunID: runID,
			Type: schema.EventContextCompacted,
			Data: eventData(ContextCompactedData{
				ReplacedFromSeq:  oldStart,
				ReplacedToSeq:    replacedTo,
				ContextStartSeq:  firstSeq,
				SummaryMessageID: first.ID,
				EstBefore:        estBefore,
				EstAfter:         estAfter,
				KeptUserTexts:    len(kept),
				DroppedUserTexts: dropped,
			}),
		}); err != nil {
			return err
		}
		return tx.Runs().Update(ctx, &cur, version)
	})
	switch {
	case err == nil:
		return false // re-loop; next boundary sees the compacted context
	case errors.Is(err, errDiscard):
		return false
	default:
		e.log.Error("compact commit", "run", runID, "err", err)
		if e.ctx.Err() == nil && ctx.Err() == nil {
			e.failRun(scope, runID, err)
		}
		return true
	}
}

// actualInput reports the input-side tokens of a usage report (input +
// cache read/write), 0 when unknown.
func actualInput(u *schema.Usage) int64 {
	if u == nil || !u.Known {
		return 0
	}
	return u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
}

// failOverflow fails the run with context_overflow.
func (e *Engine) failOverflow(scope, runID, msg string) {
	e.failRun(scope, runID, schema.Errorf(schema.CodeContextOverflow, "%s", msg))
}

// messageViews unwraps records to messages.
func messageViews(recs []store.MessageRecord) []schema.Message {
	out := make([]schema.Message, len(recs))
	for i, r := range recs {
		out[i] = r.Message
	}
	return out
}
