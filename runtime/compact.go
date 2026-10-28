package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/internal/tokens"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

const (
	// compactStrategyVersion stamps ContextManifest.StrategyVersion.
	compactStrategyVersion = "v1"
	// compactMaxOutput bounds the compaction call's output.
	compactMaxOutput = 4096
	// verbatimCapTokens bounds preserved user text (estimated tokens).
	verbatimCapTokens = 8000
)

// compactPrompt is the fixed instruction for the compaction call. It
// asks for six sections and verbatim user instructions.
const compactPrompt = `You are compacting the conversation history of an autonomous agent run.
Summarize the conversation into EXACTLY these six sections:
1. Goal — what the user is trying to accomplish.
2. User constraints and instructions — preserved VERBATIM, do not paraphrase.
3. Completed work — what has already been done.
4. File changes — files created, modified or deleted, with key details.
5. Open tasks and unresolved items — what remains to be done.
6. Key facts and evidence — important observations with their sources (file paths, command output, docs).
Be concise and factual. Output only the summary.`

// compactDirective is appended to the compaction request so the model
// summarizes instead of continuing the task (its last message is usually
// a user tool_result that would otherwise read as "keep working").
const compactDirective = "Produce the summary now, following the system instructions exactly. Do not call tools or continue the task."

type contextCompactingData struct {
	ContextStartSeq int64 `json:"context_start_seq"`
	EstTokens       int64 `json:"est_tokens"`
}

type contextCompactedData struct {
	ReplacedFromSeq  int64  `json:"replaced_from_seq"`
	ReplacedToSeq    int64  `json:"replaced_to_seq"`
	ContextStartSeq  int64  `json:"context_start_seq"`
	SummaryMessageID string `json:"summary_message_id"`
	EstBefore        int64  `json:"est_tokens_before"`
	EstAfter         int64  `json:"est_tokens_after"`
	KeptUserTexts    int    `json:"kept_user_texts"`
	DroppedUserTexts int    `json:"dropped_user_texts"`
}

// compactionNeeded implements the trigger:
// est + MaxOutputTokens + 5%*W > 85%*W, where W is the model context.
func compactionNeeded(est, maxOut, window int64) bool {
	if window <= 0 {
		return false
	}
	return est+maxOut+window/20 > window*85/100
}

// turnSegments splits msgs into a leading user prefix and turn segments;
// each segment starts with an assistant message and includes the user
// (tool_result) messages that follow it, keeping pairs together.
func turnSegments(msgs []schema.Message) (prefixEnd int, segs [][2]int) {
	start := -1
	for i, m := range msgs {
		if m.Role == schema.RoleAssistant {
			if start < 0 {
				prefixEnd = i
			} else {
				segs = append(segs, [2]int{start, i})
			}
			start = i
		}
	}
	if start < 0 {
		return len(msgs), nil
	}
	segs = append(segs, [2]int{start, len(msgs)})
	return prefixEnd, segs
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
	estBefore int64, activity *time.Time) bool {

	msgs := messageViews(active)
	_, segs := turnSegments(msgs)
	if len(segs) < 3 {
		e.failRunCode(scope, runID, schema.CodeContextOverflow,
			"context overflow: fewer than 3 turns, cannot compact")
		return true
	}
	tailStart := segs[len(segs)-2][0]
	preTail, tail := active[:tailStart], active[tailStart:]

	// context.compacting lands before the call.
	_ = e.transact(ctx, func(tx store.Tx) error {
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: runID,
			Type: schema.EventContextCompacting,
			Data: eventData(contextCompactingData{
				ContextStartSeq: active[0].Seq, EstTokens: estBefore}),
		})
		return nil
	})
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

	// The compaction call: run's model, no tools, 4096 max output.
	// Thinking blocks are stripped (the call runs without thinking),
	// now-empty messages dropped, and same-role runs merged so the
	// request stays protocol-valid.
	var preMsgs []schema.Message
	for _, mr := range preTail {
		var content []schema.Block
		for _, b := range mr.Message.Content {
			if b.Type == schema.BlockThinking || b.Type == schema.BlockRedactedThinking {
				continue
			}
			content = append(content, b)
		}
		if len(content) == 0 {
			continue
		}
		if n := len(preMsgs); n > 0 && preMsgs[n-1].Role == mr.Message.Role {
			preMsgs[n-1].Content = append(preMsgs[n-1].Content, content...)
			continue
		}
		m := mr.Message
		m.Content = content
		preMsgs = append(preMsgs, m)
	}
	if n := len(preMsgs); n == 0 || preMsgs[n-1].Role == schema.RoleAssistant {
		preMsgs = append(preMsgs, schema.Message{Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: compactDirective}}})
	} else {
		preMsgs[n-1].Content = append(preMsgs[n-1].Content,
			schema.Block{Type: schema.BlockText, Text: compactDirective})
	}
	req := &model.Request{
		System:          compactPrompt,
		Messages:        preMsgs,
		MaxOutputTokens: compactMaxOutput,
	}
	var cmsg *schema.Message
	ioCtx, capt := e.modelIOCapture(ctx, run.Definition)
	streamErr := model.Retry(ioCtx, e.retryCfg, func(ctx context.Context) error {
		st, err := m.Stream(ctx, req)
		if err != nil {
			return err
		}
		var cerr error
		cmsg, cerr = model.Collect(st, nil)
		return cerr
	})
	if info := m.Info(); capt != nil {
		e.saveModelIO(scope, run.TaskID, runID, "compact", "", info.Provider+"/"+info.Model, capt)
	}
	switch {
	case streamErr != nil:
		if e.ctx.Err() != nil {
			return true // engine closing; leave the run for recovery
		}
		e.failRunCode(scope, runID, schema.CodeContextOverflow,
			"context compaction failed: "+streamErr.Error())
		return true
	case cmsg == nil:
		e.failRunCode(scope, runID, schema.CodeContextOverflow,
			"context compaction returned no message")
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
		if ref, err := e.cfg.Blobs.Put(ctx, []byte(renderCompactedTranscript(preMsgs))); err == nil {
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
	for i, nm := range newMsgs {
		if tokens.Message(nm) > window {
			e.failRunCode(scope, runID, schema.CodeContextOverflow,
				"context overflow: message exceeds the context window")
			_ = i
			return true
		}
	}
	if compactionNeeded(estAfter, maxOut, window) {
		e.failRunCode(scope, runID, schema.CodeContextOverflow,
			"context overflow: still over threshold after compaction")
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
			seq, err := tx.Messages().NextSeq(ctx, scope, runID)
			if err != nil {
				return err
			}
			if firstSeq == 0 {
				firstSeq = seq
			}
			if err := tx.Messages().Append(ctx, &store.MessageRecord{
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
		if cmsg.Usage != nil {
			cur.Usage.InputTokens += cmsg.Usage.InputTokens
			cur.Usage.OutputTokens += cmsg.Usage.OutputTokens
			cur.Usage.CacheReadTokens += cmsg.Usage.CacheReadTokens
			cur.Usage.CacheWriteTokens += cmsg.Usage.CacheWriteTokens
			cur.Usage.ReasoningTokens += cmsg.Usage.ReasoningTokens
		}
		cur.Usage.Known = cur.Usage.Known && cmsg.Usage != nil && cmsg.Usage.Known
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
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: cur.TaskID, RunID: runID,
			Type: schema.EventContextCompacted,
			Data: eventData(contextCompactedData{
				ReplacedFromSeq:  oldStart,
				ReplacedToSeq:    replacedTo,
				ContextStartSeq:  firstSeq,
				SummaryMessageID: first.ID,
				EstBefore:        estBefore,
				EstAfter:         estAfter,
				KeptUserTexts:    len(kept),
				DroppedUserTexts: dropped,
			}),
		})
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

// failRunCode fails the run with an explicit code (failRun derives the
// code from an error; this keeps call sites tidy).
func (e *Engine) failRunCode(scope, runID string, code schema.Code, msg string) {
	e.failRun(scope, runID, schema.Errorf(code, "%s", msg))
}

// messageViews unwraps records to messages.
func messageViews(recs []store.MessageRecord) []schema.Message {
	out := make([]schema.Message, len(recs))
	for i, r := range recs {
		out[i] = r.Message
	}
	return out
}

func renderCompactedTranscript(msgs []schema.Message) string {
	var b strings.Builder
	for _, m := range msgs {
		fmt.Fprintf(&b, "### %s\n", m.Role)
		for _, bl := range m.Content {
			switch bl.Type {
			case schema.BlockText:
				b.WriteString(bl.Text + "\n")
			case schema.BlockToolUse:
				fmt.Fprintf(&b, "→ %s(%s)\n", bl.ToolName, string(bl.Input))
			case schema.BlockToolResult:
				for _, sub := range bl.Content {
					if sub.Text != "" {
						b.WriteString(sub.Text + "\n")
					}
				}
			}
		}
		b.WriteString("\n")
	}
	return b.String()
}
