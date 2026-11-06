package runtime

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// wrapUpMaxOutput bounds the wrap-up turn's output.
const wrapUpMaxOutput = 1024

// wrapUpInstruction is appended (in the request only, never persisted)
// when a budget is exhausted.
const wrapUpInstruction = "You have reached this run's limit (%s) and cannot call any more tools. " +
	"Reply to the user now, concisely: what you did, the current state of the work, " +
	"what remains unfinished, and any blockers, conflicts or open questions you found."

// wrapUpTurn handles budget exhaustion: exactly one extra model call
// with tools disabled produces a status summary, persisted as the final
// assistant message and the run's Result; the run then finalizes as
// failed(budget_exhausted). The wrap-up call's usage is recorded like
// any other call. If the call fails or yields no usable text, a
// runtime-built fallback summary is used instead.
// A crash during wrap-up repeats it on recovery (at most one more call).
func (e *Engine) wrapUpTurn(ctx context.Context, scope, runID string, version int64, activity *time.Time) {
	var run store.RunRecord
	var msgs []store.MessageRecord
	var calls []store.CallRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		if run, err = tx.Runs().Get(ctx, scope, runID); err != nil {
			return err
		}
		if msgs, err = tx.Messages().List(ctx, scope, runID); err != nil {
			return err
		}
		calls, err = tx.Calls().ListByRun(ctx, scope, runID)
		return err
	}); err != nil {
		if e.ctx.Err() == nil && ctx.Err() == nil {
			e.failRun(scope, runID, err)
		}
		return
	}
	reason := e.budgetExceeded(&run)
	if reason == "" {
		reason = "budget exhausted"
	}

	summary, reply := e.wrapUpCall(ctx, run, msgs, reason)
	if e.ctx.Err() != nil {
		return // engine closing: recovery re-runs the boundary
	}
	if summary == "" {
		summary = fallbackSummary(reason, msgs, calls)
	}

	var fx finalizeEffects
	// transactRetry is safe: every attempt re-reads the run and discards
	// when it moved on (cancel/steer), all writes are transactional and
	// fx is reset per attempt.
	err := e.transactRetry(ctx, func() { fx = finalizeEffects{} }, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if cur.Version != version || cur.OwnerEpoch != e.epoch {
			return errDiscard
		}
		e.accActive(&cur, activity)
		if reply != nil {
			seq, err := tx.Messages().NextSeq(ctx, scope, runID)
			if err != nil {
				return err
			}
			if err := tx.Messages().Append(ctx, &store.MessageRecord{
				RunID: runID, Seq: seq, Message: *reply}); err != nil {
				return err
			}
			e.appendEventTx(tx, &schema.Event{
				Scope: scope, TaskID: cur.TaskID, RunID: runID,
				Type: schema.EventMessageCompleted,
				Data: eventData(messageData{MessageID: reply.ID, Seq: seq,
					StopReason: reply.StopReason}),
			})
			if u := reply.Usage; u != nil {
				cur.Usage.InputTokens += u.InputTokens
				cur.Usage.OutputTokens += u.OutputTokens
				cur.Usage.CacheReadTokens += u.CacheReadTokens
				cur.Usage.CacheWriteTokens += u.CacheWriteTokens
				cur.Usage.ReasoningTokens += u.ReasoningTokens
			}
			cur.Usage.Known = cur.Usage.Known && reply.Usage != nil && reply.Usage.Known
			cur.Turn++
		}
		return e.finalizeTx(ctx, tx, &cur, store.RunFailed, summary,
			&store.ErrorInfo{Code: schema.CodeBudgetExhausted, Message: reason}, &fx)
	})
	switch {
	case err == nil:
		e.applyFinalizeEffects(&fx)
	case errors.Is(err, errDiscard):
	default:
		e.log.Error("wrap-up commit", "run", runID, "err", err)
		if e.ctx.Err() == nil && ctx.Err() == nil {
			e.failRun(scope, runID, err)
		}
	}
}

// wrapUpCall performs the summary call with no tools at the protocol
// level: tool definitions are not sent and the history's tool_use /
// tool_result blocks are flattened to plain text, so the model has
// nothing to call (some models ignore tool_choice "none" and emit tool
// syntax as text). A reply that still looks like a tool call is
// discarded; the caller then falls back to a runtime-built summary.
func (e *Engine) wrapUpCall(ctx context.Context, run store.RunRecord, msgs []store.MessageRecord, reason string) (string, *schema.Message) {
	m, err := e.resolveModel(run.Definition.Model)
	if err != nil {
		return "", nil
	}
	var active []schema.Message
	for _, mr := range msgs {
		if mr.Seq >= run.ContextStartSeq {
			active = append(active, mr.Message)
		}
	}
	history := flattenToolHistory(active)
	instr := schema.Block{Type: schema.BlockText,
		Text: strings.Replace(wrapUpInstruction, "%s", reason, 1)}
	if n := len(history); n > 0 && history[n-1].Role == schema.RoleUser {
		history[n-1].Content = append(history[n-1].Content, instr)
	} else {
		history = append(history, schema.Message{Role: schema.RoleUser,
			Content: []schema.Block{instr}})
	}
	req := &model.Request{
		System:          e.systemPrompt(run),
		ToolChoice:      "none",
		MaxOutputTokens: wrapUpMaxOutput,
		Messages:        history,
	}
	if o := run.Definition.Output; o != nil {
		// the wrap-up may only call the final-answer tool.
		req.Tools = []model.ToolDef{{Name: o.Name,
			Description: "Call this exactly once with your final answer when you are done.",
			InputSchema: o.Schema}}
		req.ToolChoice = o.Name
	}
	var reply *schema.Message
	ioCtx, capt := e.modelIOCapture(ctx, run.Definition)
	defer func() {
		info := m.Info()
		e.saveModelIO(run.Scope, run.TaskID, run.ID, "wrapup", "", info.Provider+"/"+info.Model, capt)
	}()
	if err := model.Retry(ioCtx, e.retryCfg, func(ctx context.Context) error {
		st, err := m.Stream(ctx, req)
		if err != nil {
			return err
		}
		reply, err = model.Collect(st, func(ev model.StreamEvent) {
			e.publishEvent(&schema.Event{
				Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
				Type: schema.EventMessageDelta, Provisional: true,
				Data: eventData(ev),
			})
		})
		return err
	}); err != nil || reply == nil {
		return "", nil
	}
	// Keep only text: a stray tool_use would leave the history without
	// its tool_result, and thinking blocks are meaningless without the
	// tool exchange they belong to.
	var kept []schema.Block
	var text strings.Builder
	for _, b := range reply.Content {
		if b.Type == schema.BlockText {
			text.WriteString(b.Text)
			kept = append(kept, b)
		}
	}
	if text.Len() == 0 || looksLikeToolCall(text.String()) {
		return "", nil
	}
	out := *reply
	out.Content = kept
	out.StopReason = schema.StopEndTurn
	if out.ID == "" {
		out.ID = "msg_wrapup"
	}
	if !e.wrapUpAfterModel(ctx, run, req, m, &out) {
		return "", nil
	}
	var final strings.Builder
	for _, b := range out.Content {
		if b.Type == schema.BlockText {
			final.WriteString(b.Text)
		}
	}
	if strings.TrimSpace(final.String()) == "" {
		return "", nil
	}
	return strings.TrimSpace(final.String()), &out
}

// wrapUpAfterModel runs the after_model hooks on the wrap-up reply, so
// output guards (redaction, checks, external reviewers) cover the run's
// final answer too. A hook that sends the reply back cannot get another
// call here (the budget is spent) and a fail-closed failure withholds the
// reply: both fall back to the runtime-built summary. State writes are
// not committed (the run is finalizing).
func (e *Engine) wrapUpAfterModel(ctx context.Context, run store.RunRecord, req *model.Request, m model.Model, out *schema.Message) bool {
	mws := e.middlewareFor(run.Definition)
	if len(mws) == 0 {
		return true
	}
	mc := &ModelCall{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Turn: run.Turn + 1, Definition: run.Definition,
		Model: m, Capabilities: m.Capabilities(), Request: req}
	if usesState(mws) {
		mc.State = e.loadState(ctx, run.Scope, run.TaskID, run.ID)
	}
	e.afterModel(ctx, mws, mc, out)
	ok := mc.failed == nil && mc.retry == nil
	if mc.retry != nil {
		mc.notes = append(mc.notes, MiddlewareNote{Middleware: "runtime", Hook: "after_model", Note: "wrap-up reply rejected (no budget for another call): runtime summary used", Decision: DecisionRetry})
	}
	e.recordMiddlewareNotes(run.Scope, run.TaskID, run.ID, mc.notes)
	return ok
}

// flattenToolHistory rewrites tool_use / tool_result blocks as plain
// text (results truncated) and drops thinking, producing a history any
// provider accepts without tool definitions. Consecutive same-role
// messages produced by the rewrite are merged.
func flattenToolHistory(msgs []schema.Message) []schema.Message {
	const resultMax = 1500
	var out []schema.Message
	for _, m := range msgs {
		var blocks []schema.Block
		for _, b := range m.Content {
			switch b.Type {
			case schema.BlockText:
				if strings.TrimSpace(b.Text) != "" {
					blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: b.Text})
				}
			case schema.BlockToolUse:
				blocks = append(blocks, schema.Block{Type: schema.BlockText,
					Text: "[tool call " + b.ToolName + " " + truncateRunes(string(b.Input), 300) + "]"})
			case schema.BlockToolResult:
				var t strings.Builder
				for _, c := range b.Content {
					t.WriteString(c.Text)
				}
				label := "[tool result"
				if b.IsError {
					label = "[tool error"
				}
				blocks = append(blocks, schema.Block{Type: schema.BlockText,
					Text: label + "]\n" + truncateRunes(t.String(), resultMax)})
			case schema.BlockImage, schema.BlockDocument:
				blocks = append(blocks, b)
			}
		}
		if len(blocks) == 0 {
			continue
		}
		if n := len(out); n > 0 && out[n-1].Role == m.Role {
			out[n-1].Content = append(out[n-1].Content, blocks...)
			continue
		}
		out = append(out, schema.Message{Role: m.Role, Content: blocks})
	}
	return out
}

// looksLikeToolCall spots tool-call markup some models emit as text.
func looksLikeToolCall(s string) bool {
	t := strings.TrimSpace(s)
	for _, p := range []string{"<tool_call>", "<function=", "<|tool_call", "[tool call "} {
		if strings.HasPrefix(t, p) || strings.Contains(t, "\n"+p) {
			return true
		}
	}
	return false
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// fallbackSummary is the runtime-built status used when the wrap-up
// call yields no usable text: the stop reason, the tool activity and
// the last thing the agent said.
func fallbackSummary(reason string, msgs []store.MessageRecord, calls []store.CallRecord) string {
	var b strings.Builder
	b.WriteString("Stopped before finishing: " + reason + ".")
	if len(calls) > 0 {
		counts := map[string]int{}
		var order []string
		failed := 0
		for _, c := range calls {
			if counts[c.Name] == 0 {
				order = append(order, c.Name)
			}
			counts[c.Name]++
			if c.Status == store.CallFailed || (c.Result != nil && c.Result.IsError) {
				failed++
			}
		}
		parts := make([]string, len(order))
		for i, n := range order {
			parts[i] = n + "×" + strconv.Itoa(counts[n])
		}
		b.WriteString(" Tool calls: " + strings.Join(parts, ", "))
		if failed > 0 {
			b.WriteString(" (" + strconv.Itoa(failed) + " failed)")
		}
		b.WriteString(".")
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Message.Role != schema.RoleAssistant {
			continue
		}
		var t strings.Builder
		for _, blk := range msgs[i].Message.Content {
			if blk.Type == schema.BlockText {
				t.WriteString(blk.Text)
			}
		}
		if s := strings.TrimSpace(t.String()); s != "" {
			b.WriteString(" Last agent note: " + truncateRunes(s, 600))
			break
		}
	}
	return b.String()
}
