// Forks: copying a source run's context (or a graph step's state)
// into a new task.

package runtime

import (
	"context"
	"encoding/json"
	"github.com/threads3/framework/i18n"
	"slices"
	"strings"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// forkPrefix returns the source run's messages a fork copies: the active
// context (ContextStartSeq ≤ seq) before BeforeSeq. The message at
// BeforeSeq must be a user message with text or an image (the one the fork's
// input replaces).
func (e *Engine) forkPrefix(ctx context.Context, tx store.Tx, scope string, f ForkFrom) ([]store.MessageRecord, error) {
	src, err := tx.Runs().Get(ctx, scope, f.RunID)
	if err != nil {
		return nil, err // not_found for other scopes
	}
	if !store.TerminalRun(src.Status) {
		return nil, schema.Errorf(schema.CodeStateConflict, "fork: run %s is still active", f.RunID)
	}
	if src.ContextStartSeq > 1 && f.BeforeSeq <= src.ContextStartSeq {
		return nil, schema.Errorf(schema.CodeInvalidInput, "%s", i18n.T("the context was compacted here: cannot fork from this point"))
	}
	msgs, err := e.msgs(tx).List(ctx, scope, f.RunID)
	if err != nil {
		return nil, err
	}
	var at *store.MessageRecord
	var out []store.MessageRecord
	for i := range msgs {
		m := msgs[i]
		switch {
		case m.Seq == f.BeforeSeq:
			at = &msgs[i]
		case m.Seq < f.BeforeSeq && m.Seq >= src.ContextStartSeq:
			out = append(out, m)
		}
	}
	if at == nil {
		return nil, schema.Errorf(schema.CodeInvalidInput, "fork: no message at seq %d", f.BeforeSeq)
	}
	hasContent := false
	if at.Message.Role == schema.RoleUser {
		for _, b := range at.Message.Content {
			if (b.Type == schema.BlockText && strings.TrimSpace(b.Text) != "") || b.Type == schema.BlockImage {
				hasContent = true
			}
		}
	}
	if !hasContent {
		return nil, schema.Errorf(schema.CodeInvalidInput, "fork: the message at seq %d is not a user message with text or an image", f.BeforeSeq)
	}
	if err := applyForkEdits(out, f.Edits); err != nil {
		return nil, err
	}
	return out, nil
}

// forkGraphSeed initializes the new run's checkpoint from a source graph
// run's step snapshot (LangGraph update_state): the snapshot plus
// StatePatch (each key folded through its reducer) becomes the state,
// the step's outgoing edges pick the next node, and the source's visit
// counts carry over so loop bounds keep working. The source run is never
// modified; a history.edited event lists the patched keys.
func (e *Engine) forkGraphSeed(ctx context.Context, tx store.Tx, scope string, run store.RunRecord, f ForkFrom) error {
	src, err := tx.Runs().Get(ctx, scope, f.RunID)
	if err != nil {
		return err // not_found for other scopes
	}
	if !store.TerminalRun(src.Status) {
		return schema.Errorf(schema.CodeStateConflict, "fork: run %s is still active", f.RunID)
	}
	if src.Definition.Graph == "" || run.Definition.Graph == "" {
		return schema.Errorf(schema.CodeInvalidInput, "fork: graph_step needs graph runs on both sides")
	}
	g, err := e.graphByName(run.Definition.Graph)
	if err != nil {
		return err
	}
	if gs, err := e.graphByName(src.Definition.Graph); err != nil || gs.Digest() != g.Digest() {
		return schema.Errorf(schema.CodeInvalidInput, "fork: the fork must use the source run's graph")
	}
	step, err := tx.Graph().GetStep(ctx, scope, src.ID, f.GraphStep)
	if err != nil {
		return schema.Errorf(schema.CodeInvalidInput, "fork: no graph step %q in run %s", f.GraphStep, f.RunID)
	}
	if step.Branch != "" || step.Status != store.GraphStepSucceeded {
		return schema.Errorf(schema.CodeInvalidInput, "fork: step %q is not a finished root step", f.GraphStep)
	}
	if len(step.State) == 0 {
		return schema.Errorf(schema.CodeInvalidInput, "fork: step %q has no state snapshot", f.GraphStep)
	}
	node, ok := g.Nodes[step.Node]
	if !ok {
		return schema.Errorf(schema.CodeInvalidInput, "fork: step %q references unknown node %q", f.GraphStep, step.Node)
	}
	state := map[string]json.RawMessage{}
	if err := json.Unmarshal(step.State, &state); err != nil {
		return schema.Errorf(schema.CodeInternal, "fork: corrupted state snapshot at %q", f.GraphStep)
	}
	keys := make([]string, 0, len(f.StatePatch))
	for k, v := range f.StatePatch {
		if err := graph.Apply(state, g.State[k], k, v); err != nil {
			return schema.Errorf(schema.CodeInvalidInput, "fork: state patch on %q: %s", k, err)
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	next := ""
	for _, e2 := range node.Next {
		if e2.When == nil || e2.When.Eval(state) {
			next = e2.To
			break
		}
	}
	if next == graph.END {
		next = ""
	}
	visits := map[string]int{}
	if srcCP, err := tx.Graph().GetCheckpoint(ctx, scope, src.ID); err == nil {
		for k, v := range srcCP.Visits {
			visits[k] = v
		}
	}
	cp := store.GraphCheckpointRecord{
		Scope: scope, RunID: run.ID,
		State: state, Visits: visits, UpdatedAt: e.now(),
	}
	if next != "" {
		cp.Frontier = []string{next}
	}
	if err := tx.Graph().PutCheckpoint(ctx, &cp, 0); err != nil {
		return err
	}
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventHistoryEdited,
		Data: eventData(struct {
			SourceRunID string   `json:"source_run_id"`
			StepKey     string   `json:"step_key"`
			Keys        []string `json:"keys"`
		}{src.ID, f.GraphStep, keys}),
	}); err != nil {
		return err

		// applyForkEdits rewrites copied messages in place (they are fresh copies;
		// the source run's records are untouched).
	}
	return nil
}

func applyForkEdits(msgs []store.MessageRecord, edits []ForkEdit) error {
	if len(edits) > 50 {
		return schema.Errorf(schema.CodeInvalidInput, "fork: at most 50 edits")
	}
	for _, ed := range edits {
		if len(ed.Text) > 256<<10 {
			return schema.Errorf(schema.CodeInvalidInput, "fork: edit text too long")
		}
		i := slices.IndexFunc(msgs, func(m store.MessageRecord) bool { return m.Seq == ed.Seq })
		if i < 0 {
			return schema.Errorf(schema.CodeInvalidInput, "fork: no copied message at seq %d", ed.Seq)
		}
		content := slices.Clone(msgs[i].Message.Content)
		done := false
		for j, b := range content {
			switch {
			case ed.CallID != "" && b.Type == schema.BlockToolResult && b.ToolCallID == ed.CallID:
				b.Content = []schema.Block{{Type: schema.BlockText, Text: ed.Text}}
				b.IsError = false
				content[j], done = b, true
			case ed.CallID == "" && b.Type == schema.BlockText && !done:
				b.Text = ed.Text
				content[j], done = b, true
			}
			if done {
				break
			}
		}
		if !done {
			if ed.CallID != "" {
				return schema.Errorf(schema.CodeInvalidInput, "fork: no tool result %s at seq %d", ed.CallID, ed.Seq)
			}
			if msgs[i].Message.Role == schema.RoleUser && slices.ContainsFunc(content, func(b schema.Block) bool { return b.Type == schema.BlockToolResult }) {
				return schema.Errorf(schema.CodeInvalidInput, "fork: seq %d holds tool results — edit one by call_id", ed.Seq)
			}
			content = append(content, schema.Block{Type: schema.BlockText, Text: ed.Text})
		}
		msgs[i].Message.Content = content
	}
	return nil
}
