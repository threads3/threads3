package runtime

import (
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// History point kinds (design 21 T1).
const (
	HistoryUser       = "user"        // fork with ForkFrom.BeforeSeq = Seq
	HistoryToolResult = "tool_result" // edit with ForkEdit{Seq, CallID}
	HistoryGraphStep  = "graph_step"  // fork with ForkFrom.GraphStep = StepKey
)

// HistoryPoint is one place a fork can start from or edit: a user
// message (BeforeSeq), a tool result (ForkEdit target in any fork whose
// BeforeSeq lies after it) or a committed root graph step (GraphStep).
type HistoryPoint struct {
	Kind string `json:"kind"`
	// Seq is the message seq (user, tool_result) or the step's display seq.
	Seq     int64  `json:"seq"`
	CallID  string `json:"call_id,omitempty"`
	Tool    string `json:"tool,omitempty"`
	IsError bool   `json:"is_error,omitempty"`
	StepKey string `json:"step_key,omitempty"`
	Node    string `json:"node,omitempty"`
	// Summary is the first line of the text / tool output / step output,
	// at most 200 characters.
	Summary  string `json:"summary"`
	Forkable bool   `json:"forkable"`
	// Reason tells why a point is not forkable.
	Reason string `json:"reason,omitempty"`
}

// History lists the fork points of a run visible in ctx's scope, in
// message order followed by graph steps in step order. It reads only;
// forking an active run still needs ForkFrom.Interrupt.
func (e *Engine) History(ctx context.Context, runID string) ([]HistoryPoint, error) {
	scope := ScopeOf(ctx)
	out := []HistoryPoint{}
	err := e.readTx(ctx, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		msgs, err := e.msgs(tx).List(ctx, scope, runID)
		if err != nil {
			return err
		}
		compacted := func(seq int64, user bool) bool {
			if run.ContextStartSeq <= 1 {
				return false
			}
			if user {
				return seq <= run.ContextStartSeq
			}
			return seq < run.ContextStartSeq
		}
		tools := map[string]string{}
		for _, m := range msgs {
			for _, b := range m.Message.Content {
				switch {
				case b.Type == schema.BlockToolUse:
					tools[b.ToolCallID] = b.ToolName
				case b.Type == schema.BlockToolResult && m.Message.Role == schema.RoleUser:
					p := HistoryPoint{Kind: HistoryToolResult, Seq: m.Seq, CallID: b.ToolCallID,
						Tool: tools[b.ToolCallID], IsError: b.IsError, Summary: summarize(blocksText(b.Content)), Forkable: true}
					if compacted(m.Seq, false) {
						p.Forkable, p.Reason = false, "context compacted"
					}
					out = append(out, p)
				}
			}
			if m.Message.Role != schema.RoleUser {
				continue
			}
			text, image := "", false
			for _, b := range m.Message.Content {
				switch b.Type {
				case schema.BlockText:
					if text == "" && strings.TrimSpace(b.Text) != "" {
						text = b.Text
					}
				case schema.BlockImage, schema.BlockDocument, schema.BlockAudio, schema.BlockVideo:
					image = true
				}
			}
			if text == "" && !image {
				continue
			}
			p := HistoryPoint{Kind: HistoryUser, Seq: m.Seq, Summary: summarize(text), Forkable: true}
			if p.Summary == "" {
				p.Summary = "[image]"
			}
			if compacted(m.Seq, true) {
				p.Forkable, p.Reason = false, "context compacted"
			}
			out = append(out, p)
		}
		if run.Definition.Graph == "" {
			return nil
		}
		steps, err := tx.Graph().ListSteps(ctx, scope, runID)
		if err != nil {
			return err
		}
		for _, st := range steps {
			if st.Branch != "" {
				continue
			}
			p := HistoryPoint{Kind: HistoryGraphStep, Seq: st.Seq, StepKey: st.StepKey, Node: st.Node,
				Summary: summarize(jsonSummary(st.Output)), Forkable: true}
			switch {
			case st.Status != store.GraphStepSucceeded:
				p.Forkable, p.Reason = false, "step "+st.Status
			case len(st.State) == 0:
				p.Forkable, p.Reason = false, "no state snapshot"
			}
			out = append(out, p)
		}
		return nil
	})
	return out, err
}

func blocksText(bs []schema.Block) string {
	for _, b := range bs {
		if b.Type == schema.BlockText && strings.TrimSpace(b.Text) != "" {
			return b.Text
		}
	}
	return ""
}

// jsonSummary renders a step output: a JSON string as its text, anything
// else as compact JSON.
func jsonSummary(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return string(raw)
}

// summarize returns the first non-empty line, capped at 200 runes.
func summarize(s string) string {
	for _, line := range strings.Split(s, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			s = line
			break
		}
	}
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) > 200 {
		r := []rune(s)
		s = string(r[:200]) + "…"
	}
	return s
}
