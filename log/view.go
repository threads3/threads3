package log

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Block sources of the messages BuildView synthesizes.
const (
	SourceSummary       = "summary"        // a compaction summary
	SourceBranchSummary = "branch_summary" // context from an abandoned branch
)

// Path returns the branch of es that ends at leaf, root first ("" = none).
func Path(es []Entry, leaf string) ([]Entry, error) {
	if leaf == "" {
		return nil, nil
	}
	byID := make(map[string]int, len(es))
	for i, e := range es {
		byID[e.ID] = i
	}
	var out []Entry
	for cur := leaf; cur != ""; {
		i, ok := byID[cur]
		if !ok {
			return nil, fmt.Errorf("%w: no entry %q", ErrInvalid, cur)
		}
		if len(out) > len(es) {
			return nil, fmt.Errorf("%w: cycle at %q", ErrCorrupt, cur)
		}
		out = append(out, es[i])
		cur = es[i].Parent
	}
	slices.Reverse(out)
	return out, nil
}

// View is the model-visible state at the end of a branch.
type View struct {
	// System is the prompt and tool loadout the branch arrives at.
	System SystemState
	// Model is the latest model selection on the branch (zero when none).
	Model ModelChange
	// Messages is the conversation the next request carries; Sources
	// holds the id of the entry each message comes from.
	Messages []schema.Message
	Sources  []string
}

// Prompt joins the system prompt's sections.
func (s SystemState) Prompt() string {
	parts := make([]string, 0, len(s.Sections))
	for _, sec := range s.Sections {
		if sec.Text != "" {
			parts = append(parts, sec.Text)
		}
	}
	return strings.Join(parts, "\n\n")
}

// Apply returns s with patch p applied (s is not modified).
func (s SystemState) Apply(p SystemPatch) SystemState {
	out := SystemState{}
	if !p.Reset {
		out.Sections = slices.Clone(s.Sections)
		out.Tools = slices.Clone(s.Tools)
	}
	for _, sp := range p.Sections {
		i := slices.IndexFunc(out.Sections, func(x Section) bool { return x.Name == sp.Name })
		switch {
		case sp.Text == nil && i >= 0:
			out.Sections = slices.Delete(out.Sections, i, i+1)
		case sp.Text != nil && i >= 0:
			out.Sections[i].Text = *sp.Text
		case sp.Text != nil:
			out.Sections = append(out.Sections, Section{Name: sp.Name, Text: *sp.Text})
		}
	}
	drop := func(name string) {
		out.Tools = slices.DeleteFunc(out.Tools, func(t model.ToolDef) bool { return t.Name == name })
	}
	for _, name := range p.ToolsRemoved {
		drop(name)
	}
	for _, t := range p.ToolsAdded {
		drop(t.Name)
		out.Tools = append(out.Tools, t)
	}
	return out
}

// BuildView derives the model-visible state of a branch (Path's result):
//
//   - the latest Compaction on the branch replaces every entry before its
//     FirstKept (all earlier ones when empty) with a user message holding
//     its summary (block source SourceSummary, id = the entry's; none when
//     the summary is empty — a reset);
//   - the latest ContextEdit on the branch for an entry hides or replaces
//     that entry's message; edits on other branches do not apply;
//   - Message and Injected entries become their messages as stored,
//     BranchSummary entries user messages (source SourceBranchSummary);
//     other types none;
//   - messages combine like the agent Messages projection (LangGraph's
//     add_messages): a message whose id equals an earlier message's
//     replaces it in place; consecutive user messages holding only tool
//     results merge into the first (Sources keeps its entry), their
//     results ordered like the calls of the assistant message before;
//   - System patches replay in order (from the compaction's complete
//     System when it has one); Model is the branch's latest selection.
//
// BuildView is a pure function of path.
func BuildView(path []Entry) (View, error) {
	var v View
	edits := map[string]ContextEditData{}
	comp := -1
	for i, e := range path {
		switch e.Type {
		case Compaction.name:
			comp = i
		case ContextEdit.name:
			d, err := ContextEdit.Decode(e)
			if err != nil {
				return v, err
			}
			edits[d.Target] = d
		case Model.name:
			d, err := Model.Decode(e)
			if err != nil {
				return v, err
			}
			v.Model = d
		}
	}
	type src struct {
		e   Entry
		msg schema.Message
	}
	var out []src
	from, sysFrom := 0, 0
	if comp >= 0 {
		c, err := Compaction.Decode(path[comp])
		if err != nil {
			return v, err
		}
		keep := comp
		if c.FirstKept != "" {
			if keep = slices.IndexFunc(path[:comp], func(e Entry) bool { return e.ID == c.FirstKept }); keep < 0 {
				return v, fmt.Errorf("%w: compaction %s keeps %q, not on the branch", ErrInvalid, path[comp].ID, c.FirstKept)
			}
		}
		if c.System != nil {
			v.System = SystemState{Sections: slices.Clone(c.System.Sections), Tools: slices.Clone(c.System.Tools)}
			sysFrom = comp + 1
		}
		if e := path[comp]; c.Summary != "" {
			m := textMessage(e, SourceSummary, c.Summary)
			m.Content[0].Taint = c.Taint
			out = append(out, src{e, m})
		}
		from = keep
	}
	for i, e := range path {
		if e.Type == System.name && i >= sysFrom {
			p, err := System.Decode(e)
			if err != nil {
				return v, err
			}
			v.System = v.System.Apply(p)
		}
	}
	add := func(e Entry) error {
		switch e.Type {
		case Message.name:
			m, err := Message.Decode(e)
			if err != nil {
				return err
			}
			out = append(out, src{e, m})
		case Injected.name:
			d, err := Injected.Decode(e)
			if err != nil {
				return err
			}
			out = append(out, src{e, d.Message})
		case BranchSummary.name:
			d, err := BranchSummary.Decode(e)
			if err != nil {
				return err
			}
			out = append(out, src{e, textMessage(e, SourceBranchSummary, d.Summary)})
		}
		return nil
	}
	for i := from; i < len(path); i++ {
		if i == comp {
			continue
		}
		if err := add(path[i]); err != nil {
			return v, err
		}
	}
	var res []src
	var parts [][]src      // the messages merged into each res item
	at := map[string]int{} // message id → position in res
	for _, s := range out {
		if d, ok := edits[s.e.ID]; ok {
			if d.Omit {
				continue
			}
			s.msg.Content = slices.Clone(d.Content)
		}
		if id := s.msg.ID; id != "" {
			if i, ok := at[id]; ok {
				res[i], parts[i] = s, []src{s}
				continue
			}
		}
		if n := len(res); n > 0 && onlyToolResults(s.msg) && onlyToolResults(res[n-1].msg) {
			res[n-1].msg.Content = append(slices.Clone(res[n-1].msg.Content), s.msg.Content...)
			parts[n-1] = append(parts[n-1], s)
			continue
		}
		if s.msg.ID != "" {
			at[s.msg.ID] = len(res)
		}
		res, parts = append(res, s), append(parts, []src{s})
	}
	for i, s := range res {
		if i > 0 && onlyToolResults(s.msg) {
			rank := callRanks(res[i-1].msg)
			orderResults(rank, s.msg.Content)
			if len(parts[i]) > 1 {
				// the merged message is the one answering the earliest
				// call, whatever order the results arrived in
				head := slices.MinFunc(parts[i], func(a, b src) int { return firstRank(rank, a.msg) - firstRank(rank, b.msg) })
				content := s.msg.Content
				s = head
				s.msg.Content = content
			}
		}
		v.Messages = append(v.Messages, s.msg)
		v.Sources = append(v.Sources, s.e.ID)
	}
	return v, nil
}

// callRanks maps the tool calls of an assistant message to their order
// (nil for other messages).
func callRanks(call schema.Message) map[string]int {
	if call.Role != schema.RoleAssistant {
		return nil
	}
	pos := map[string]int{}
	for _, b := range call.Content {
		if b.Type == schema.BlockToolUse {
			pos[b.ToolCallID] = len(pos)
		}
	}
	return pos
}

func rankOf(rank map[string]int, b schema.Block) int {
	if p, ok := rank[b.ToolCallID]; ok {
		return p
	}
	return len(rank)
}

func firstRank(rank map[string]int, m schema.Message) int {
	best := len(rank)
	for _, b := range m.Content {
		best = min(best, rankOf(rank, b))
	}
	return best
}

// onlyToolResults reports a user message holding tool results only.
func onlyToolResults(m schema.Message) bool {
	return m.Role == schema.RoleUser && len(m.Content) > 0 &&
		!slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type != schema.BlockToolResult })
}

// orderResults sorts results (in place) by call order (rank); results of
// other calls keep their order at the end.
func orderResults(rank map[string]int, results []schema.Block) {
	if rank == nil {
		return
	}
	slices.SortStableFunc(results, func(a, b schema.Block) int { return rankOf(rank, a) - rankOf(rank, b) })
}

func textMessage(e Entry, source, text string) schema.Message {
	return schema.Message{ID: e.ID, Role: schema.RoleUser, CreatedAt: e.Time,
		Content: []schema.Block{{Type: schema.BlockText, Text: text, Source: source}}}
}

// Load reads h and builds the view of its leaf's branch.
func Load(ctx context.Context, h Handle) (View, error) {
	es, err := All(ctx, h)
	if err != nil {
		return View{}, err
	}
	path, err := Path(es, h.Leaf())
	if err != nil {
		return View{}, err
	}
	return BuildView(path)
}

// PendingCall is a tool call on a branch that has no result.
type PendingCall struct {
	CallID string
	Name   string
	// Dispatch is set when the call was dispatched (a ToolDispatch entry):
	// it may have run, so its outcome is unknown.
	Dispatch *ToolDispatchData
}

// Interruption is what a branch left unfinished: a turn without an end
// and tool calls without results.
type Interruption struct {
	Turn    string // id of the open TurnStart ("" = none)
	Pending []PendingCall
}

// Interrupted reports what the branch (Path's result) left unfinished.
// Recovery policies decide what to do with it: re-run idempotent calls,
// ask a human about dispatched side effects, or close the turn with
// Closers.
func Interrupted(path []Entry) (Interruption, error) {
	var in Interruption
	answered := map[string]bool{}
	dispatched := map[string]ToolDispatchData{}
	var calls []PendingCall
	for _, e := range path {
		switch e.Type {
		case TurnStart.name:
			in.Turn = e.ID
		case TurnEnd.name:
			d, err := TurnEnd.Decode(e)
			if err != nil {
				return in, err
			}
			if d.Start == in.Turn {
				in.Turn = ""
			}
		case ToolDispatch.name:
			d, err := ToolDispatch.Decode(e)
			if err != nil {
				return in, err
			}
			dispatched[d.CallID] = d
		case Message.name, Injected.name:
			var m schema.Message
			if e.Type == Message.name {
				d, err := Message.Decode(e)
				if err != nil {
					return in, err
				}
				m = d
			} else {
				d, err := Injected.Decode(e)
				if err != nil {
					return in, err
				}
				m = d.Message
			}
			for _, b := range m.Content {
				switch {
				case b.Type == schema.BlockToolUse && m.Role == schema.RoleAssistant:
					calls = append(calls, PendingCall{CallID: b.ToolCallID, Name: b.ToolName})
				case b.Type == schema.BlockToolResult:
					answered[b.ToolCallID] = true
				}
			}
		}
	}
	for _, c := range calls {
		if answered[c.CallID] {
			continue
		}
		if d, ok := dispatched[c.CallID]; ok {
			c.Dispatch = &d
		}
		in.Pending = append(in.Pending, c)
	}
	return in, nil
}

// Closers are the entries that close an interruption without running
// anything again (the lax policy): one user message with an error result
// for every pending call, then a TurnEnd with reason EndInterrupted when
// a turn is open. Hosts with stricter needs re-run or reconcile pending
// calls first and close only the rest.
func Closers(in Interruption, now time.Time) []Entry {
	var out []Entry
	if len(in.Pending) > 0 {
		m := schema.Message{Role: schema.RoleUser, CreatedAt: now}
		for _, c := range in.Pending {
			text := "tool call interrupted before it ran"
			if c.Dispatch != nil {
				text = "tool call interrupted: it may or may not have taken effect"
			}
			m.Content = append(m.Content, schema.Block{Type: schema.BlockToolResult, ToolCallID: c.CallID, IsError: true,
				Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
		}
		out = append(out, Message.MustNew(m))
	}
	if in.Turn != "" {
		out = append(out, TurnEnd.MustNew(TurnEndData{Start: in.Turn, Reason: EndInterrupted}))
	}
	return out
}
