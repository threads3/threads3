package agentkit

import (
	"encoding/json"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
	"weak"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
)

// RemoveAll, as a message ID in an update of Messages, drops every
// earlier message (LangGraph's RemoveMessage(REMOVE_ALL_MESSAGES)):
// write [{ID: RemoveAll}, kept...] to replace the history.
const RemoveAll = "__remove_all__"

// Messages is the conversation channel. Its reducer is LangGraph's
// add_messages: updates append, a message whose ID already exists
// replaces it in place, RemoveAll resets, and consecutive tool-result
// messages merge into one user message (providers want every result of
// one assistant turn together).
var Messages = kernel.NewReducedChannel("messages", AddMessages).
	WithClone(cloneMessages).WithAppendTail(appendOnly)

// cloneMessages copies msgs down to their blocks (and nested tool-result
// blocks), so a reader changing a message or a block of its copy leaves
// the shared decoded state untouched. Byte slices and maps inside blocks
// (Input, Data, ProviderMeta) stay shared: they are never edited in place.
func cloneMessages(msgs []schema.Message) []schema.Message {
	if msgs == nil {
		return nil
	}
	// one allocation for every block (a long thread has thousands)
	n := 0
	for _, m := range msgs {
		n += countBlocks(m.Content)
	}
	pool := make([]schema.Block, 0, n)
	out := make([]schema.Message, len(msgs))
	for i, m := range msgs {
		m.Content, pool = cloneBlocks(m.Content, pool)
		out[i] = m
	}
	return out
}

func countBlocks(bs []schema.Block) int {
	n := len(bs)
	for _, b := range bs {
		n += countBlocks(b.Content)
	}
	return n
}

// cloneBlocks copies bs into pool (capacity reserved by the caller) and
// returns the copy (full slice expression: appending to it reallocates)
// and the rest of the pool.
func cloneBlocks(bs []schema.Block, pool []schema.Block) ([]schema.Block, []schema.Block) {
	if bs == nil {
		return nil, pool
	}
	start := len(pool)
	pool = append(pool, bs...)
	out := pool[start:len(pool):len(pool)]
	for i := range out {
		out[i].Content, pool = cloneBlocks(out[i].Content, pool)
	}
	return out, pool
}

// appendOnly reports when AddMessages(old, update) only appends update
// (no RemoveAll, no replaced ID, no tool-result merge).
func appendOnly(old, update []schema.Message) (res, add []schema.Message, ok bool) {
	last := schema.Message{}
	if n := len(old); n > 0 {
		last = old[n-1]
	}
	for i, m := range update {
		if m.ID == RemoveAll || (m.ID != "" && (slices.ContainsFunc(old, func(o schema.Message) bool { return o.ID == m.ID }) ||
			slices.ContainsFunc(update[:i], func(o schema.Message) bool { return o.ID == m.ID }))) ||
			(onlyToolResults(m) && onlyToolResults(last)) {
			return nil, nil, false
		}
		last = m
	}
	return growAppend(old, update), update, true
}

// claims records, per backing array of a message list built by
// growAppend, how many elements have been handed out. A fold may append
// into the array's spare capacity only when it extends the longest list
// handed out so far (CAS): two folds from the same older value (a fork, a
// replay of a past checkpoint) never write into each other's elements —
// the second one copies. Entries go when their array is collected.
var claims sync.Map // weak.Pointer[schema.Message] → *atomic.Int64

// growAppend returns old followed by add without changing any element of
// old: in place when old is the newest list of its array and the capacity
// suffices, else into a new array with room to grow (amortized O(1) per
// appended message instead of a copy of the whole history).
func growAppend(old, add []schema.Message) []schema.Message {
	if len(old) > 0 && cap(old)-len(old) >= len(add) {
		if c, ok := claims.Load(weak.Make(unsafe.SliceData(old))); ok &&
			c.(*atomic.Int64).CompareAndSwap(int64(len(old)), int64(len(old)+len(add))) {
			return append(old, add...)
		}
	}
	n := len(old) + len(add)
	out := make([]schema.Message, n, n+n/2+8)
	copy(out, old)
	copy(out[len(old):], add)
	p := unsafe.SliceData(out)
	key := weak.Make(p)
	c := new(atomic.Int64)
	c.Store(int64(n))
	claims.Store(key, c)
	runtime.AddCleanup(p, func(k weak.Pointer[schema.Message]) { claims.Delete(k) }, key)
	return out
}

// answeredNext reports whether every tool call in msgs has its result in
// the message right after its own (where the reducer puts them): then
// none dangles. False only means the full check must decide.
func answeredNext(msgs []schema.Message) bool {
	for i, m := range msgs {
		for _, b := range m.Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			if i+1 == len(msgs) || !slices.ContainsFunc(msgs[i+1].Content, func(r schema.Block) bool {
				return r.Type == schema.BlockToolResult && r.ToolCallID == b.ToolCallID
			}) {
				return false
			}
		}
	}
	return true
}

// AddMessages is the Messages reducer.
func AddMessages(old, update []schema.Message) []schema.Message {
	out := slices.Clone(old)
	for _, m := range update {
		if m.ID == RemoveAll {
			out = out[:0]
			continue
		}
		if m.ID != "" {
			if i := slices.IndexFunc(out, func(o schema.Message) bool { return o.ID == m.ID }); i >= 0 {
				out[i] = m
				continue
			}
		}
		if n := len(out); n > 0 && onlyToolResults(m) && onlyToolResults(out[n-1]) {
			merged := out[n-1]
			merged.Content = append(slices.Clone(merged.Content), m.Content...)
			out[n-1] = merged
			continue
		}
		out = append(out, m)
	}
	return out
}

func onlyToolResults(m schema.Message) bool {
	return m.Role == schema.RoleUser && len(m.Content) > 0 &&
		!slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type != schema.BlockToolResult })
}

// UserText is a user message.
func UserText(text string) schema.Message {
	return schema.Message{ID: id.New("msg"), Role: schema.RoleUser, CreatedAt: time.Now().UTC(),
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

// AssistantText is an assistant message (e.g. a middleware's final answer).
func AssistantText(text string) schema.Message {
	return schema.Message{ID: id.New("msg"), Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, CreatedAt: time.Now().UTC(),
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

// TextOf joins a message's text blocks.
func TextOf(m schema.Message) string {
	var parts []string
	for _, b := range m.Content {
		if b.Type == schema.BlockText && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// ToolUse is one tool call requested by the model.
type ToolUse struct {
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

// PendingToolUses returns the last assistant message's tool calls that
// have no result yet.
func PendingToolUses(msgs []schema.Message) []ToolUse {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != schema.RoleAssistant {
			continue
		}
		done := map[string]bool{}
		for _, m := range msgs[i+1:] {
			for _, b := range m.Content {
				if b.Type == schema.BlockToolResult {
					done[b.ToolCallID] = true
				}
			}
		}
		var out []ToolUse
		for _, b := range msgs[i].Content {
			if b.Type == schema.BlockToolUse && !done[b.ToolCallID] {
				out = append(out, ToolUse{ID: b.ToolCallID, Name: b.ToolName, Input: b.Input})
			}
		}
		return out
	}
	return nil
}

// closeDangling returns msgs with a synthetic error result for every
// tool call left without one (a thread given new input while calls were
// pending) — request-only, so providers accept the history.
func closeDangling(msgs []schema.Message) []schema.Message {
	if answeredNext(msgs) { // the usual case: no map, no copy
		return msgs
	}
	answered := map[string]bool{}
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult {
				answered[b.ToolCallID] = true
			}
		}
	}
	dangling := false
	for _, m := range msgs {
		for _, b := range m.Content {
			dangling = dangling || b.Type == schema.BlockToolUse && !answered[b.ToolCallID]
		}
	}
	if !dangling { // the usual case: nothing to add, no copy
		return msgs
	}
	out := slices.Clone(msgs)
	for i := 0; i < len(out); i++ {
		if out[i].Role != schema.RoleAssistant {
			continue
		}
		var missing []schema.Block
		for _, b := range out[i].Content {
			if b.Type == schema.BlockToolUse && !answered[b.ToolCallID] {
				missing = append(missing, schema.Block{Type: schema.BlockToolResult, ToolCallID: b.ToolCallID, IsError: true,
					Content: []schema.Block{{Type: schema.BlockText, Text: "tool call cancelled: the conversation moved on before it ran"}}})
			}
		}
		switch {
		case len(missing) == 0:
		case i+1 < len(out) && onlyToolResults(out[i+1]):
			next := out[i+1]
			next.Content = append(slices.Clone(next.Content), missing...)
			out[i+1] = next
		default:
			out = slices.Insert(out, i+1, schema.Message{ID: id.New("msg"), Role: schema.RoleUser, Content: missing})
		}
	}
	return out
}
