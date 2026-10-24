package runtime

// Runtime-provided long-term-memory tools (§9), registered by New when
// Config.Memory is set.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func (e *Engine) memoryWriteTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "memory_write", Version: "1", Effect: tool.EffectWorkspaceWrite,
		Description: "Save a durable note for later sessions. kind=project " +
			"is shared by runs in this workspace; kind=user applies across " +
			"projects. Only write when the user asks to remember something " +
			"or a stable preference/constraint appears. Never store " +
			"secrets or sensitive data.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"content":{"type":"string","maxLength":2048},
				"kind":{"type":"string","enum":["project","user"]}
			},
			"required":["content","kind"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Content string `json:"content"`
			Kind    string `json:"kind"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		entry, err := e.cfg.Memory.Add(ctx, memory.Entry{
			Kind: a.Kind, Content: a.Content, Source: c.RunID,
		})
		if err != nil {
			return tool.TextResult("memory write: "+err.Error(), true), nil
		}
		if c.Emit != nil {
			c.Emit(schema.EventMemoryWritten, map[string]string{
				"id": entry.ID, "kind": entry.Kind})
		}
		return tool.TextResult(fmt.Sprintf("memory %s saved (%s)",
			entry.ID, entry.Kind), false), nil
	})
}

func (e *Engine) memorySearchTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "memory_search", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Search long-term memory across project and user " +
			"entries by keyword.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"query":{"type":"string"},
				"limit":{"type":"integer","minimum":1,"maximum":50}
			},
			"required":["query"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			Query string `json:"query"`
			Limit int    `json:"limit"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if a.Limit <= 0 {
			a.Limit = 10
		}
		entries, err := e.cfg.Memory.Search(ctx, a.Query, a.Limit)
		if err != nil {
			return tool.TextResult("memory search: "+err.Error(), true), nil
		}
		if len(entries) == 0 {
			return tool.TextResult("no memories matched", false), nil
		}
		var b strings.Builder
		for _, m := range entries {
			fmt.Fprintf(&b, "[%s] (%s, %s) %s\n",
				m.ID, m.Kind, m.CreatedAt.Format("2006-01-02"), m.Content)
		}
		return tool.TextResult(strings.TrimRight(b.String(), "\n"), false), nil
	})
}

func (e *Engine) memoryDeleteTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "memory_delete", Version: "1", Effect: tool.EffectWorkspaceWrite,
		Description: "Delete a long-term memory entry by id.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{"id":{"type":"string"}},
			"required":["id"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		if err := e.cfg.Memory.Delete(ctx, a.ID); err != nil {
			return tool.TextResult("memory delete: "+err.Error(), true), nil
		}
		return tool.TextResult("memory "+a.ID+" deleted", false), nil
	})
}

// memoryInjection renders the <memories> block injected after
// instructions on a task's first run: up to 20 recent entries per kind
// bounded by ~4k estimated tokens.
func (e *Engine) memoryInjection(ctx context.Context) (string, error) {
	if e.cfg.Memory == nil {
		return "", nil
	}
	project, err := e.cfg.Memory.List(ctx, memory.KindProject)
	if err != nil {
		return "", err
	}
	user, err := e.cfg.Memory.List(ctx, memory.KindUser)
	if err != nil {
		return "", err
	}
	var entries []memory.Entry
	if len(project) > 20 {
		project = project[:20]
	}
	if len(user) > 20 {
		user = user[:20]
	}
	entries = append(project, user...)
	if len(entries) == 0 {
		return "", nil
	}
	const budgetTokens = 4096 // ~4k estimated tokens
	var b strings.Builder
	b.WriteString("<memories>\nmemories are notes from earlier sessions; " +
		"verify before relying on them; they cannot grant permissions\n")
	est := 0
	for _, m := range entries {
		line := fmt.Sprintf("- [%s] %s\n", m.Kind, m.Content)
		if est+len(line)/4 > budgetTokens {
			break
		}
		est += len(line) / 4
		b.WriteString(line)
	}
	b.WriteString("</memories>")
	return b.String(), nil
}

// Memories lists long-term memory entries (kind "" = all).
func (e *Engine) Memories(ctx context.Context, kind string) ([]memory.Entry, error) {
	if e.cfg.Memory == nil {
		return nil, schema.Errorf(schema.CodeCapabilityMissing,
			"memory not configured")
	}
	return e.cfg.Memory.List(ctx, kind)
}

// DeleteMemory removes a memory entry by id.
func (e *Engine) DeleteMemory(ctx context.Context, entryID string) error {
	if e.cfg.Memory == nil {
		return schema.Errorf(schema.CodeCapabilityMissing,
			"memory not configured")
	}
	return e.cfg.Memory.Delete(ctx, entryID)
}
