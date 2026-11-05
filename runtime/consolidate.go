package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Background memory consolidation (design 22 F6, Deep Agents "sleep time
// compute"): a separate run reviews the agent's recent conversations and
// merges what is worth keeping into long-term memory.

// consolidateInstructions is the system prompt of ConsolidatorDefinition.
const consolidateInstructions = `You maintain the long-term memory of an assistant. You get recent conversations between users and the assistant. Search the existing memories first (memory_search), then: save stable facts, preferences and decisions that will help in later conversations (memory_write; kind=agent for things specific to this assistant, kind=user for the user's own preferences), and delete entries that the conversations show to be outdated or wrong (memory_delete). Do not duplicate existing entries, never store secrets, and keep each entry short. Finish with a one-line summary of what you changed.`

// ConsolidatorDefinition is a ready consolidation agent for agentName
// (named like it, so kind=agent writes land in its private namespace).
func ConsolidatorDefinition(agentName, model string) agent.Definition {
	return agent.Definition{
		Name: agentName, Instructions: consolidateInstructions, Model: model,
		Tools:  []string{"memory_search", "memory_write", "memory_delete"},
		Policy: policy.Config{Mode: policy.ModeFullAuto},
		Budget: agent.Budget{MaxTurns: 20},
	}
}

// consolidateMaxTasks / consolidatePerTask bound the reviewed material.
const (
	consolidateMaxTasks = 30
	consolidatePerTask  = 3000
)

// ConsolidateMemory starts def over the conversations of agentName that
// finished after since (newest consolidateMaxTasks tasks, in scope) and
// returns the run plus the watermark to pass next time. Runs for one
// agent are serialized: another still active is task_busy. With nothing
// new it returns an empty RunRef and since unchanged.
func (e *Engine) ConsolidateMemory(ctx context.Context, def agent.Definition, agentName string, since time.Time) (RunRef, time.Time, error) {
	scope := ScopeOf(ctx)
	sum := sha256.Sum256([]byte("consolidate:" + agentName))
	taskID := "task_" + hex.EncodeToString(sum[:])[:16]
	var b strings.Builder
	n, mark := 0, since
	err := e.readTx(ctx, func(tx store.Tx) error {
		runs, err := tx.Runs().ListRecent(ctx, scope, historyScanRuns)
		if err != nil {
			return err
		}
		seen := map[string]bool{taskID: true}
		for _, r := range runs {
			if seen[r.TaskID] || r.Definition.Name != agentName || r.ParentRunID != "" || !store.TerminalRun(r.Status) ||
				r.FinishedAt == nil || !r.FinishedAt.After(since) || n >= consolidateMaxTasks {
				continue
			}
			seen[r.TaskID] = true
			if r.FinishedAt.After(mark) {
				mark = *r.FinishedAt
			}
			msgs, err := tx.Messages().List(ctx, scope, r.ID)
			if err != nil {
				return err
			}
			var t strings.Builder
			for _, m := range msgs {
				for _, blk := range m.Message.Content {
					if blk.Type == schema.BlockText && !strings.HasPrefix(blk.Text, "<") &&
						(m.Message.Role == schema.RoleUser || m.Message.Role == schema.RoleAssistant) {
						fmt.Fprintf(&t, "%s: %s\n", m.Message.Role, blk.Text)
					}
				}
			}
			text := t.String()
			if len(text) > consolidatePerTask {
				text = runeTail(text, consolidatePerTask)
			}
			fmt.Fprintf(&b, "<conversation session=%q finished=%q>\n%s</conversation>\n", r.TaskID, r.FinishedAt.Format(time.RFC3339), text)
			n++
		}
		return nil
	})
	if err != nil || n == 0 {
		return RunRef{}, since, err
	}
	ref, err := e.Submit(ctx, SubmitRequest{TaskID: taskID, Definition: def,
		Input: TextInput(fmt.Sprintf("Recent conversations of the assistant %q (%d):\n\n%s", agentName, n, b.String()))})
	if err != nil {
		return RunRef{}, since, err
	}
	return ref, mark, nil
}
