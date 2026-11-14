package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/internal/clip"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Background memory consolidation (design 22 F6, Deep Agents "sleep time
// compute"): a separate run reviews the agent's recent conversations and
// merges what is worth keeping into long-term memory.

// consolidateInstructions is the system prompt of ConsolidatorDefinition.
const consolidateInstructions = `You maintain the long-term memory of an assistant. You get recent conversations between users and the assistant. Search the existing memories first (memory_search), then: save stable facts, preferences and decisions that will help in later conversations (memory_write; kind=agent for things specific to this assistant, kind=user for the user's own preferences), and delete entries that the conversations show to be outdated or wrong (memory_delete). Do not duplicate existing entries, never store secrets, and keep each entry short. Finish with a one-line summary of what you changed.`

// consolidateUserInstructions is the system prompt of a per-user
// consolidation (a run acting for one principal).
const consolidateUserInstructions = `You maintain the long-term memory one user keeps with an assistant. You get this user's recent conversations with the assistant. Search the existing memories first (memory_search), then: save stable facts about this user, their preferences and decisions that will help in their later conversations (memory_write with kind=user — the only kind you can write; it is private to this user), and delete their entries that the conversations show to be outdated or wrong (memory_delete). Do not duplicate existing entries, never store secrets, and keep each entry short. Finish with a one-line summary of what you changed.`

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

// consolidateMaxTasks / consolidatePerTask bound the reviewed material
// of one run; consolidateMaxUsers the runs one call starts.
const (
	consolidateMaxTasks = 30
	consolidatePerTask  = 3000
	consolidateMaxUsers = 20
)

// ExtConsolidate is the Definition.Extensions key a consolidation run
// carries its watermark in ({"through": RFC 3339 time}): the finish time
// of the newest conversation it reviewed. It lives in the store with the
// run, so restarts and other instances continue where it left off.
const ExtConsolidate = "threads3.consolidate"

type consolidateMark struct {
	Through time.Time `json:"through"`
	// UserOnly: the run consolidates one principal's sessions and may
	// only write/delete that principal's user memory.
	UserOnly bool `json:"user_only,omitempty"`
}

func markOf(def agent.Definition) (consolidateMark, bool) {
	var m consolidateMark
	raw, ok := def.Extensions[ExtConsolidate]
	return m, ok && json.Unmarshal(raw, &m) == nil
}

func consolidatesOneUser(def agent.Definition) bool {
	m, ok := markOf(def)
	return ok && m.UserOnly
}

// ConsolidationTask is the fixed task the consolidation runs of agentName
// for principal share (one at a time per scope).
func ConsolidationTask(agentName, principal string) string {
	key := "consolidate:" + agentName
	if principal != "" {
		key += "\x00" + principal
	}
	sum := sha256.Sum256([]byte(key))
	return "task_" + hex.EncodeToString(sum[:])[:16]
}

// ConsolidateOptions tunes ConsolidateMemory.
type ConsolidateOptions struct {
	// Model runs the consolidation ("" = the engine default).
	Model string
}

type consolidateGroup struct {
	principal string
	due       []store.RunRecord
	input     string
}

// ConsolidateMemory reviews the conversations of agentName (in scope)
// that finished after the last successful consolidation, separately per
// principal (SubmitRequest.Principal): each principal's sessions go to a
// run acting for that principal, which may only write that principal's
// user memory — one user's conversations never reach another's context.
// Sessions without a principal (single-user hosts) are consolidated as
// before, into the agent's and the host's user memory.
// Config.ConsolidatePrincipal filters the principals considered.
//
// A run takes the oldest consolidateMaxTasks due sessions (a backlog is
// worked off over several calls), starts without earlier consolidations'
// context and keeps its watermark in its definition (ExtConsolidate); a
// failed or cancelled run leaves the watermark where it was. Runs are
// serialized per agent and principal: a principal whose previous run is
// still active is skipped. One call starts at most consolidateMaxUsers
// runs (principals with the oldest due sessions first). Nothing new →
// no runs.
func (e *Engine) ConsolidateMemory(ctx context.Context, agentName string, opt ConsolidateOptions) ([]RunRef, error) {
	scope := ScopeOf(ctx)
	var groups []*consolidateGroup
	err := e.readTx(ctx, func(tx store.Tx) error {
		runs, err := tx.Runs().ListRecent(ctx, scope, historyScanRuns)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		byPrincipal := map[string][]store.RunRecord{}
		var order []string
		for _, r := range runs { // newest first: the latest run holds the conversation
			if seen[r.TaskID] {
				continue
			}
			seen[r.TaskID] = true
			if _, isMark := markOf(r.Definition); isMark || r.Definition.Name != agentName || r.ParentRunID != "" ||
				!store.TerminalRun(r.Status) || r.FinishedAt == nil {
				continue
			}
			if f := e.cfg.ConsolidatePrincipal; f != nil && !f(r.Principal) {
				continue
			}
			if _, ok := byPrincipal[r.Principal]; !ok {
				order = append(order, r.Principal)
			}
			byPrincipal[r.Principal] = append(byPrincipal[r.Principal], r)
		}
		for _, p := range order {
			prev, err := tx.Runs().ListByTask(ctx, scope, ConsolidationTask(agentName, p))
			if err != nil {
				return err
			}
			var since time.Time
			for i := len(prev) - 1; i >= 0; i-- {
				if m, ok := markOf(prev[i].Definition); ok && prev[i].Status == store.RunSucceeded {
					since = m.Through
					break
				}
			}
			g := &consolidateGroup{principal: p}
			for _, r := range byPrincipal[p] {
				if r.FinishedAt.After(since) {
					g.due = append(g.due, r)
				}
			}
			if len(g.due) == 0 {
				continue
			}
			sort.SliceStable(g.due, func(i, j int) bool { return g.due[i].FinishedAt.Before(*g.due[j].FinishedAt) })
			if len(g.due) > consolidateMaxTasks {
				g.due = g.due[:consolidateMaxTasks]
			}
			groups = append(groups, g)
		}
		sort.SliceStable(groups, func(i, j int) bool { return groups[i].due[0].FinishedAt.Before(*groups[j].due[0].FinishedAt) })
		if len(groups) > consolidateMaxUsers {
			groups = groups[:consolidateMaxUsers]
		}
		for _, g := range groups {
			var b strings.Builder
			for _, r := range g.due {
				msgs, err := e.msgs(tx).List(ctx, scope, r.ID)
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
					text = clip.Tail(text, consolidatePerTask)
				}
				fmt.Fprintf(&b, "<conversation session=%q finished=%q>\n%s</conversation>\n", r.TaskID, r.FinishedAt.Format(time.RFC3339), text)
			}
			who := "the assistant %q"
			if g.principal != "" {
				who = "one user with the assistant %q"
			}
			g.input = fmt.Sprintf("Recent conversations of "+who+" (%d):\n\n%s", agentName, len(g.due), b.String())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var refs []RunRef
	for _, g := range groups {
		def := ConsolidatorDefinition(agentName, opt.Model)
		def.Instructions = prompt(e.cfg.Prompts.Consolidate, consolidateInstructions)
		if g.principal != "" {
			def.Instructions = prompt(e.cfg.Prompts.ConsolidateUser, consolidateUserInstructions)
		}
		raw, _ := json.Marshal(consolidateMark{Through: *g.due[len(g.due)-1].FinishedAt, UserOnly: g.principal != ""})
		def.Extensions = map[string]json.RawMessage{ExtConsolidate: raw}
		// the run acts for the principal it consolidates, never for the caller
		ref, err := e.Submit(WithPrincipal(ctx, g.principal), SubmitRequest{TaskID: ConsolidationTask(agentName, g.principal), Definition: def,
			continueFrom: "-", Principal: g.principal, Input: TextInput(g.input)})
		if schema.CodeOf(err) == schema.CodeTaskBusy {
			continue
		}
		if err != nil {
			return refs, err
		}
		refs = append(refs, ref)
	}
	return refs, nil
}
