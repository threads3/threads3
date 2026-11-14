package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/i18n"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Multi-agent handoff (design 22 F4, compare LangChain handoffs): an
// agent passes the conversation to another agent on the same task.

const (
	handoffName = "handoff"
	// EventRunHandoff records a handoff on both runs {from, to, agent, run_id}.
	EventRunHandoff = "run.handoff"
	// handoffPrefix starts the result of a run that handed off (English;
	// localized with package i18n, see isHandoffResult).
	handoffPrefix = "Handed off to "
	// legacyHandoffPrefix is the prefix runs stored before localization.
	legacyHandoffPrefix = "已交接给 "
	// defaultMaxHandoffs bounds consecutive handoffs (one user input)
	// unless Config.MaxHandoffs says otherwise.
	defaultMaxHandoffs = 5
)

type handoffArgs struct {
	Agent   string `json:"agent"`
	Message string `json:"message"`
}

func (e *Engine) handoffTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: handoffName, Version: "1", Effect: tool.EffectReadOnly, Idempotent: true,
		Description: "Hand this conversation over to another agent that is better suited; it continues with the full conversation and answers the user from now on. Your turn ends after this call. The agents you may hand off to are named in your instructions.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{
			"agent":{"type":"string","description":"The agent to hand over to"},
			"message":{"type":"string","description":"What the next agent should know or do (optional)"}},
			"required":["agent"],"additionalProperties":false}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a handoffArgs
		if err := json.Unmarshal(c.Input, &a); err != nil || strings.TrimSpace(a.Agent) == "" {
			return tool.TextResult("agent required", true), nil
		}
		def, err := e.runDefinition(c.Scope, c.RunID)
		if err != nil {
			return tool.TextResult("run definition: "+err.Error(), true), nil
		}
		if _, err := e.handoffTarget(c.Scope, def, a.Agent); err != nil {
			return tool.TextResult(err.Error(), true), nil
		}
		limit := e.cfg.MaxHandoffs
		if limit <= 0 {
			limit = defaultMaxHandoffs
		}
		if n := e.consecutiveHandoffs(c.Scope, c.RunID); n >= limit {
			return tool.TextResult(fmt.Sprintf("too many consecutive handoffs (%d): answer the user yourself", n), true), nil
		}
		return tool.TextResult("handing off to "+a.Agent+"; end your turn now", false), nil
	})
}

// handoffTarget resolves an allowed target: listed in def.Handoffs and
// known to Config.SubAgents / SubAgentSource. The target keeps its own
// definition; the machine and directory stay the source's.
func (e *Engine) handoffTarget(scope string, def agent.Definition, name string) (agent.Definition, error) {
	if !slices.Contains(def.Handoffs, name) {
		return agent.Definition{}, fmt.Errorf("cannot hand off to %q (allowed: %s)", name, strings.Join(def.Handoffs, ", "))
	}
	t, ok := e.cfg.SubAgents[name]
	if !ok && e.cfg.SubAgentSource != nil {
		t, ok = e.cfg.SubAgentSource(scope, name)
	}
	if !ok {
		return agent.Definition{}, fmt.Errorf("unknown agent %q", name)
	}
	t.Environment, t.Workdir = def.Environment, def.Workdir
	return t, nil
}

// consecutiveHandoffs counts the task's latest runs that ended by
// handing off.
func (e *Engine) consecutiveHandoffs(scope, runID string) int {
	n := 0
	_ = e.readTx(context.Background(), func(tx store.Tx) error {
		run, err := tx.Runs().Get(context.Background(), scope, runID)
		if err != nil {
			return err
		}
		runs, err := tx.Runs().ListByTask(context.Background(), scope, run.TaskID)
		if err != nil {
			return err
		}
		for i := len(runs) - 1; i >= 0; i-- {
			if runs[i].ID == runID {
				continue
			}
			if !isHandoffResult(runs[i].Result) {
				break
			}
			n++
		}
		return nil
	})
	return n
}

// isHandoffResult reports whether a run result says the run handed off
// (in English, the current language or the pre-localization prefix).
func isHandoffResult(r string) bool {
	return strings.HasPrefix(r, handoffPrefix) || strings.HasPrefix(r, i18n.T(handoffPrefix)) || strings.HasPrefix(r, legacyHandoffPrefix)
}

// handoffTx finalizes run as handed off and creates the target agent's
// run on the same task (it continues the conversation).
func (e *Engine) handoffTx(ctx context.Context, tx store.Tx, run *store.RunRecord, h handoffArgs, fx *finalizeEffects) error {
	target, err := e.handoffTarget(run.Scope, run.Definition, h.Agent)
	if err != nil {
		return e.finalizeTx(ctx, tx, run, store.RunFailed, "", errInfo(schema.CodeInvalidInput, err.Error()), fx)
	}
	if err := e.finalizeTx(ctx, tx, run, store.RunSucceeded, i18n.T(handoffPrefix)+h.Agent, nil, fx); err != nil {
		return err
	}
	note := strings.TrimSpace(h.Message)
	text := i18n.Sprintf("[%s handed this conversation over to you]", run.Definition.Name)
	if note != "" {
		text += "\n" + note
	}
	in := []schema.Block{{Type: schema.BlockText, Source: schema.SourceHandoff, Text: text}}
	next, err := e.createRunTx(ctx, tx, run.Scope, run.TaskID, target, in, "", "", nil)
	if err != nil {
		return err
	}
	data := eventData(map[string]string{"from": run.ID, "to": next.ID, "agent": h.Agent})
	for _, id := range []string{run.ID, next.ID} {
		if err := e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: id, Type: EventRunHandoff, Data: data}); err != nil {
			return err
		}
	}
	return nil
}
