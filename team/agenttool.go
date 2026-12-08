// Package team provides durable multi-agent composition primitives and
// typed tasks with output guardrails.
package team

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

type agentToolInput struct {
	Input string `json:"input"`
}

type agentToolOutput struct {
	Output  string   `json:"output,omitempty"`
	Thread  string   `json:"thread"`
	Pending []string `json:"pending,omitempty"`
}

// AgentTool exposes child as one ordinary tool. The child runs on an
// isolated deterministic thread: the calling thread, tool call id and runtime call sequence. Inside a durable run,
// pending child approvals pause the caller with a stable memoized prompt; outside one they are reported in the result.
func AgentTool(name, description string, child *agent.Agent) tool.Tool {
	if description == "" {
		description = "Ask the " + name + " agent to perform a task."
	}
	return tool.Func(tool.Spec{
		Name: name, Version: "1", Description: description, Effect: tool.EffectExternalWrite, Idempotent: true, PreserveSecretTemplates: true,
		InputSchema: json.RawMessage(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"],"additionalProperties":false}`),
	}, func(ctx context.Context, call tool.Call) (tool.Result, error) {
		if child == nil {
			return tool.Result{}, fmt.Errorf("team: nil child agent")
		}
		var in agentToolInput
		if err := json.Unmarshal(call.Input, &in); err != nil {
			return tool.Result{}, err
		}
		thread := childThreadName(call.TaskID, fmt.Sprintf("%s/%d", call.CallID, call.Sequence))
		ain := agent.Prompt(in.Input)
		ain.Key = fmt.Sprintf("team-agenttool:%s/%d", call.CallID, call.Sequence)
		dc, inDurable := durable.FromContext(ctx)
		var res *agent.Result
		var err error
		if inDurable {
			var resv agent.Result
			resv, err = durable.Step(dc, "team-agenttool-invoke", func(ctx context.Context) (agent.Result, error) {
				r, err := child.Invoke(ctx, thread, ain)
				if r == nil {
					return agent.Result{}, err
				}
				return *r, err
			})
			res = &resv
		} else {
			res, err = child.Invoke(ctx, thread, ain)
		}
		if err != nil {
			return tool.Result{}, err
		}
		var usage *schema.Usage
		mergeUsage := func(u *schema.Usage) {
			if u == nil {
				return
			}
			if usage == nil {
				usage = &schema.Usage{Known: true}
			}
			usage.Add(u)
		}
		mergeUsage(res.Usage)
		out := agentToolOutput{Output: resultText(res), Thread: thread}
		for _, p := range res.Pending {
			out.Pending = append(out.Pending, p.Key)
		}
		for pause := 0; inDurable && len(out.Pending) != 0; pause++ {
			proceed, err := durable.Await[bool](dc, fmt.Sprintf("team-agenttool-pending.%d.%d", call.Sequence, pause), PendingAgent{Thread: thread, Pending: out.Pending})
			if err != nil {
				return tool.Result{}, err
			}
			if !proceed {
				return tool.TextResult("delegated agent was not allowed to continue", true), nil
			}
			var resv agent.Result
			resv, err = durable.Step(dc, fmt.Sprintf("team-agenttool-continue.%d", pause), func(ctx context.Context) (agent.Result, error) {
				r, err := child.Continue(ctx, thread)
				if r == nil {
					return agent.Result{}, err
				}
				return *r, err
			})
			res = &resv
			if err != nil {
				return tool.Result{}, err
			}
			mergeUsage(res.Usage)
			out.Output = resultText(res)
			out.Pending = out.Pending[:0]
			for _, p := range res.Pending {
				out.Pending = append(out.Pending, p.Key)
			}
		}
		raw, _ := json.Marshal(out)
		res2 := tool.TextResult(string(raw), false)
		res2.Usage = usage
		return res2, nil
	})
}

func childThreadName(parent, callID string) string {
	if parent == "" {
		parent = "agent"
	}
	return sanitizeThread(parent) + "/task/" + sanitizeThread(callID)
}

func sanitizeThread(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	if b.Len() == 0 {
		return "call"
	}
	return b.String()
}

func resultText(res *agent.Result) string {
	if res == nil {
		return ""
	}
	if len(res.Output) != 0 {
		return string(res.Output)
	}
	if res.Message == nil {
		return ""
	}
	var out strings.Builder
	for _, b := range res.Message.Content {
		if b.Type == schema.BlockText {
			out.WriteString(b.Text)
		}
	}
	return out.String()
}
