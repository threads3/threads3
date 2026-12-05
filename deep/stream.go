package deep

import (
	"context"
	"encoding/json"
	"iter"

	"github.com/threads3/threads3/agent"
)

// SubagentEvent is the custom payload emitted when a delegated task starts
// or ends. Text is the task description at the start and its report at the end.
type SubagentEvent struct {
	Agent string `json:"agent"`
	Task  string `json:"task"`
	End   bool   `json:"end,omitempty"`
	Text  string `json:"text,omitempty"`
}

// SubagentLifecycle emits a sub-agent start/end event on the current stream.
func SubagentLifecycle(ctx context.Context, child, task string, end bool, text string) {
	agent.Emit(ctx, SubagentEvent{Agent: child, Task: task, End: end, Text: text})
}

// TaskEvent is a stream event attributed to the sub-agent task that
// produced it (Deep Agents' stream.subagents): Task is "" for the main
// agent, else the id of the top-level task (the call that started it).
type TaskEvent struct {
	Task  string
	Agent string
	Event agent.Event
}

// ByTask attributes the events of an agent stream to sub-agent tasks, so
// a UI can show each delegated task apart from the main conversation, even
// when several run in parallel.
func ByTask(stream iter.Seq2[agent.Event, error]) iter.Seq2[TaskEvent, error] {
	return func(yield func(TaskEvent, error) bool) {
		for ev, err := range stream {
			te := TaskEvent{Event: ev, Task: ev.Task, Agent: ev.Agent}
			if ev.Kind == agent.EventCustom {
				var se SubagentEvent
				if json.Unmarshal(ev.Custom, &se) == nil && se.Agent != "" {
					te.Task, te.Agent = se.Task, se.Agent
					te.Event.Kind = EventSubagentStart
					if se.End {
						te.Event.Kind = EventSubagentEnd
					}
					te.Event.Text = se.Text
				}
			}
			if !yield(te, err) || err != nil {
				return
			}
		}
	}
}
