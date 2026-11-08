package deep

import (
	"iter"

	"github.com/threads3/framework/agentkit"
)

// TaskEvent is a stream event attributed to the sub-agent task that
// produced it (Deep Agents' stream.subagents): Task is "" for the main
// agent, else the id of the top-level task (the call that started it);
// Agent is the sub-agent's name; Event keeps the full path for nested
// sub-agents.
type TaskEvent struct {
	Task  string
	Agent string
	Event agentkit.Event
}

// ByTask attributes the events of an agent stream to sub-agent tasks, so
// a UI can show each delegated task (its start, text, messages and tool
// calls, report) apart from the main conversation, even when several run
// in parallel.
func ByTask(stream iter.Seq2[agentkit.Event, error]) iter.Seq2[TaskEvent, error] {
	return func(yield func(TaskEvent, error) bool) {
		for ev, err := range stream {
			te := TaskEvent{Event: ev}
			if len(ev.Path) > 0 {
				te.Agent = ev.Path[0]
				if len(ev.Tasks) > 0 {
					te.Task = ev.Tasks[0]
				}
			}
			if !yield(te, err) || err != nil {
				return
			}
		}
	}
}
