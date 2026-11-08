package deep

import (
	"context"
	"slices"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/tools/coding"
)

// UIState is what a frontend shows next to a deep agent's conversation
// (Deep Agents' frontend SDK state): the todo list, the files of the
// thread's state backend, pending approvals and background tasks. Read
// it after each streamed event or when a client reconnects.
type UIState struct {
	Todos      []coding.TodoItem                   `json:"todos"`
	Files      []string                            `json:"files"`
	Approvals  map[string]agentkit.ApprovalRequest `json:"approvals,omitempty"`
	AsyncTasks map[string]string                   `json:"async_tasks,omitempty"` // task id → sub-agent
	Messages   int                                 `json:"messages"`
}

// ThreadUIState reads the UI state of a thread.
func ThreadUIState(ctx context.Context, a *Agent, thread string) (UIState, error) {
	snap, err := a.State(ctx, thread)
	if err != nil {
		return UIState{}, err
	}
	u := UIState{Todos: Todos.Get(snap.State), AsyncTasks: asyncTasks.Get(snap.State),
		Messages: len(agentkit.Messages.Get(snap.State))}
	for p, f := range Files.Get(snap.State) {
		if f != nil {
			u.Files = append(u.Files, p)
		}
	}
	slices.Sort(u.Files)
	if len(snap.Interrupts) > 0 {
		u.Approvals = agentkit.Requests(&agentkit.Result{Interrupts: snap.Interrupts})
	}
	return u, nil
}
