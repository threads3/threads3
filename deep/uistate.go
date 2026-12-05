package deep

import (
	"context"
	"slices"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/tools/coding"
)

// UIState is what a frontend shows next to a deep agent's conversation
// (Deep Agents' frontend SDK state): the todo list, the files of the
// thread's state backend, pending approvals and background tasks. Read
// it after each streamed event or when a client reconnects.
type UIState struct {
	Todos      []coding.TodoItem          `json:"todos"`
	Files      []string                   `json:"files"`
	Approvals  map[string]ApprovalRequest `json:"approvals,omitempty"`
	AsyncTasks map[string]string          `json:"async_tasks,omitempty"` // task id → sub-agent
	Messages   int                        `json:"messages"`
}

// ThreadUIState reads the UI state of a thread.
func ThreadUIState(ctx context.Context, a *Agent, thread string) (UIState, error) {
	entries, err := a.Entries(ctx, thread)
	if err != nil {
		return UIState{}, err
	}
	u := UIState{}
	if todos, found, err := Todos.Get(entries); err != nil {
		return UIState{}, err
	} else if found {
		u.Todos = todos
	}
	if tasks, found, err := asyncTasks.Get(entries); err != nil {
		return UIState{}, err
	} else if found {
		u.AsyncTasks = tasks
	}
	files, err := projectFiles(entries)
	if err != nil {
		return UIState{}, err
	}
	for p, f := range files {
		if f != nil {
			u.Files = append(u.Files, p)
		}
	}
	slices.Sort(u.Files)
	_, approvals, err := childWaits(entries)
	if err != nil {
		return UIState{}, err
	}
	if len(approvals) > 0 {
		u.Approvals = approvals
	}
	view, err := log.BuildView(entries)
	if err != nil {
		return UIState{}, err
	}
	u.Messages = len(view.Messages)
	return u, nil
}
