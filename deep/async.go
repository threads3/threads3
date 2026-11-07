package deep

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// AsyncSubAgent is a specialist the main agent starts in the background
// (Deep Agents' async subagents): start_async_task returns at once, the
// supervisor keeps talking to the user and checks, updates or cancels the
// task later; finished tasks are reported at the start of its next run.
type AsyncSubAgent = SubAgent

// Async task statuses.
const (
	TaskRunning   = "running"
	TaskSuccess   = "success"
	TaskError     = "error"
	TaskCancelled = "cancelled"
	TaskWaiting   = "waiting" // paused for input or approval
	TaskStopped   = "stopped" // the process ended while it ran; update restarts it
)

// AsyncTask is a tracked background task.
type AsyncTask struct {
	ID     string `json:"id"`
	Agent  string `json:"agent"`
	Status string `json:"status"`
	Result string `json:"result,omitempty"`
}

// asyncTasks is the supervisor's task list (id → agent); notified holds
// the ids whose final status was reported to it.
var (
	asyncTasks    = kernel.NewChannel[map[string]string]("async_tasks")
	asyncNotified = kernel.NewReducedChannel("async_notified", kernel.Append[string])
)

// job is a task running in this process.
type job struct {
	cancel context.CancelFunc
	done   chan struct{}
	status string
	result string
}

type asyncSubAgents struct {
	agents map[string]*agentkit.Agent
	descs  []string
	mu     sync.Mutex
	jobs   map[string]*job // task id = child thread
}

func newAsyncSubAgents() *asyncSubAgents {
	return &asyncSubAgents{agents: map[string]*agentkit.Agent{}, jobs: map[string]*job{}}
}

// NameAsyncSubAgents names the async sub-agent middleware.
const NameAsyncSubAgents = "async_subagents"

func (s *asyncSubAgents) Name() string { return NameAsyncSubAgents }
func (s *asyncSubAgents) Channels() []kernel.ChannelDef {
	return []kernel.ChannelDef{asyncTasks, asyncNotified}
}

func (s *asyncSubAgents) SystemPrompt(kernel.State) string {
	return "## Background tasks\nFor long or parallel work, start a background task with `start_async_task` and keep helping the user; do not poll. Use `check_async_task` when the user asks or when you need the result, `update_async_task` to send new instructions, `cancel_async_task` to stop one and `list_async_tasks` for an overview. Finished tasks are reported to you as notifications. Available:\n" + strings.Join(s.descs, "\n")
}

// start runs agent on thread in the background with input.
func (s *asyncSubAgents) start(ctx context.Context, agent, thread string, in agentkit.Input) {
	a := s.agents[agent]
	// the task outlives the tool call; it keeps the run-time context
	rt := agentkit.RuntimeOf(ctx)
	var opts []agentkit.InvokeOption
	if rt != nil && rt.Context != nil {
		opts = append(opts, agentkit.WithContext(rt.Context))
	}
	jctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	j := &job{cancel: cancel, done: make(chan struct{}), status: TaskRunning}
	s.mu.Lock()
	if old := s.jobs[thread]; old != nil && old.status == TaskRunning {
		old.cancel()
		<-old.done
	}
	s.jobs[thread] = j
	s.mu.Unlock()
	go func() {
		defer close(j.done)
		res, err := a.Invoke(jctx, thread, in, opts...)
		s.mu.Lock()
		defer s.mu.Unlock()
		switch {
		case jctx.Err() != nil:
			j.status = TaskCancelled
		case err != nil:
			j.status, j.result = TaskError, err.Error()
		case res.Interrupted():
			j.status = TaskWaiting
		default:
			j.status, j.result = TaskSuccess, res.Text()
		}
	}()
}

// status reports a task: live from this process, else from its thread.
func (s *asyncSubAgents) status(ctx context.Context, id, agent string) AsyncTask {
	t := AsyncTask{ID: id, Agent: agent}
	s.mu.Lock()
	j := s.jobs[id]
	if j != nil {
		t.Status, t.Result = j.status, j.result
	}
	s.mu.Unlock()
	if j != nil {
		return t
	}
	a := s.agents[agent]
	if a == nil {
		t.Status, t.Result = TaskError, "unknown agent "+agent
		return t
	}
	snap, err := a.State(ctx, id)
	switch {
	case err != nil:
		t.Status = TaskStopped
	case len(snap.Interrupts) > 0:
		t.Status = TaskWaiting
	case len(snap.Next) > 0:
		t.Status = TaskStopped
	default:
		t.Status = TaskSuccess
		t.Result = (&agentkit.Result{Messages: agentkit.Messages.Get(snap.State)}).Text()
	}
	return t
}

func taskLine(t AsyncTask) string {
	line := fmt.Sprintf("task %s (%s): %s", t.ID, t.Agent, t.Status)
	if t.Result != "" {
		line += "\n" + t.Result
	}
	return line
}

func (s *asyncSubAgents) Tools() []tool.Tool {
	type startIn struct {
		Description  string `json:"description" desc:"the complete task: the sub-agent sees nothing else"`
		SubagentType string `json:"subagent_type" desc:"which sub-agent to use"`
	}
	type idIn struct {
		TaskID string `json:"task_id"`
	}
	type updateIn struct {
		TaskID  string `json:"task_id"`
		Message string `json:"message" desc:"new instructions"`
	}
	tracked := func(ctx context.Context) map[string]string {
		st, _ := agentkit.ToolState(ctx)
		return asyncTasks.Get(st)
	}
	lookup := func(ctx context.Context, id string) (string, bool) {
		agent, ok := tracked(ctx)[id]
		return agent, ok
	}
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: "start_async_task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true,
			Description: "Start a background task with a sub-agent; returns its task id at once."},
			func(ctx context.Context, c tool.Call, in startIn) (tool.Result, error) {
				if s.agents[in.SubagentType] == nil {
					return tool.TextResult(fmt.Sprintf("unknown subagent_type %q; available: %s", in.SubagentType, strings.Join(slices.Sorted(maps.Keys(s.agents)), ", ")), true), nil
				}
				// the call id names the task: a re-run of this call finds it
				id := c.TaskID + "/async/" + c.CallID
				if _, err := s.agents[in.SubagentType].State(ctx, id); errors.Is(err, kernel.ErrNoThread) {
					s.mu.Lock()
					running := s.jobs[id] != nil
					s.mu.Unlock()
					if !running {
						s.start(ctx, in.SubagentType, id, agentkit.Prompt(in.Description))
					}
				}
				tasks := maps.Clone(tracked(ctx))
				if tasks == nil {
					tasks = map[string]string{}
				}
				tasks[id] = in.SubagentType
				agentkit.ToolWrites(ctx, asyncTasks.Set(tasks))
				return tool.TextResult("started task "+id, false), nil
			}),
		tool.Typed(tool.Spec{Name: "check_async_task", Version: "1", Effect: tool.EffectReadOnly, Description: "Status and, when done, result of a background task."},
			func(ctx context.Context, _ tool.Call, in idIn) (tool.Result, error) {
				agent, ok := lookup(ctx, in.TaskID)
				if !ok {
					return tool.TextResult("unknown task "+in.TaskID, true), nil
				}
				return tool.TextResult(taskLine(s.status(ctx, in.TaskID, agent)), false), nil
			}),
		tool.Typed(tool.Spec{Name: "update_async_task", Version: "1", Effect: tool.EffectExternalWrite,
			Description: "Send new instructions to a background task; its current run stops and it continues with its history plus the message."},
			func(ctx context.Context, _ tool.Call, in updateIn) (tool.Result, error) {
				agent, ok := lookup(ctx, in.TaskID)
				if !ok {
					return tool.TextResult("unknown task "+in.TaskID, true), nil
				}
				s.start(ctx, agent, in.TaskID, agentkit.Prompt(in.Message))
				return tool.TextResult("updated task "+in.TaskID+": running", false), nil
			}),
		tool.Typed(tool.Spec{Name: "cancel_async_task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true, Description: "Stop a background task."},
			func(ctx context.Context, _ tool.Call, in idIn) (tool.Result, error) {
				if _, ok := lookup(ctx, in.TaskID); !ok {
					return tool.TextResult("unknown task "+in.TaskID, true), nil
				}
				s.mu.Lock()
				j := s.jobs[in.TaskID]
				s.mu.Unlock()
				if j != nil {
					j.cancel()
					<-j.done
				} else {
					s.mu.Lock()
					s.jobs[in.TaskID] = &job{cancel: func() {}, done: closed(), status: TaskCancelled}
					s.mu.Unlock()
				}
				return tool.TextResult("cancelled task "+in.TaskID, false), nil
			}),
		tool.Typed(tool.Spec{Name: "list_async_tasks", Version: "1", Effect: tool.EffectReadOnly, Description: "List background tasks with their status."},
			func(ctx context.Context, _ tool.Call, _ struct{}) (tool.Result, error) {
				tasks := tracked(ctx)
				if len(tasks) == 0 {
					return tool.TextResult("no background tasks", false), nil
				}
				var lines []string
				for _, id := range slices.Sorted(maps.Keys(tasks)) {
					t := s.status(ctx, id, tasks[id])
					lines = append(lines, fmt.Sprintf("task %s (%s): %s", t.ID, t.Agent, t.Status))
				}
				return tool.TextResult(strings.Join(lines, "\n"), false), nil
			}),
	}
}

func closed() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}

// BeforeAgent reports tasks that finished since the last report as a
// notification message at the start of the supervisor's run.
func (s *asyncSubAgents) BeforeAgent(ctx context.Context, c *agentkit.Context) error {
	tasks := asyncTasks.Get(c.State)
	notified := asyncNotified.Get(c.State)
	var done []string
	var lines []string
	for _, id := range slices.Sorted(maps.Keys(tasks)) {
		if slices.Contains(notified, id) {
			continue
		}
		t := s.status(ctx, id, tasks[id])
		if t.Status == TaskRunning {
			continue
		}
		done = append(done, id)
		lines = append(lines, taskLine(t))
	}
	if len(done) == 0 {
		return nil
	}
	m := schema.Message{ID: "async-notification-" + done[0], Role: schema.RoleUser,
		Content: []schema.Block{{Type: schema.BlockText, Text: "[background task update]\n" + strings.Join(lines, "\n\n")}}}
	c.Write(agentkit.Messages.Set([]schema.Message{m}))
	c.Write(asyncNotified.Set(done))
	return nil
}

var (
	_ agentkit.ToolProvider    = (*asyncSubAgents)(nil)
	_ agentkit.BeforeAgentHook = (*asyncSubAgents)(nil)
	_ agentkit.PromptProvider  = (*asyncSubAgents)(nil)
)
