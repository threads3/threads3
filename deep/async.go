package deep

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep/internal/hostbridge"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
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
	// asyncRemote maps a task id to its service's id (RemoteAgent.Start)
	asyncRemote = kernel.NewChannel[map[string]string]("async_remote")
)

// RemoteAgent runs background tasks in another service (Deep Agents'
// remote async sub-agents over Agent Protocol / A2A; a2a.RemoteAgent
// adapts an A2A client). Statuses are the Task* constants.
type RemoteAgent interface {
	// Start begins a task; key is stable for one start (idempotency).
	Start(ctx context.Context, key, text string) (taskID string, err error)
	Status(ctx context.Context, taskID string) (status, result string, err error)
	// Update sends new instructions; it may continue under a new task id.
	Update(ctx context.Context, taskID, text string) (newTaskID string, err error)
	Cancel(ctx context.Context, taskID string) error
}

// RemoteSubAgent is an async sub-agent served by a RemoteAgent.
type RemoteSubAgent struct {
	Name        string
	Description string
	Agent       RemoteAgent
}

// WithWake is called when a background task (local or remote) finishes
// while the supervisor may be idle (Deep Agents wakes the supervisor):
// the host starts a new turn on taskID (tool.Call.TaskID of the start
// call; on the engine, the engine task), whose first model call carries
// the notification. Remote tasks are watched every poll interval
// (default 2s) for it.
func WithWake(wake func(ctx context.Context, taskID string), poll time.Duration) Option {
	return func(c *config) error { c.wake, c.wakePoll = wake, poll; return nil }
}

// WithMaxRunningTasks bounds the in-process background tasks running at
// once (default 16); start_async_task refuses more.
func WithMaxRunningTasks(n int) Option {
	return func(c *config) error {
		if n < 1 {
			return fmt.Errorf("deep: WithMaxRunningTasks(%d): must be at least 1", n)
		}
		c.maxRunning = n
		return nil
	}
}

// WithRemoteSubAgents adds async sub-agents that run in other services:
// start / check / update / cancel / list work as for local ones, and
// finished tasks are reported on the supervisor's next turn.
func WithRemoteSubAgents(rs ...RemoteSubAgent) Option {
	return func(c *config) error { c.remote = append(c.remote, rs...); return nil }
}

// job is a task running in this process.
type job struct {
	cancel context.CancelFunc
	done   chan struct{}
	status string
	result string
	ended  time.Time
}

const (
	// defaultMaxRunningTasks bounds the background tasks running at once
	// per agent (WithMaxRunningTasks); start_async_task refuses more.
	defaultMaxRunningTasks = 16
	// endedJobTTL: finished jobs are forgotten after this (their thread
	// still answers check_async_task), cancelled ones are kept.
	endedJobTTL = time.Hour
)

// localTasks runs an agent's async sub-agents in this process, behind the
// same RemoteAgent interface as remote ones (one task protocol, two
// transports): the task id is the child thread, a finished task wakes the
// supervisor itself.
type localTasks struct {
	wake func(ctx context.Context, taskID string)
	max  int // running tasks at once
	mu   sync.Mutex
	jobs map[string]*job // task id = child thread
}

// localAgent is one async sub-agent served by localTasks.
type localAgent struct {
	tasks *localTasks
	a     *agentkit.Agent
}

func (localAgent) wakesSupervisor() {}

// running counts the tasks running in this process.
func (l *localTasks) running() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, j := range l.jobs {
		if j.status == TaskRunning {
			n++
		}
	}
	return n
}

func (l *localTasks) job(id string) *job {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.jobs[id]
}

// supervisorOf is the task of the call that started or updated a task
// (woken when it ends).
func supervisorOf(ctx context.Context) string {
	c, _ := tool.CallFrom(ctx)
	return c.TaskID
}

func (la localAgent) Start(ctx context.Context, key, text string) (string, error) {
	if _, err := la.a.State(ctx, key); !errors.Is(err, kernel.ErrNoThread) || la.tasks.job(key) != nil {
		return key, nil // started before: a re-run of the call finds it
	}
	if la.tasks.running() >= la.tasks.max {
		return "", fmt.Errorf("too many background tasks running (max %d): wait for one to finish or cancel one", la.tasks.max)
	}
	la.start(ctx, key, agentkit.Prompt(text), supervisorOf(ctx))
	return key, nil
}

// Status reports a task live from this process, else from its thread (a
// task the process stopped while it ran continues where it stopped).
func (la localAgent) Status(ctx context.Context, id string) (string, string, error) {
	if j := la.tasks.job(id); j != nil {
		la.tasks.mu.Lock()
		defer la.tasks.mu.Unlock()
		return j.status, j.result, nil
	}
	snap, err := la.a.State(ctx, id)
	switch {
	case err != nil:
		return TaskStopped, "", nil
	case len(snap.Interrupts) > 0:
		return TaskWaiting, "", nil
	case len(snap.Next) > 0:
		if la.tasks.running() < la.tasks.max {
			la.start(ctx, id, agentkit.Continue(), "")
			return TaskRunning, "", nil
		}
		return TaskStopped, "", nil
	}
	return TaskSuccess, (&agentkit.Result{Messages: agentkit.Messages.Get(snap.State)}).Text(), nil
}

// Update stops the task's current run and continues its thread with text.
func (la localAgent) Update(ctx context.Context, id, text string) (string, error) {
	la.start(ctx, id, agentkit.Prompt(text), supervisorOf(ctx))
	return id, nil
}

func (la localAgent) Cancel(_ context.Context, id string) error {
	if j := la.tasks.job(id); j != nil {
		j.cancel()
		<-j.done
		return nil
	}
	la.tasks.mu.Lock()
	la.tasks.jobs[id] = &job{cancel: func() {}, done: closed(), status: TaskCancelled}
	la.tasks.mu.Unlock()
	return nil
}

// start runs the agent on thread in the background with input; when it
// ends (not cancelled) the supervisor's task (supervisor, "" = none) is
// woken.
func (la localAgent) start(ctx context.Context, thread string, in agentkit.Input, supervisor string) {
	l := la.tasks
	// the task outlives the tool call; it keeps the run-time context
	rt := agentkit.RuntimeOf(ctx)
	var opts []agentkit.InvokeOption
	if rt != nil && rt.Context != nil {
		opts = append(opts, agentkit.WithContext(rt.Context))
	}
	jctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	j := &job{cancel: cancel, done: make(chan struct{}), status: TaskRunning}
	l.mu.Lock()
	old := l.jobs[thread]
	l.jobs[thread] = j
	for id, e := range l.jobs {
		if e.status != TaskRunning && e.status != TaskCancelled && time.Since(e.ended) > endedJobTTL {
			delete(l.jobs, id)
		}
	}
	l.mu.Unlock()
	if old != nil && old.status == TaskRunning {
		old.cancel()
		<-old.done
	}
	wctx := context.WithoutCancel(ctx)
	go func() {
		defer close(j.done)
		res, err := la.a.Invoke(jctx, thread, in, opts...)
		l.mu.Lock()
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
		j.ended = time.Now()
		cancelled := j.status == TaskCancelled
		l.mu.Unlock()
		if l.wake != nil && supervisor != "" && !cancelled {
			l.wake(wctx, supervisor)
		}
	}()
}

// asyncSubAgents serves start/check/update/cancel/list over every async
// sub-agent, local (localTasks) or remote, through RemoteAgent.
type asyncSubAgents struct {
	agents   map[string]RemoteAgent
	local    *localTasks
	wake     func(ctx context.Context, taskID string)
	wakePoll time.Duration
	watching map[string]bool
	descs    []string
	mu       sync.Mutex
}

func newAsyncSubAgents(wake func(ctx context.Context, taskID string), poll time.Duration, maxRunning int) *asyncSubAgents {
	if maxRunning <= 0 {
		maxRunning = defaultMaxRunningTasks
	}
	return &asyncSubAgents{agents: map[string]RemoteAgent{}, local: &localTasks{wake: wake, max: maxRunning, jobs: map[string]*job{}}, wake: wake, wakePoll: poll}
}

// addLocal registers an in-process async sub-agent.
func (s *asyncSubAgents) addLocal(name string, a *agentkit.Agent) {
	s.agents[name] = localAgent{tasks: s.local, a: a}
}

// NameAsyncSubAgents names the async sub-agent middleware.
const NameAsyncSubAgents = "async_subagents"

func (s *asyncSubAgents) Name() string { return NameAsyncSubAgents }
func (s *asyncSubAgents) Channels() []kernel.ChannelDef {
	return []kernel.ChannelDef{asyncTasks, asyncNotified, asyncRemote}
}

func (s *asyncSubAgents) SystemPrompt(kernel.State) string {
	return "## Background tasks\nFor long or parallel work, start a background task with `start_async_task` and keep helping the user; do not poll. Use `check_async_task` when the user asks or when you need the result, `update_async_task` to send new instructions, `cancel_async_task` to stop one and `list_async_tasks` for an overview. Finished tasks are reported to you as notifications. Available:\n" + strings.Join(s.descs, "\n")
}

// rid is the service's id of task id (local tasks: the id itself, also
// for tasks tracked before ids were recorded).
func rid(st kernel.State, id string) string {
	if r, ok := asyncRemote.Get(st)[id]; ok {
		return r
	}
	return id
}

// status reports a task from the service that runs it.
func (s *asyncSubAgents) status(ctx context.Context, st kernel.State, id, agent string) AsyncTask {
	t := AsyncTask{ID: id, Agent: agent}
	ra := s.agents[agent]
	if ra == nil {
		t.Status, t.Result = TaskError, "unknown agent "+agent
		return t
	}
	status, result, err := ra.Status(ctx, rid(st, id))
	if err != nil {
		status, result = TaskRunning, "" // unreachable: try again later
	}
	t.Status, t.Result = status, result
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
	state := func(ctx context.Context) kernel.State {
		st, _ := agentkit.ToolState(ctx)
		return st
	}
	tracked := func(ctx context.Context) map[string]string { return asyncTasks.Get(state(ctx)) }
	setRemote := func(ctx context.Context, id, r string) {
		m := maps.Clone(asyncRemote.Get(state(ctx)))
		if m == nil {
			m = map[string]string{}
		}
		m[id] = r
		agentkit.ToolWrites(ctx, asyncRemote.Set(m))
	}
	// lookup resolves a tracked task to its agent's service
	lookup := func(ctx context.Context, id string) (string, RemoteAgent, *tool.Result) {
		agent, ok := tracked(ctx)[id]
		if !ok || s.agents[agent] == nil {
			r := tool.TextResult("unknown task "+id, true)
			return "", nil, &r
		}
		return agent, s.agents[agent], nil
	}
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: "start_async_task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true,
			Description: "Start a background task with a sub-agent; returns its task id at once."},
			func(ctx context.Context, c tool.Call, in startIn) (tool.Result, error) {
				ra := s.agents[in.SubagentType]
				if ra == nil {
					names := slices.Sorted(maps.Keys(s.agents))
					return tool.TextResult(fmt.Sprintf("unknown subagent_type %q; available: %s", in.SubagentType, strings.Join(names, ", ")), true), nil
				}
				// the call id names the task: a re-run of this call finds it
				id := c.TaskID + "/async/" + c.CallID
				if _, ok := asyncRemote.Get(state(ctx))[id]; !ok {
					r, err := ra.Start(tool.WithCall(ctx, c), id, in.Description)
					if err != nil {
						return tool.TextResult("could not start the task: "+err.Error(), true), nil
					}
					setRemote(ctx, id, r)
					s.watch(ctx, ra, r, c.TaskID)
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
				agent, _, bad := lookup(ctx, in.TaskID)
				if bad != nil {
					return *bad, nil
				}
				return tool.TextResult(taskLine(s.status(ctx, state(ctx), in.TaskID, agent)), false), nil
			}),
		tool.Typed(tool.Spec{Name: "update_async_task", Version: "1", Effect: tool.EffectExternalWrite,
			Description: "Send new instructions to a background task; its current run stops and it continues with its history plus the message."},
			func(ctx context.Context, c tool.Call, in updateIn) (tool.Result, error) {
				_, ra, bad := lookup(ctx, in.TaskID)
				if bad != nil {
					return *bad, nil
				}
				r, err := ra.Update(tool.WithCall(ctx, c), rid(state(ctx), in.TaskID), in.Message)
				if err != nil {
					return tool.TextResult("could not update the task: "+err.Error(), true), nil
				}
				setRemote(ctx, in.TaskID, r)
				s.watch(ctx, ra, r, c.TaskID)
				// a new round: report it when it finishes
				agentkit.ToolWrites(ctx, asyncNotified.Set([]string{"-" + in.TaskID}))
				return tool.TextResult("updated task "+in.TaskID+": running", false), nil
			}),
		tool.Typed(tool.Spec{Name: "cancel_async_task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true, Description: "Stop a background task."},
			func(ctx context.Context, _ tool.Call, in idIn) (tool.Result, error) {
				_, ra, bad := lookup(ctx, in.TaskID)
				if bad != nil {
					return *bad, nil
				}
				if err := ra.Cancel(ctx, rid(state(ctx), in.TaskID)); err != nil {
					return tool.TextResult("could not cancel the task: "+err.Error(), true), nil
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
					t := s.status(ctx, state(ctx), id, tasks[id])
					lines = append(lines, fmt.Sprintf("task %s (%s): %s", t.ID, t.Agent, t.Status))
				}
				return tool.TextResult(strings.Join(lines, "\n"), false), nil
			}),
	}
}

// reported: id's last outcome was reported ("-id" after it = updated
// since, report again).
func reported(notified []string, id string) bool {
	last, reset := -1, -1
	for i, n := range notified {
		switch n {
		case id:
			last = i
		case "-" + id:
			reset = i
		}
	}
	return last >= 0 && reset < last
}

// watch polls a task whose service does not wake the supervisor itself
// until it ends, then wakes the supervisor's task (WithWake).
func (s *asyncSubAgents) watch(ctx context.Context, ra RemoteAgent, rid, taskID string) {
	if _, self := ra.(selfWaking); self || s.wake == nil {
		return
	}
	if _, wakes := ra.(hostbridge.Waker); wakes {
		return
	}
	s.mu.Lock()
	if s.watching == nil {
		s.watching = map[string]bool{}
	}
	if s.watching[rid] {
		s.mu.Unlock()
		return
	}
	s.watching[rid] = true
	s.mu.Unlock()
	poll := s.wakePoll
	if poll <= 0 {
		poll = 2 * time.Second
	}
	wctx := context.WithoutCancel(ctx)
	go func() {
		defer func() { s.mu.Lock(); delete(s.watching, rid); s.mu.Unlock() }()
		t := time.NewTicker(poll)
		defer t.Stop()
		for range t.C {
			status, _, err := ra.Status(wctx, rid)
			if err == nil && status != TaskRunning {
				s.wake(wctx, taskID)
				return
			}
		}
	}()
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
		if reported(notified, id) {
			continue
		}
		t := s.status(ctx, c.State, id, tasks[id])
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

// selfWaking is a RemoteAgent whose host wakes the supervisor itself (the
// engine re-queues a run whose background children end): no polling.
type selfWaking interface{ wakesSupervisor() }
