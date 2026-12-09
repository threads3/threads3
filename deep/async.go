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

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep/internal/hostbridge"
	"github.com/threads3/threads3/log"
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
// the ids whose final status was reported to it ("-"+id resets one).
var (
	asyncTasks    = agent.NewState[map[string]string]("deep.async_tasks")
	asyncNotified = agent.NewState[[]string]("deep.async_notified")
	// asyncRemote maps a task id to its service's id (RemoteAgent.Start).
	asyncRemote = agent.NewState[map[string]string]("deep.async_remote")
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
	a     *agent.Agent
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

func threadExists(ctx context.Context, a *agent.Agent, thread string) bool {
	entries, err := a.Entries(ctx, thread)
	return err == nil && len(entries) > 0
}

func (la localAgent) Start(ctx context.Context, key, text string) (string, error) {
	if threadExists(ctx, la.a, key) || la.tasks.job(key) != nil {
		return key, nil // started before: a re-run of the call finds it
	}
	if la.tasks.running() >= la.tasks.max {
		return "", fmt.Errorf("too many background tasks running (max %d): wait for one to finish or cancel one", la.tasks.max)
	}
	la.start(ctx, key, agent.Prompt(text), supervisorOf(ctx))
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
	entries, err := la.a.Entries(ctx, id)
	if err != nil || len(entries) == 0 {
		return TaskStopped, "", nil
	}
	input, approvals, err := childWaits(entries)
	if err != nil {
		return TaskError, err.Error(), nil
	}
	switch {
	case len(approvals) > 0:
		return TaskWaiting, "", nil
	case input:
		msgs, _, err := childMessages(ctx, la.a, id)
		if err != nil {
			return TaskError, err.Error(), nil
		}
		return TaskSuccess, lastAssistantText(msgs), nil
	default:
		if la.tasks.running() < la.tasks.max {
			la.start(ctx, id, agent.Input{}, "")
			return TaskRunning, "", nil
		}
		return TaskStopped, "", nil
	}
}

// Update stops the task's current run and continues its thread with text.
func (la localAgent) Update(ctx context.Context, id, text string) (string, error) {
	if j := la.tasks.job(id); j != nil && j.status == TaskRunning {
		j.cancel()
		<-j.done
	}
	if err := la.a.Steer(ctx, id, schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}); err != nil {
		return "", err
	}
	la.start(ctx, id, agent.Input{}, supervisorOf(ctx))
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
func (la localAgent) start(ctx context.Context, thread string, in agent.Input, supervisor string) {
	l := la.tasks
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
		res, err := la.a.Invoke(jctx, thread, in)
		l.mu.Lock()
		switch {
		case jctx.Err() != nil:
			j.status = TaskCancelled
		case err != nil:
			j.status, j.result = TaskError, err.Error()
		case res != nil && res.Status == agent.StatusPaused:
			j.status = TaskWaiting
		case res != nil && res.Status == agent.StatusOutcomeUnknown:
			j.status, j.result = TaskError, "outcome-unknown side effect; reconcile thread "+thread
		default:
			j.status, j.result = TaskSuccess, ""
			if res != nil && res.Message != nil {
				j.result = schema.Text(res.Message.Content)
			}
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
func (s *asyncSubAgents) addLocal(name string, a *agent.Agent) {
	s.agents[name] = localAgent{tasks: s.local, a: a}
}

// NameAsyncSubAgents names the async sub-agent middleware.
const NameAsyncSubAgents = "async_subagents"

func (s *asyncSubAgents) Name() string { return NameAsyncSubAgents }

func (s *asyncSubAgents) Prompt(agent.PromptContext) string {
	return "## Background tasks\nFor long or parallel work, start a background task with `start_async_task` and keep helping the user; do not poll. Use `check_async_task` when the user asks or when you need the result, `update_async_task` to send new instructions, `cancel_async_task` to stop one and `list_async_tasks` for an overview. Finished tasks are reported to you as notifications. Available:\n" + strings.Join(s.descs, "\n")
}

func asyncEntries(ctx context.Context) []log.Entry {
	if rt := agent.RuntimeOf(ctx); rt != nil {
		return rt.Entries
	}
	return nil
}

func asyncMap(entries []log.Entry, state *agent.State[map[string]string]) map[string]string {
	m, found, err := state.Get(entries)
	if err != nil || !found {
		return map[string]string{}
	}
	return m
}

// rid is the service's id of task id (local tasks: the id itself, also
// for tasks tracked before ids were recorded).
func rid(entries []log.Entry, id string) string {
	if r, ok := asyncMap(entries, asyncRemote)[id]; ok {
		return r
	}
	return id
}

// status reports a task from the service that runs it.
func (s *asyncSubAgents) status(ctx context.Context, entries []log.Entry, id, agentName string) AsyncTask {
	t := AsyncTask{ID: id, Agent: agentName}
	ra := s.agents[agentName]
	if ra == nil {
		t.Status, t.Result = TaskError, "unknown agent "+agentName
		return t
	}
	status, result, err := ra.Status(ctx, rid(entries, id))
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

func writeAsyncState(ctx context.Context, entries ...log.Entry) error {
	return agent.WriteEntries(ctx, entries...)
}

func mapStateEntry(state *agent.State[map[string]string], entries []log.Entry, mutate func(map[string]string)) (log.Entry, error) {
	m := maps.Clone(asyncMap(entries, state))
	if m == nil {
		m = map[string]string{}
	}
	mutate(m)
	return state.Entry(m)
}

func listStateEntry(entries []log.Entry, mutate func([]string) []string) (log.Entry, error) {
	cur, _, err := asyncNotified.Get(entries)
	if err != nil {
		return log.Entry{}, err
	}
	return asyncNotified.Entry(mutate(append([]string(nil), cur...)))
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
	tracked := func(ctx context.Context) map[string]string { return asyncMap(asyncEntries(ctx), asyncTasks) }
	// lookup resolves a tracked task to its agent's service.
	lookup := func(ctx context.Context, id string) (string, RemoteAgent, *tool.Result) {
		agentName, ok := tracked(ctx)[id]
		if !ok || s.agents[agentName] == nil {
			r := tool.TextResult("unknown task "+id, true)
			return "", nil, &r
		}
		return agentName, s.agents[agentName], nil
	}
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: "start_async_task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true, PreserveSecretTemplates: true,
			Description: "Start a background task with a sub-agent; returns its task id at once."},
			func(ctx context.Context, c tool.Call, in startIn) (tool.Result, error) {
				ra := s.agents[in.SubagentType]
				if ra == nil {
					names := slices.Sorted(maps.Keys(s.agents))
					return tool.TextResult(fmt.Sprintf("unknown subagent_type %q; available: %s", in.SubagentType, strings.Join(names, ", ")), true), nil
				}
				entries := asyncEntries(ctx)
				id := c.TaskID + "/async/" + c.CallID
				if _, ok := asyncMap(entries, asyncRemote)[id]; !ok {
					r, err := ra.Start(tool.WithCall(ctx, c), id, in.Description)
					if err != nil {
						return tool.TextResult("could not start the task: "+err.Error(), true), nil
					}
					re, err := mapStateEntry(asyncRemote, entries, func(m map[string]string) { m[id] = r })
					if err != nil {
						return tool.Result{}, err
					}
					if err := writeAsyncState(ctx, re); err != nil {
						return tool.Result{}, err
					}
					s.watch(ctx, ra, r, c.TaskID)
				}
				te, err := mapStateEntry(asyncTasks, entries, func(m map[string]string) { m[id] = in.SubagentType })
				if err != nil {
					return tool.Result{}, err
				}
				if err := writeAsyncState(ctx, te); err != nil {
					return tool.Result{}, err
				}
				return tool.TextResult("started task "+id, false), nil
			}),
		tool.Typed(tool.Spec{Name: "check_async_task", Version: "1", Effect: tool.EffectReadOnly, Description: "Status and, when done, result of a background task."},
			func(ctx context.Context, _ tool.Call, in idIn) (tool.Result, error) {
				agentName, _, bad := lookup(ctx, in.TaskID)
				if bad != nil {
					return *bad, nil
				}
				return tool.TextResult(taskLine(s.status(ctx, asyncEntries(ctx), in.TaskID, agentName)), false), nil
			}),
		tool.Typed(tool.Spec{Name: "update_async_task", Version: "1", Effect: tool.EffectExternalWrite, PreserveSecretTemplates: true,
			Description: "Send new instructions to a background task; its current run stops and it continues with its history plus the message."},
			func(ctx context.Context, c tool.Call, in updateIn) (tool.Result, error) {
				_, ra, bad := lookup(ctx, in.TaskID)
				if bad != nil {
					return *bad, nil
				}
				entries := asyncEntries(ctx)
				r, err := ra.Update(tool.WithCall(ctx, c), rid(entries, in.TaskID), in.Message)
				if err != nil {
					return tool.TextResult("could not update the task: "+err.Error(), true), nil
				}
				re, err := mapStateEntry(asyncRemote, entries, func(m map[string]string) { m[in.TaskID] = r })
				if err != nil {
					return tool.Result{}, err
				}
				ne, err := listStateEntry(entries, func(cur []string) []string { return append(cur, "-"+in.TaskID) })
				if err != nil {
					return tool.Result{}, err
				}
				if err := writeAsyncState(ctx, re, ne); err != nil {
					return tool.Result{}, err
				}
				s.watch(ctx, ra, r, c.TaskID)
				return tool.TextResult("updated task "+in.TaskID+": running", false), nil
			}),
		tool.Typed(tool.Spec{Name: "cancel_async_task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true, Description: "Stop a background task."},
			func(ctx context.Context, _ tool.Call, in idIn) (tool.Result, error) {
				_, ra, bad := lookup(ctx, in.TaskID)
				if bad != nil {
					return *bad, nil
				}
				if err := ra.Cancel(ctx, rid(asyncEntries(ctx), in.TaskID)); err != nil {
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
					t := s.status(ctx, asyncEntries(ctx), id, tasks[id])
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

// WrapModel reports tasks that finished since the last report as a
// notification message at the start of the supervisor's next model call.
// The message and the notified state commit atomically with that reply.
func (s *asyncSubAgents) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		rt := agent.RuntimeOf(ctx)
		if rt == nil {
			return next(ctx, req)
		}
		entries := rt.Entries
		tasks := asyncMap(entries, asyncTasks)
		notified, _, err := asyncNotified.Get(entries)
		if err != nil {
			return nil, err
		}
		var done []string
		var lines []string
		for _, id := range slices.Sorted(maps.Keys(tasks)) {
			if reported(notified, id) {
				continue
			}
			t := s.status(ctx, entries, id, tasks[id])
			if t.Status == TaskRunning {
				continue
			}
			done = append(done, id)
			lines = append(lines, taskLine(t))
		}
		if len(done) == 0 {
			return next(ctx, req)
		}
		m := schema.Message{ID: fmt.Sprintf("async-notification-%d", len(entries)), Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: "[background task update]\n" + strings.Join(lines, "\n\n")}}}
		cp := *req
		cp.Messages = append(append([]schema.Message(nil), req.Messages...), m)
		resp, err := next(ctx, &cp)
		if err != nil {
			return nil, err
		}
		me, err := log.Message.New(m)
		if err != nil {
			return nil, err
		}
		ne, err := asyncNotified.Entry(append(append([]string(nil), notified...), done...))
		if err != nil {
			return nil, err
		}
		resp.Entries = append(resp.Entries, me, ne)
		return resp, nil
	}
}

var _ agent.Middleware = (*asyncSubAgents)(nil)

// selfWaking is a RemoteAgent whose host wakes the supervisor itself (the
// engine re-queues a run whose background children end): no polling.
type selfWaking interface{ wakesSupervisor() }

var errAsyncNoThread = errors.New("deep: async task thread does not exist")

var _ = errAsyncNoThread
