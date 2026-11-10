package deep

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing/fstest"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

// Built-in middleware names (pass a middleware with the same Name to
// replace one in place).
const (
	NameTodoList      = "todo_list"
	NameFilesystem    = "filesystem"
	NameSubAgents     = "subagents"
	NameSummarization = "summarization"
	NameSkills        = "skills"
	NameMemory        = "memory"
)

// Todos is the plan written by todo_write.
var Todos = kernel.NewChannel[[]coding.TodoItem]("todos")

// --- todo list -------------------------------------------------------------

type todoList struct{}

// TodoList gives the agent a todo_write planning tool; the plan is kept
// in the Todos channel.
func TodoList() agentkit.Middleware { return todoList{} }

func (todoList) Name() string { return NameTodoList }

func (todoList) Tools() []tool.Tool { return pick(coding.ShellTools(), "todo_write") }

func (todoList) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{Todos} }

func (todoList) SystemPrompt(s kernel.State) string {
	p := "## Planning\nFor tasks with several steps, keep a plan with `todo_write` (mark one item in_progress, complete items as you go). Skip it for simple requests."
	if todos := Todos.Get(s); len(todos) > 0 {
		var b strings.Builder
		for _, t := range todos {
			fmt.Fprintf(&b, "\n- [%s] %s", t.Status, t.Content)
		}
		p += "\nCurrent plan:" + b.String()
	}
	return p
}

func (todoList) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	res, err := next(ctx, c)
	if err == nil && !res.IsError && c.Name == "todo_write" {
		var in struct {
			Todos []coding.TodoItem `json:"todos"`
		}
		if json.Unmarshal(c.Input, &in) == nil {
			agentkit.ToolWrites(ctx, Todos.Set(in.Todos))
		}
	}
	return res, err
}

func pick(ts []tool.Tool, names ...string) []tool.Tool {
	var out []tool.Tool
	for _, t := range ts {
		if slices.Contains(names, t.Spec().Name) {
			out = append(out, t)
		}
	}
	return out
}

// --- sub-agents ------------------------------------------------------------

// SubAgent is a specialist the main agent delegates to with `task`.
type SubAgent struct {
	Name        string
	Description string
	// SystemPrompt is the sub-agent's instructions.
	SystemPrompt string
	// Tools default to the main agent's own tools.
	Tools []tool.Tool
	// Model defaults to the main agent's.
	Model model.Model
	// Middleware is added to the sub-agent's default stack.
	Middleware []agentkit.Middleware
	// Permissions replace the main agent's file permission rules for this
	// sub-agent (nil = inherit); InterruptOn replaces its approval rules
	// (nil = inherit, empty map = none).
	Permissions []Permission
	InterruptOn map[string]agentkit.InterruptConfig
	// Agent is a ready-made sub-agent (an agentkit or deep agent with its
	// own stack, Deep Agents' CompiledSubAgent); Model, Tools and
	// Middleware are then ignored. It must use a durable checkpointer for
	// its threads to survive restarts.
	Agent *agentkit.Agent
	// Run is a sub-agent as a function — a kernel graph, a workflow, a
	// remote call — given the task's thread id and prompt, returning the
	// report. It runs once per task call (kernel.Journal).
	Run func(ctx context.Context, thread, prompt string) (string, error)
}

// GeneralPurpose is the name of the default sub-agent.
const GeneralPurpose = "general-purpose"

// SubAgentRunner runs a task() sub-agent somewhere else than a child
// thread of this process (the engine: as its own child run, with a run
// record, approvals, budget and recovery). handled false = run it here.
type SubAgentRunner func(ctx context.Context, c tool.Call, t TaskRequest) (res tool.Result, handled bool)

// TaskRequest is one task() call for a SubAgentRunner: Prompt is the
// sub-agent's first message (forked context included); a ResponseSchema
// answer must be a JSON object matching it.
type TaskRequest struct {
	Agent, Prompt, Description string
	ResponseSchema             json.RawMessage
}

type subAgents struct {
	runner SubAgentRunner
	agents map[string]*agentkit.Agent
	funcs  map[string]func(ctx context.Context, thread, prompt string) (string, error)
	descs  []string
}

type taskIn struct {
	Description  string `json:"description" desc:"the complete task for the sub-agent: it sees nothing else unless fork is set"`
	SubagentType string `json:"subagent_type" desc:"which sub-agent to use"`
	// Fork gives the sub-agent the conversation so far (Deep Agents'
	// forked sub-agents) instead of a fresh context.
	Fork bool `json:"fork,omitempty" desc:"start the sub-agent with the conversation so far"`
	// ResponseSchema asks for a JSON object matching this JSON Schema.
	ResponseSchema json.RawMessage `json:"response_schema,omitempty" desc:"JSON Schema the sub-agent's answer must match (a JSON object)"`
}

// maxSchemaRetries bounds the sends back of a sub-agent answer that does
// not match its response schema.
const maxSchemaRetries = 2

// taskPrompt is the sub-agent's first message: the task, plus the
// parent's conversation when forked and the response schema.
func taskPrompt(ctx context.Context, in taskIn) string {
	var b strings.Builder
	if in.Fork {
		if st, ok := agentkit.ToolState(ctx); ok {
			b.WriteString("<forked_context>\n")
			for _, m := range agentkit.Messages.Get(st) {
				for _, bl := range m.Content {
					if bl.Type == schema.BlockText && strings.TrimSpace(bl.Text) != "" {
						fmt.Fprintf(&b, "%s: %s\n", m.Role, bl.Text)
					}
				}
			}
			b.WriteString("</forked_context>\n\n")
		}
	}
	b.WriteString(in.Description)
	if len(in.ResponseSchema) > 0 {
		fmt.Fprintf(&b, "\n\nAnswer with only a JSON object (no prose, no code fence) matching this JSON Schema:\n%s", in.ResponseSchema)
	}
	return b.String()
}

// checkAnswer validates a structured answer against its schema; it
// returns the canonical JSON or why it does not match.
func checkAnswer(text string, sch json.RawMessage) (string, error) {
	t := strings.TrimSpace(text)
	t = strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(t, "```json"), "```"), "```")
	t = strings.TrimSpace(t)
	if err := tool.Validate(tool.Spec{Name: "answer", InputSchema: sch}, json.RawMessage(t)); err != nil {
		return "", err
	}
	var v any
	_ = json.Unmarshal([]byte(t), &v)
	out, _ := json.Marshal(v)
	return string(out), nil
}

func (s *subAgents) Name() string { return NameSubAgents }

func (s *subAgents) SystemPrompt(kernel.State) string {
	return "## Sub-agents\nUse `task` to hand an isolated, self-contained piece of work to a sub-agent (it starts with a fresh context — or with this conversation when you set fork — and returns one report; set response_schema for a JSON answer). Run independent tasks in parallel by calling `task` several times in one turn. Available:\n" + strings.Join(s.descs, "\n")
}

func (s *subAgents) Tools() []tool.Tool {
	return []tool.Tool{tool.Typed(tool.Spec{Name: "task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true, // a re-run continues the same child thread
		Description: "Delegate a task to a sub-agent and get its final report."}, s.run)}
}

// run drives the child thread <thread>/task/<call>: a re-run (crash,
// resume) continues the same child instead of starting over, and the
// child's approval pauses surface as this call's interrupt.
func (s *subAgents) run(ctx context.Context, c tool.Call, in taskIn) (tool.Result, error) {
	if s.runner != nil {
		prompt := taskPrompt(ctx, taskIn{Description: in.Description, Fork: in.Fork}) // the host enforces the schema
		if res, ok := s.runner(ctx, c, TaskRequest{Agent: in.SubagentType, Prompt: prompt, Description: in.Description, ResponseSchema: in.ResponseSchema}); ok {
			return res, nil
		}
	}
	if fn := s.funcs[in.SubagentType]; fn != nil {
		thread := c.TaskID + "/task/" + c.CallID
		agentkit.SubagentLifecycle(ctx, in.SubagentType, c.CallID, false, in.Description)
		raw, err := kernel.Journal(ctx, "task:"+c.CallID, func() (json.RawMessage, error) {
			out, err := fn(ctx, thread, taskPrompt(ctx, in))
			if err != nil {
				return nil, err
			}
			return json.Marshal(out)
		})
		if err != nil {
			return tool.TextResult("sub-agent "+in.SubagentType+" failed: "+err.Error(), true), nil
		}
		var text string
		_ = json.Unmarshal(raw, &text)
		agentkit.SubagentLifecycle(ctx, in.SubagentType, c.CallID, true, text)
		return tool.TextResult(text, false), nil
	}
	sub := s.agents[in.SubagentType]
	if sub == nil {
		return tool.TextResult(fmt.Sprintf("unknown subagent_type %q; available: %s", in.SubagentType, strings.Join(s.names(), ", ")), true), nil
	}
	thread := c.TaskID + "/task/" + c.CallID
	// drive runs the child and pipes its stream into ours, so parallel
	// sub-agents show up live (interleaved, tagged with their name).
	drive := func(in agentkit.Input) error {
		for ev, err := range sub.Stream(ctx, thread, in) {
			if err != nil {
				return err
			}
			agentkit.ForwardTask(ctx, sub.Name(), c.CallID, ev)
		}
		return nil
	}
	for {
		snap, err := sub.State(ctx, thread)
		switch {
		case errors.Is(err, kernel.ErrNoThread):
			agentkit.SubagentLifecycle(ctx, sub.Name(), c.CallID, false, in.Description)
			if err := drive(agentkit.Prompt(taskPrompt(ctx, in))); err != nil {
				return tool.Result{}, err
			}
			continue
		case err != nil:
			return tool.Result{}, err
		case len(snap.Interrupts) > 0:
			pending := map[string]agentkit.ApprovalRequest{}
			for id, req := range agentkit.Requests(&agentkit.Result{Interrupts: snap.Interrupts}) {
				pending[id] = req
			}
			answers, err := kernel.InterruptAs[map[string]json.RawMessage](ctx, agentkit.ApprovalRequest{Tool: "task", Agent: sub.Name(), Nested: pending})
			if err != nil {
				return tool.Result{}, err
			}
			fwd := map[string]any{}
			for id, v := range answers {
				if _, ok := pending[id]; ok {
					fwd[id] = v
				}
			}
			if len(fwd) == 0 {
				continue // an answer replayed from an earlier pause: ask the next one
			}
			if err := drive(kernel.ResumeEach(fwd)); err != nil {
				return tool.Result{}, err
			}
		case len(snap.Next) > 0:
			if err := drive(agentkit.Continue()); err != nil {
				return tool.Result{}, err
			}
		default:
			res := &agentkit.Result{Messages: agentkit.Messages.Get(snap.State)}
			text := res.Text()
			if len(in.ResponseSchema) > 0 {
				out, verr := checkAnswer(text, in.ResponseSchema)
				if verr != nil {
					// sends back so far: the user turns after the first
					if tries := countUserTurns(res.Messages) - 1; tries < maxSchemaRetries {
						if err := drive(agentkit.Prompt("Your answer does not match the response schema: " + verr.Error() + ". Reply with only the corrected JSON object.")); err != nil {
							return tool.Result{}, err
						}
						continue
					}
					agentkit.SubagentLifecycle(ctx, sub.Name(), c.CallID, true, text)
					return tool.TextResult("the sub-agent's answer does not match the response schema: "+verr.Error()+"\n"+text, true), nil
				}
				text = out
			}
			agentkit.SubagentLifecycle(ctx, sub.Name(), c.CallID, true, text)
			return tool.TextResult(text, false), nil
		}
	}
}

func countUserTurns(msgs []schema.Message) int {
	n := 0
	for _, m := range msgs {
		if m.Role == schema.RoleUser && slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type == schema.BlockText }) {
			n++
		}
	}
	return n
}

func (s *subAgents) names() []string {
	var out []string
	for n := range s.agents {
		out = append(out, n)
	}
	for n := range s.funcs {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// --- summarization ---------------------------------------------------------

// SummarizationConfig tunes the default stack's summarization (see
// prebuilt.Summarization: request-only, 85% of the context window, the
// fold kept in the "summarization" channel).
type SummarizationConfig = prebuilt.SummarizationConfig

// --- skills ----------------------------------------------------------------

type skillsMW struct {
	dirs []string
	b    Backend
	host *skills.Catalog // dirs found on the local disk

	mu    sync.Mutex
	cache map[string]skillsCache // per caller and dir
}

// skillsCache is a backend dir's catalog and the listing it was read from.
type skillsCache struct {
	stamp string
	cat   *skills.Catalog
}

// Skills offers SKILL.md skills (Deep Agents' skills): each dir holds
// <name>/SKILL.md. A dir that exists on the local disk is read from it,
// any other from the agent's backend (e.g. /skills/ in a StoreBackend),
// so skills can live with the agent's files. Names and descriptions are
// in the prompt; the skill tool loads the full instructions.
func Skills(b Backend, dirs ...string) agentkit.Middleware {
	var local []string
	for _, d := range dirs {
		if fi, err := os.Stat(d); err == nil && fi.IsDir() {
			local = append(local, d)
		}
	}
	return &skillsMW{dirs: dirs, b: b, host: skills.Load(local...)}
}

func (*skillsMW) Name() string { return NameSkills }

// catalog merges the local skills with the backend ones under the other
// dirs (read on every call: the agent may write skills).
func (s *skillsMW) catalog(ctx context.Context) *skills.Catalog {
	cats := []*skills.Catalog{s.host}
	if s.b == nil {
		return s.host
	}
	for _, d := range s.dirs {
		if fi, err := os.Stat(d); err == nil && fi.IsDir() {
			continue
		}
		if cat := s.backendDir(ctx, cleanPath(d)); cat != nil {
			cats = append(cats, cat)
		}
	}
	return skills.Merge(cats...)
}

// backendDir loads the skills under dir from the backend. The SKILL.md
// files are read again only when the listing changed (paths, sizes,
// modification times), so a model call costs one listing, not a read per
// skill.
func (s *skillsMW) backendDir(ctx context.Context, dir string) *skills.Catalog {
	files, err := s.b.List(ctx, dir, true)
	if err != nil {
		return nil
	}
	files = slices.DeleteFunc(files, func(f FileInfo) bool { return !strings.HasSuffix(f.Path, "/SKILL.md") })
	var stamp strings.Builder
	cacheable := true
	for _, f := range files {
		cacheable = cacheable && !f.ModTime.IsZero()
		fmt.Fprintf(&stamp, "%s\x00%d\x00%d\n", f.Path, f.Size, f.ModTime.UnixNano())
	}
	key := dir
	if rt := agentkit.RuntimeOf(ctx); rt != nil {
		key = rt.Agent + "\x00" + rt.Thread + "\x00" + dir
	}
	s.mu.Lock()
	c, ok := s.cache[key]
	s.mu.Unlock()
	if ok && cacheable && c.stamp == stamp.String() {
		return c.cat
	}
	mfs := fstest.MapFS{}
	for _, f := range files {
		if data, err := s.b.Read(ctx, f.Path); err == nil {
			mfs[strings.TrimPrefix(f.Path, strings.TrimSuffix(dir, "/")+"/")] = &fstest.MapFile{Data: data}
		}
	}
	cat := skills.LoadFS(mfs)
	if cacheable {
		s.mu.Lock()
		if s.cache == nil || len(s.cache) > 1024 {
			s.cache = map[string]skillsCache{}
		}
		s.cache[key] = skillsCache{stamp: stamp.String(), cat: cat}
		s.mu.Unlock()
	}
	return cat
}

func (s *skillsMW) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	cat := s.catalog(agentkit.StateContext(ctx, r.State))
	if len(cat.Skills) == 0 {
		return next(ctx, r)
	}
	var b strings.Builder
	b.WriteString("## Skills\nLoad a skill with the `skill` tool before doing work it covers:")
	for _, sk := range cat.Skills {
		fmt.Fprintf(&b, "\n- %s: %s", sk.Name, sk.Description)
	}
	cp := *r
	cp.System = strings.TrimSpace(cp.System + "\n\n" + b.String())
	return next(ctx, &cp)
}

type skillIn struct {
	Name string `json:"name" desc:"skill name"`
}

func (s *skillsMW) Tools() []tool.Tool {
	return []tool.Tool{tool.Typed(tool.Spec{Name: "skill", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Load a skill's full instructions."}, func(ctx context.Context, _ tool.Call, in skillIn) (tool.Result, error) {
		sk, ok := s.catalog(ctx).Get(in.Name)
		if !ok {
			return tool.TextResult("unknown skill "+in.Name, true), nil
		}
		var data []byte
		var err error
		if sk.FS != nil {
			data, err = fs.ReadFile(sk.FS, strings.TrimPrefix(path.Join(sk.Dir, "SKILL.md"), "/"))
		} else {
			data, err = os.ReadFile(filepath.Join(sk.Dir, "SKILL.md"))
		}
		if err != nil {
			return tool.TextResult("cannot read skill: "+err.Error(), true), nil
		}
		return tool.TextResult(fmt.Sprintf("Skill %s:\n\n%s", sk.Name, data), false), nil
	})}
}

// --- memory ----------------------------------------------------------------

type memoryMW struct {
	paths []string
	b     Backend
}

// Memory injects AGENTS.md-style files into the system prompt on every
// model call (Deep Agents' MemoryMiddleware): each path is read from the
// agent's backend — so the agent can update its memory with edit_file —
// falling back to the local disk; missing files are skipped.
func Memory(b Backend, paths ...string) agentkit.Middleware { return &memoryMW{paths: paths, b: b} }

func (*memoryMW) Name() string { return NameMemory }

func (m *memoryMW) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	sctx := agentkit.StateContext(ctx, r.State)
	var b strings.Builder
	for _, p := range m.paths {
		var data []byte
		var err error = fs.ErrNotExist
		if m.b != nil {
			data, err = m.b.Read(sctx, cleanPath(p))
		}
		if err != nil {
			data, err = os.ReadFile(p)
		}
		if err != nil || len(data) == 0 {
			continue
		}
		fmt.Fprintf(&b, "<agent_memory path=%q>\n%s\n</agent_memory>\n", p, data)
	}
	if b.Len() == 0 {
		return next(ctx, r)
	}
	cp := *r
	cp.System = strings.TrimSpace(cp.System + "\n\n## Memory\n" + strings.TrimSpace(b.String()))
	return next(ctx, &cp)
}

var (
	_ agentkit.WrapToolCallHook  = todoList{}
	_ agentkit.ToolProvider      = (*subAgents)(nil)
	_ agentkit.WrapModelCallHook = (*skillsMW)(nil)
	_ agentkit.WrapModelCallHook = (*memoryMW)(nil)
)
