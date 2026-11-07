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

	"github.com/threads3/framework/agentkit"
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

func (todoList) Tools() []tool.Tool { return pick(coding.ToolsWith(), "todo_write") }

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

// --- filesystem ------------------------------------------------------------

var fsTools = []string{"read_file", "write_file", "edit_file", "list_dir", "glob", "grep"}

type filesystem struct{ b Backend }

// Filesystem gives the agent file tools over b (virtual absolute paths).
func Filesystem(b Backend) agentkit.Middleware { return filesystem{b} }

func (filesystem) Name() string { return NameFilesystem }

func (f filesystem) Tools() []tool.Tool { return pick(coding.ToolsWith(f.b.mounts()...), fsTools...) }

func (filesystem) Channels() []kernel.ChannelDef { return []kernel.ChannelDef{Files} }

func (filesystem) SystemPrompt(kernel.State) string {
	return "## Files\nYou have a file system (paths start with /). Use list_dir, glob and grep to find files, read_file before editing, and edit_file/write_file to save work — keep long notes and intermediate results in files instead of the conversation."
}

// WrapToolCall pins every path to the virtual root: relative or missing
// paths resolve under "/", never the host working directory.
func (filesystem) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	if !slices.Contains(fsTools, c.Name) {
		return next(ctx, c)
	}
	var in map[string]any
	if json.Unmarshal(c.Input, &in) != nil {
		return next(ctx, c)
	}
	p, _ := in["path"].(string)
	if !strings.HasPrefix(p, "/") {
		in["path"] = "/" + strings.TrimPrefix(p, "./")
		raw, _ := json.Marshal(in)
		pinned := *c
		pinned.Input = raw
		return next(ctx, &pinned)
	}
	return next(ctx, c)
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
}

// GeneralPurpose is the name of the default sub-agent.
const GeneralPurpose = "general-purpose"

type subAgents struct {
	agents map[string]*agentkit.Agent
	descs  []string
}

type taskIn struct {
	Description  string `json:"description" desc:"the complete task for the sub-agent: it sees nothing else"`
	SubagentType string `json:"subagent_type" desc:"which sub-agent to use"`
}

func (s *subAgents) Name() string { return NameSubAgents }

func (s *subAgents) SystemPrompt(kernel.State) string {
	return "## Sub-agents\nUse `task` to hand an isolated, self-contained piece of work to a sub-agent (it starts with a fresh context and returns one report). Run independent tasks in parallel by calling `task` several times in one turn. Available:\n" + strings.Join(s.descs, "\n")
}

func (s *subAgents) Tools() []tool.Tool {
	return []tool.Tool{tool.Typed(tool.Spec{Name: "task", Version: "1", Effect: tool.EffectExternalWrite, Idempotent: true, // a re-run continues the same child thread
		Description: "Delegate a task to a sub-agent and get its final report."}, s.run)}
}

// run drives the child thread <thread>/task/<call>: a re-run (crash,
// resume) continues the same child instead of starting over, and the
// child's approval pauses surface as this call's interrupt.
func (s *subAgents) run(ctx context.Context, c tool.Call, in taskIn) (tool.Result, error) {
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
			agentkit.Forward(ctx, sub.Name(), ev)
		}
		return nil
	}
	for {
		snap, err := sub.State(ctx, thread)
		switch {
		case errors.Is(err, kernel.ErrNoThread):
			if err := drive(agentkit.Prompt(in.Description)); err != nil {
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
			return tool.TextResult(res.Text(), false), nil
		}
	}
}

func (s *subAgents) names() []string {
	var out []string
	for n := range s.agents {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// --- summarization ---------------------------------------------------------

// SummarizationConfig tunes Summarization.
type SummarizationConfig struct {
	// TriggerTokens starts a summary when the estimated history exceeds it
	// (default: 80% of the model's MaxContext, else 100k).
	TriggerTokens int
	// KeepMessages are kept verbatim (default 20).
	KeepMessages int
}

type summarization struct {
	m   model.Model
	cfg SummarizationConfig
}

// Summarization folds old history into a summary message before a model
// call once it grows too long (durably: the fold is a checkpointed write).
func Summarization(m model.Model, cfg SummarizationConfig) agentkit.Middleware {
	if cfg.TriggerTokens <= 0 {
		cfg.TriggerTokens = 100_000
		if mc := m.Capabilities().MaxContext; mc > 0 {
			cfg.TriggerTokens = mc * 8 / 10
		}
	}
	if cfg.KeepMessages <= 0 {
		cfg.KeepMessages = 20
	}
	return summarization{m, cfg}
}

func (summarization) Name() string { return NameSummarization }

func estimateTokens(msgs []schema.Message) int {
	raw, _ := json.Marshal(msgs)
	return len(raw) / 4
}

func (s summarization) BeforeModel(ctx context.Context, c *agentkit.Context) error {
	msgs := c.Messages()
	if estimateTokens(msgs) < s.cfg.TriggerTokens || len(msgs) <= s.cfg.KeepMessages {
		return nil
	}
	cut := len(msgs) - s.cfg.KeepMessages
	// keep tool calls with their results: start the tail at a plain user turn
	for cut > 0 && !(msgs[cut].Role == schema.RoleUser && !slices.ContainsFunc(msgs[cut].Content, func(b schema.Block) bool { return b.Type == schema.BlockToolResult })) {
		cut--
	}
	if cut == 0 {
		return nil
	}
	transcript, _ := json.Marshal(msgs[:cut])
	st, err := s.m.Stream(ctx, &model.Request{
		System:   "Summarize the conversation so far for yourself: goals, decisions, facts learned, files touched, open questions and next steps. Be complete but concise.",
		Messages: []schema.Message{agentkit.UserText(string(transcript))}})
	if err != nil {
		return err
	}
	reply, err := model.Collect(st, nil)
	if err != nil {
		return err
	}
	summary := agentkit.UserText("[Summary of the earlier conversation]\n" + agentkit.TextOf(*reply))
	c.Write(agentkit.Messages.Set(append([]schema.Message{{ID: agentkit.RemoveAll}, summary}, msgs[cut:]...)))
	return nil
}

// --- skills ----------------------------------------------------------------

type skillsMW struct{ cat *skills.Catalog }

// Skills offers SKILL.md skills from dirs: names and descriptions in the
// prompt, full instructions on demand through the `skill` tool.
func Skills(dirs ...string) agentkit.Middleware { return skillsMW{skills.Load(dirs...)} }

func (skillsMW) Name() string { return NameSkills }

func (s skillsMW) SystemPrompt(kernel.State) string {
	if len(s.cat.Skills) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Skills\nLoad a skill with the `skill` tool before doing work it covers:")
	for _, sk := range s.cat.Skills {
		fmt.Fprintf(&b, "\n- %s: %s", sk.Name, sk.Description)
	}
	return b.String()
}

type skillIn struct {
	Name string `json:"name" desc:"skill name"`
}

func (s skillsMW) Tools() []tool.Tool {
	return []tool.Tool{tool.Typed(tool.Spec{Name: "skill", Version: "1", Effect: tool.EffectReadOnly,
		Description: "Load a skill's full instructions."}, func(_ context.Context, _ tool.Call, in skillIn) (tool.Result, error) {
		sk, ok := s.cat.Get(in.Name)
		if !ok {
			return tool.TextResult("unknown skill "+in.Name, true), nil
		}
		var data []byte
		var err error
		if sk.FS != nil {
			data, err = readFS(sk)
		} else {
			data, err = os.ReadFile(filepath.Join(sk.Dir, "SKILL.md"))
		}
		if err != nil {
			return tool.TextResult("cannot read skill: "+err.Error(), true), nil
		}
		return tool.TextResult(fmt.Sprintf("Skill %s (files in %s):\n\n%s", sk.Name, sk.Dir, data), false), nil
	})}
}

func readFS(sk skills.Skill) ([]byte, error) {
	return fs.ReadFile(sk.FS, strings.TrimPrefix(path.Join(sk.Dir, "SKILL.md"), "/"))
}

// --- memory ----------------------------------------------------------------

type memoryMW struct{ paths []string }

// Memory injects AGENTS.md-style files into the system prompt on every
// model call (missing files are skipped), so edits take effect at once.
func Memory(paths ...string) agentkit.Middleware { return memoryMW{paths} }

func (memoryMW) Name() string { return NameMemory }

func (m memoryMW) SystemPrompt(kernel.State) string {
	var b strings.Builder
	for _, p := range m.paths {
		data, err := os.ReadFile(p)
		if err != nil || len(data) == 0 {
			continue
		}
		fmt.Fprintf(&b, "<agent_memory path=%q>\n%s\n</agent_memory>\n", p, data)
	}
	if b.Len() == 0 {
		return ""
	}
	return "## Memory\n" + b.String()
}

var (
	_ agentkit.WrapToolCallHook = todoList{}
	_ agentkit.WrapToolCallHook = filesystem{}
	_ agentkit.BeforeModelHook  = summarization{}
	_ agentkit.ToolProvider     = (*subAgents)(nil)
	_ agentkit.PromptProvider   = skillsMW{}
	_ agentkit.PromptProvider   = memoryMW{}
)
