package deep

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"slices"
	"strings"
	"sync"
	"testing/fstest"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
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
var Todos = agent.NewState[[]coding.TodoItem]("deep.todos")

// --- todo list -------------------------------------------------------------

type todoList struct{}

// TodoList gives the agent a todo_write planning tool; the plan is kept
// in the Todos channel.
func TodoList() agent.Middleware { return todoList{} }

func (todoList) Name() string { return NameTodoList }

func (todoList) Tools() []tool.Tool { return pick(coding.ShellTools(), "todo_write") }

// SystemPrompt is the planning guidance. The plan itself is not in it
// while the model can see it in the conversation (its last successful
// todo_write call): a system prompt that changed with every plan update
// would invalidate the provider's prompt cache for the whole thread. Only
// once that call is out of the model's view (folded into a summary,
// compacted away) is the plan listed here, until the next todo_write.
func (todoList) Prompt(pc agent.PromptContext) string {
	p := "## Planning\nFor tasks with several steps, keep a plan with `todo_write` (mark one item in_progress, complete items as you go). Skip it for simple requests."
	todos, found, err := Todos.Get(pc.Entries)
	if err != nil || !found || len(todos) == 0 || planVisible(pc.View.Messages) {
		return p
	}
	var b strings.Builder
	for _, t := range todos {
		fmt.Fprintf(&b, "\n- [%s] %s", t.Status, t.Content)
	}
	return p + "\nCurrent plan (your earlier todo_write call is no longer in the conversation):" + b.String()
}

// planVisible reports whether the model-visible messages still show a
// successful todo_write call (the newest one wrote the current plan).
func planVisible(msgs []schema.Message) bool {
	failed := map[string]bool{} // tool results seen so far (scanning back): call id → is error
	for i := len(msgs) - 1; i >= 0; i-- {
		for _, b := range msgs[i].Content {
			switch {
			case b.Type == schema.BlockToolResult:
				failed[b.ToolCallID] = b.IsError
			case b.Type == schema.BlockToolUse && b.ToolName == "todo_write":
				if isErr, answered := failed[b.ToolCallID]; answered && !isErr {
					return true
				}
			}
		}
	}
	return false
}

func (todoList) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		out, err := next(c, call)
		if err == nil && !out.Result.IsError && call.Name == "todo_write" {
			var in struct {
				Todos []coding.TodoItem `json:"todos"`
			}
			if json.Unmarshal(call.Input, &in) == nil {
				if e, err := Todos.Entry(in.Todos); err == nil {
					out.Entries = append(out.Entries, e)
				}
			}
		}
		return out, err
	}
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
	Middleware []agent.Middleware
	// Permissions replace the main agent's file permission rules for this
	// sub-agent (nil = inherit); InterruptOn replaces its approval rules
	// (nil = inherit, empty map = none).
	Permissions []Permission
	InterruptOn map[string]InterruptConfig
	// ResponseSchema is the specialist's host-owned structured report contract
	// for synchronous task delegation. When set, every task call to this
	// sub-agent is answered as one JSON object matching the schema, even if
	// the parent model omitted response_schema in its task input. Unlike a per-call schema, this registration is part of the
	// sub-agent definition and therefore cannot be weakened or replaced by model
	// text. The child prompt still receives the schema, and the existing retry
	// loop asks the child to correct malformed answers before the parent sees
	// the canonical JSON report. Keep the schema small: it is repeated in the
	// child prompt for each delegation.
	ResponseSchema json.RawMessage
	// ReadOnly restricts a declarative sub-agent's effects on the workspace,
	// processes and external systems. File tools are intersected with
	// ls/read_file/glob/grep, explicitly supplied tools whose declared effect is
	// not read-only are removed, filesystem writes are denied as defense in
	// depth, and a final middleware rejects any remaining non-read-only tool
	// call without an approval path. Framework bookkeeping artifacts (large
	// results, compaction archives and blobs) are routed to thread state rather
	// than written into the workspace. Recursive task delegation is denied because
	// the dynamically selected child could be writable. Internal planning and
	// context tools may still update the sub-agent's own durable thread state;
	// every agent run does. ReadOnly applies only to declarative sub-agents:
	// ready-made Agent and Run sub-agents own their execution stack, so the
	// framework cannot honestly enforce this contract inside them.
	ReadOnly bool
	// Agent is a ready-made sub-agent (an agentkit or deep agent with its
	// own stack, Deep Agents' CompiledSubAgent); Model, Tools and
	// Middleware are then ignored. Middleware inherited by the whole deep
	// agent (WithSubAgentMiddleware) is merged into a derived copy. It must
	// use a durable checkpointer for its threads to survive restarts.
	Agent *agent.Agent
	// Run is a sub-agent as a function — a kernel graph, a workflow, a
	// remote call — given the task's thread id and prompt, returning the
	// report. It runs once per task call (a memoized durable step).
	Run func(ctx context.Context, thread, prompt string) (string, error)

	// hosted: only the SubAgentRunner runs it (a host-resolved sub-agent)
	hosted bool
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
	runner  SubAgentRunner
	hosted  map[string]bool // run by the runner only
	agents  map[string]*agent.Agent
	funcs   map[string]func(ctx context.Context, thread, prompt string) (string, error)
	schemas map[string]json.RawMessage
	descs   []string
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
		if rt := agent.RuntimeOf(ctx); rt != nil {
			if fc := forkedContext(rt.View.Messages); fc != "" {
				b.WriteString(fc + "\n\n")
			}
		}
	}
	b.WriteString(in.Description)
	if len(in.ResponseSchema) > 0 {
		fmt.Fprintf(&b, "\n\nAnswer with only a JSON object (no prose, no code fence) matching this JSON Schema:\n%s", in.ResponseSchema)
	}
	return b.String()
}

func (s *subAgents) Name() string { return NameSubAgents }

func (s *subAgents) Prompt(agent.PromptContext) string {
	return "## Sub-agents\nUse `task` to hand an isolated, self-contained piece of work to a sub-agent (it starts with a fresh context — or with this conversation when you set fork — and returns one report; set response_schema for a JSON answer). Run independent tasks in parallel by calling `task` several times in one turn. Available:\n" + strings.Join(s.descs, "\n")
}

func (s *subAgents) Tools() []tool.Tool {
	// read-only: the sub-agent's own calls are gated where they run, and
	// independent tasks in one reply run together; no timeout: the
	// sub-agent's budget bounds the wait
	return []tool.Tool{tool.Typed(tool.Spec{Name: "task", Version: "1", Effect: tool.EffectReadOnly, Idempotent: true, // a re-run continues the same child thread
		Timeout: tool.NoTimeout, PreserveSecretTemplates: true, Description: "Delegate a task to a sub-agent and get its final report."}, s.run)}
}

// run drives the child thread <thread>/task/<call>: a re-run (crash,
// resume) continues the same child instead of starting over, and the
// child's approval pauses surface as this call's interrupt.
func (s *subAgents) run(ctx context.Context, c tool.Call, in taskIn) (tool.Result, error) {
	// A registered report contract is authoritative over model-produced input.
	// This is deliberately not a merge or override operation: letting the parent
	// choose a weaker schema would make the host's declared specialist contract
	// unenforceable, while copying a large schema into model-generated JSON also
	// needlessly increases truncation and invalid-tool-call risk.
	if registered := s.schemas[in.SubagentType]; len(registered) > 0 {
		in.ResponseSchema = append(json.RawMessage(nil), registered...)
	}
	if s.runner != nil {
		prompt := taskPrompt(ctx, taskIn{Description: in.Description, Fork: in.Fork}) // the host enforces the schema
		if res, ok := s.runner(ctx, c, TaskRequest{Agent: in.SubagentType, Prompt: prompt, Description: in.Description, ResponseSchema: in.ResponseSchema}); ok {
			return res, nil
		}
	}
	thread := c.TaskID + "/task/" + c.CallID
	if fn := s.funcs[in.SubagentType]; fn != nil {
		SubagentLifecycle(ctx, in.SubagentType, c.CallID, false, in.Description)
		out, err := fn(ctx, thread, taskPrompt(ctx, in))
		if err != nil {
			return tool.TextResult("sub-agent "+in.SubagentType+" failed: "+err.Error(), true), nil
		}
		if len(in.ResponseSchema) > 0 {
			// Function sub-agents have no model turn to which the framework can
			// send a schema-correction follow-up. Their report is therefore either
			// valid canonical JSON or an explicit tool error; silently returning an
			// unvalidated object would make the registered contract advisory only.
			validated, verr := agent.JSONAnswer(out, in.ResponseSchema)
			if verr != nil {
				SubagentLifecycle(ctx, in.SubagentType, c.CallID, true, out)
				return tool.TextResult("the sub-agent's answer does not match the response schema: "+verr.Error()+"\n"+out, true), nil
			}
			out = string(validated)
		}
		SubagentLifecycle(ctx, in.SubagentType, c.CallID, true, out)
		return tool.TextResult(out, false), nil
	}
	sub := s.agents[in.SubagentType]
	if sub == nil {
		return tool.TextResult(fmt.Sprintf("unknown subagent_type %q; available: %s", in.SubagentType, strings.Join(s.names(), ", ")), true), nil
	}
	dc, ok := durable.FromContext(ctx)
	if !ok {
		return tool.Result{}, errors.New("deep: task outside durable execution")
	}

	drive := func(stream iter.Seq2[agent.Event, error]) (*agent.Result, error) {
		var res *agent.Result
		for ev, err := range stream {
			if err != nil {
				return nil, err
			}
			if ev.Kind == agent.EventResult {
				res = ev.Result
				continue
			}
			agent.ForwardTask(ctx, in.SubagentType, c.CallID, ev)
		}
		if res == nil {
			return nil, errors.New("deep: sub-agent stream ended without a result")
		}
		return res, nil
	}

	started := false
	// usageScanned is the prefix of the child's append-only branch already copied
	// into this task outcome. Response-schema retries can reach the terminal
	// scan more than once inside one tool execution; copying the whole branch
	// again would double-charge the earlier attempts, so each scan contributes
	// only the entries appended since the previous successful copy.
	usageScanned := 0
	rollupUsage := func(entries []log.Entry) error {
		if usageScanned > len(entries) {
			usageScanned = 0
		}
		if err := writeSubagentUsage(ctx, thread, entries[usageScanned:]); err != nil {
			return err
		}
		usageScanned = len(entries)
		return nil
	}
	for {
		entries, err := sub.Entries(ctx, thread)
		exists := err == nil && len(entries) > 0
		if err != nil && !errors.Is(err, log.ErrNotFound) {
			return tool.Result{}, err
		}
		_, nested, err := childWaits(entries)
		if err != nil {
			return tool.Result{}, err
		}
		var res *agent.Result
		switch {
		case !exists:
			SubagentLifecycle(ctx, in.SubagentType, c.CallID, false, in.Description)
			res, err = drive(sub.Stream(ctx, thread, agent.Input{Messages: []schema.Message{UserText(taskPrompt(ctx, in))}}))
			started = true
		case len(nested) > 0:
			ids := make([]string, 0, len(nested))
			for id := range nested {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			sum := sha256.Sum256([]byte(strings.Join(ids, "\x00")))
			key := "deep/task-approval/" + c.CallID + "/" + hex.EncodeToString(sum[:8])
			answers, aerr := durable.Await[map[string]json.RawMessage](dc, key, ApprovalRequest{Tool: "task", Agent: in.SubagentType, Nested: nested})
			if aerr != nil {
				return tool.Result{}, aerr
			}
			fwd := map[string]any{}
			for id, v := range answers {
				if _, ok := nested[id]; ok {
					fwd[id] = v
				}
			}
			if len(fwd) == 0 {
				continue
			}
			if _, err := drive(sub.ResumeStream(ctx, thread, fwd)); err != nil {
				return tool.Result{}, err
			}
			continue
		default:
			// An empty input continues an unfinished child. When the child is
			// merely waiting for its next input it cannot start another model
			// turn, but the replayed Result still reloads structured output
			// committed in its durable thread; that output is essential after a
			// schema-correction round or a parent-process restart.
			res, err = drive(sub.Stream(ctx, thread, agent.Input{}))
		}
		if err != nil {
			return tool.Result{}, err
		}
		if res == nil {
			continue
		}
		entries, err = sub.Entries(ctx, thread)
		if err != nil {
			return tool.Result{}, err
		}
		_, nested, err = childWaits(entries)
		if err != nil {
			return tool.Result{}, err
		}
		if len(nested) > 0 {
			continue
		}
		if !started && !exists {
			continue
		}
		if res.Status == agent.StatusOutcomeUnknown {
			if err := rollupUsage(entries); err != nil {
				return tool.Result{}, err
			}
			var keys []string
			for _, p := range res.Pending {
				keys = append(keys, p.Key)
			}
			return tool.TextResult(fmt.Sprintf("sub-agent %s on thread %s stopped with an outcome-unknown side effect; reconcile keys %s before using its result", in.SubagentType, thread, strings.Join(keys, ", ")), true), nil
		}
		msgs, entries, err := childMessages(ctx, sub, thread)
		if err != nil {
			return tool.Result{}, err
		}
		if err := rollupUsage(entries); err != nil {
			return tool.Result{}, err
		}
		text := lastAssistantText(msgs)
		if len(in.ResponseSchema) > 0 {
			if len(res.Output) > 0 {
				// A ready-made child agent can use the structured-output tool
				// instead of answering with assistant text. In that execution
				// shape the final assistant message is the tool-call turn itself,
				// so text alone is empty even though the run recorded a
				// structured report. The validation below still canonicalizes the
				// report, so use durable output only when this delegation actually
				// requested a machine-readable schema; otherwise a child's internal
				// output mechanism must not replace its ordinary written report.
				text = string(res.Output)
			}
			out, verr := agent.JSONAnswer(text, in.ResponseSchema)
			if verr != nil {
				if tries := countUserTurns(msgs) - 1; tries < maxSchemaRetries {
					input := agent.Input{Messages: []schema.Message{UserText("Your answer does not match the response schema: " + verr.Error() + ". Reply with only the corrected JSON object.")}}
					if _, err := drive(sub.Stream(ctx, thread, input)); err != nil {
						return tool.Result{}, err
					}
					continue
				}
				SubagentLifecycle(ctx, in.SubagentType, c.CallID, true, text)
				return tool.TextResult("the sub-agent's answer does not match the response schema: "+verr.Error()+"\n"+text, true), nil
			}
			text = string(out)
		}
		SubagentLifecycle(ctx, in.SubagentType, c.CallID, true, text)
		return tool.TextResult(text, false), nil
	}
}

// childWaits inspects a child branch for unanswered input and approval awaits.
func childWaits(entries []log.Entry) (input bool, approvals map[string]ApprovalRequest, err error) {
	answered := map[string]bool{}
	pending := map[string]log.AwaitData{}
	for _, e := range entries {
		switch {
		case log.Await.Is(e):
			a, derr := log.Await.Decode(e)
			if derr != nil {
				return false, nil, derr
			}
			pending[a.Key] = a
		case log.Resume.Is(e):
			r, derr := log.Resume.Decode(e)
			if derr != nil {
				return false, nil, derr
			}
			answered[r.Key] = true
		}
	}
	approvals = map[string]ApprovalRequest{}
	for key, a := range pending {
		if answered[key] {
			continue
		}
		if strings.HasPrefix(key, "agent/input/") {
			input = true
			continue
		}
		if strings.HasPrefix(key, "agent/turn-limit/") {
			continue
		}
		var req ApprovalRequest
		if json.Unmarshal(a.Prompt, &req) == nil && req.Tool != "" {
			approvals[key] = req
		}
	}
	return input, approvals, nil
}

func childMessages(ctx context.Context, sub *agent.Agent, thread string) ([]schema.Message, []log.Entry, error) {
	entries, err := sub.Entries(ctx, thread)
	if err != nil {
		return nil, nil, err
	}
	view, err := log.BuildView(entries)
	if err != nil {
		return nil, nil, err
	}
	return view.Messages, entries, nil
}

func lastAssistantText(msgs []schema.Message) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleAssistant {
			return schema.Text(msgs[i].Content)
		}
	}
	return ""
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
	for n := range s.hosted {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// --- skills ----------------------------------------------------------------

type skillsMW struct {
	dirs []string
	b    Backend
	host *skills.Catalog // dirs found on the local disk
	cfg  SkillsConfig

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
func Skills(b Backend, dirs ...string) agent.Middleware {
	return SkillsWith(SkillsConfig{Backend: b, Dirs: dirs})
}

// SkillsConfig configures SkillsWith.
type SkillsConfig struct {
	Backend Backend
	Dirs    []string
	// Tools are skill tools (Deep Agents' SkillsMiddleware tools): a tool
	// a skill names in include_tools (metadata.include_tools in the
	// frontmatter; names or globs) is offered only once the agent has
	// read that skill in the conversation it sends — before, and after a
	// summary folded the read away, a call to it is refused. Tools no
	// skill names are always offered.
	Tools []tool.Tool
	// Resolve maps an include_tools name of a read skill to tools at run
	// time (generated MCP names, per-user tools); called per model call
	// and per tool call, keep it fast.
	Resolve func(name string, rt *agent.Runtime) []tool.Tool
	// Catalog is a host's skill catalog (the engine's, live and per
	// definition), merged with the dirs' skills.
	Catalog func(ctx context.Context) *skills.Catalog
	// GateOffered gates every offered tool a skill names in
	// include_tools (not only Tools): withheld until the skill is read.
	GateOffered bool
}

// SkillsWith is Skills with skill tools.
func SkillsWith(cfg SkillsConfig) agent.Middleware {
	var local []string
	for _, d := range cfg.Dirs {
		if fi, err := os.Stat(d); err == nil && fi.IsDir() {
			local = append(local, d)
		}
	}
	return &skillsMW{dirs: cfg.Dirs, b: cfg.Backend, host: skills.Load(local...), cfg: cfg}
}

// PinnedSkills holds the skills an application pinned for the thread
// (Deep Agents' pinned_skills): their full instructions are in every
// model call's system prompt and they count as read (their skill tools
// are offered) until the next write replaces the list — an empty list
// unpins. Unknown names are skipped.
var PinnedSkills = agent.NewState[[]string]("deep.pinned_skills")

// PromptWithSkills is new user input that pins skills (none = unpin),
// e.g. the names an app found as "/skill-name" in the message.
func PromptWithSkills(text string, names ...string) agent.Input {
	in := Prompt(text)
	if e, err := PinnedSkills.Entry(append([]string(nil), names...)); err == nil {
		in.Entries = append(in.Entries, e)
	}
	return in
}

// usable are the skills read in msgs plus the pinned ones.
func usable(msgs []schema.Message, entries []log.Entry) map[string]bool {
	out := skills.Loaded(msgs)
	if pinned, ok, err := PinnedSkills.Get(entries); err == nil && ok {
		for _, n := range pinned {
			out[n] = true
		}
	}
	return out
}

// skillTools are the skill tools usable with loaded: the gated tools
// (cfg.Tools claimed by a skill) disclosed, the resolved ones.
func (s *skillsMW) skillTools(cat *skills.Catalog, loaded map[string]bool, rt *agent.Runtime, offered ...string) (hidden map[string]bool, extra []tool.Tool) {
	hidden = map[string]bool{}
	names := offered
	if !s.cfg.GateOffered {
		names = nil
	}
	for _, t := range s.cfg.Tools {
		names = append(names, t.Spec().Name)
	}
	for _, n := range names {
		if gated, disclosed := cat.ResolveDisclosed(n, loaded); gated && !disclosed {
			hidden[n] = true
		}
	}
	if s.cfg.Resolve == nil {
		return hidden, nil
	}
	seen := map[string]bool{}
	for _, sk := range cat.Skills {
		if !loaded[sk.Name] {
			continue
		}
		for _, n := range sk.IncludeTools {
			for _, t := range s.cfg.Resolve(n, rt) {
				if name := t.Spec().Name; !seen[name] {
					seen[name] = true
					extra = append(extra, t)
				}
			}
		}
	}
	return hidden, extra
}

// WrapTool refuses gated skill tools whose skill was not read and
// deterministically resolves dynamically disclosed tools.
func (s *skillsMW) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(dc durable.Ctx, c *agent.ToolCall) (agent.ToolOutcome, error) {
		if len(s.cfg.Tools) == 0 && s.cfg.Resolve == nil && !s.cfg.GateOffered {
			return next(dc, c)
		}
		rt := agent.RuntimeOf(dc)
		var entries []log.Entry
		var msgs []schema.Message
		if rt != nil {
			entries, msgs = rt.Entries, rt.View.Messages
		}
		cat := s.catalog(dc)
		hidden, extra := s.skillTools(cat, usable(msgs, entries), rt, c.Name)
		if hidden[c.Name] {
			return agent.ToolOutcome{Result: tool.TextResult(fmt.Sprintf("unknown tool %q: read the skill that provides it first", c.Name), true)}, nil
		}
		if c.Tool == nil {
			if i := slices.IndexFunc(extra, func(t tool.Tool) bool { return t.Spec().Name == c.Name }); i >= 0 {
				cp := *c
				cp.Tool = extra[i]
				return next(dc, &cp)
			}
		}
		return next(dc, c)
	}
}

func (*skillsMW) Name() string { return NameSkills }

// catalog merges the local skills with the backend ones under the other
// dirs (read on every call: the agent may write skills).
func (s *skillsMW) catalog(ctx context.Context) *skills.Catalog {
	var cats []*skills.Catalog
	if s.cfg.Catalog != nil {
		cats = append(cats, s.cfg.Catalog(ctx))
	}
	cats = append(cats, s.host)
	if s.b == nil {
		return skills.Merge(cats...)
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
	if rt := agent.RuntimeOf(ctx); rt != nil {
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

func (s *skillsMW) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, r *agent.ModelRequest) (*agent.ModelResponse, error) {
		cat := s.catalog(ctx)
		if len(cat.Skills) == 0 {
			return next(ctx, r)
		}
		rt := agent.RuntimeOf(ctx)
		var entries []log.Entry
		if rt != nil {
			entries = rt.Entries
		}
		var b strings.Builder
		b.WriteString(skills.Prompt(cat))
		if pinned, ok, err := PinnedSkills.Get(entries); err == nil && ok {
			for _, n := range pinned {
				if sk, ok := cat.Get(n); ok {
					if data, err := sk.Body(); err == nil {
						fmt.Fprintf(&b, "\n\n## Pinned skill: %s\n%s", sk.Name, data)
					}
				}
			}
		}
		cp := *r
		cp.System = strings.TrimSpace(cp.System + "\n\n" + b.String())
		if len(s.cfg.Tools) > 0 || s.cfg.Resolve != nil || s.cfg.GateOffered {
			offered := make([]string, 0, len(r.Tools))
			for _, t := range r.Tools {
				offered = append(offered, t.Name)
			}
			hidden, extra := s.skillTools(cat, usable(r.Messages, entries), rt, offered...)
			cp.Tools = slices.DeleteFunc(slices.Clone(r.Tools), func(t model.ToolDef) bool { return hidden[t.Name] })
			for _, t := range extra {
				sp := t.Spec()
				if !slices.ContainsFunc(cp.Tools, func(o model.ToolDef) bool { return o.Name == sp.Name }) {
					cp.Tools = append(cp.Tools, model.ToolDef{Name: sp.Name, Description: sp.Description, InputSchema: append(json.RawMessage(nil), sp.InputSchema...)})
				}
			}
		}
		return next(ctx, &cp)
	}
}

// Tools are the skill tool (skills.Tool over this middleware's catalog)
// and the configured skill tools.
func (s *skillsMW) Tools() []tool.Tool {
	return append([]tool.Tool{skills.Tool(func(ctx context.Context, _ tool.Call) *skills.Catalog { return s.catalog(ctx) })}, s.cfg.Tools...)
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
func Memory(b Backend, paths ...string) agent.Middleware { return &memoryMW{paths: paths, b: b} }

func (*memoryMW) Name() string { return NameMemory }

func (m *memoryMW) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, r *agent.ModelRequest) (*agent.ModelResponse, error) {
		sctx := ctx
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
}
