package deep

import (
	"cmp"
	"context"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/tool"
)

// NameInterpreter names the interpreter middleware.
const NameInterpreter = "interpreter"

// Interpreter adds a code interpreter to a deep agent (WithInterpreter) —
// Deep Agents' interpreters. Package deep/interpreter provides the
// QuickJS one; the interface keeps its runtime out of programs that do
// not use it.
type Interpreter interface {
	// Middleware builds the interpreter for one agent (main or sub-agent
	// stack), once per build.
	Middleware(env InterpreterEnv) agentkit.Middleware
}

// InterpreterEnv is what an interpreter may reach in the agent it is built
// into.
type InterpreterEnv struct {
	// Tools are the agent's tools, its file tools included: the candidates
	// for calls from code.
	Tools []tool.Tool
	// NeedsApproval reports whether a tool is under human approval
	// (WithInterruptOn).
	NeedsApproval func(tool string) bool
	// Task runs a sub-agent the way the task tool does (nil when the agent
	// has none): req.Agent names it ("" = general-purpose), Description is
	// the task, ResponseSchema optionally asks for a JSON object. c is the
	// calling tool call with an id of its own — the sub-agent's thread
	// derives from it, so a re-run with the same id continues it.
	Task func(ctx context.Context, c tool.Call, req TaskRequest) (tool.Result, error)
}

// WithInterpreter adds a code interpreter:
//
//	deep.WithInterpreter(interpreter.New(interpreter.Config{Tools: []string{"*"}}))
func WithInterpreter(in Interpreter) Option {
	return func(c *config) error { c.interp = in; return nil }
}

// interpreterMW builds the configured interpreter (nil when none).
func (c *config) interpreterMW(subs *subAgents) agentkit.Middleware {
	if c.interp == nil {
		return nil
	}
	env := InterpreterEnv{Tools: append(append([]tool.Tool(nil), c.tools...), c.filesystem().(agentkit.ToolProvider).Tools()...),
		NeedsApproval: c.needsApproval}
	if len(subs.agents)+len(subs.funcs)+len(subs.hosted) > 0 {
		env.Task = func(ctx context.Context, call tool.Call, req TaskRequest) (tool.Result, error) {
			return subs.run(ctx, call, taskIn{Description: req.Description, SubagentType: cmp.Or(req.Agent, GeneralPurpose), ResponseSchema: req.ResponseSchema})
		}
	}
	return c.interp.Middleware(env)
}
