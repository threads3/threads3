package govern

import (
	"context"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
)

// BuildAgentkit builds the config's built-in entries as agentkit
// middleware (design 23 R2: agentkit middleware becomes the only
// interface), restricted to env.Permissions when set. Order: input fast
// paths and budgets, context shaping, tool guards, then the reply guards
// (rubric outermost, so it grades the redacted and masked reply).
// Custom and external entries are not built here yet (they still target
// the engine's chain, see Build).
func (c Config) BuildAgentkit(env BuildEnv) []agentkit.Middleware {
	s := c.agentStack(env)
	built, err := s.Build()
	if err != nil {
		return s.Entries()
	}
	return built
}

// agentStack is the config's agentkit middleware as a Stack (built-ins
// placed by phase and Places, then the custom entries).
func (c Config) agentStack(env BuildEnv) *agentkit.Stack {
	resolve := func(name string) model.Model {
		if env.ResolveModel == nil {
			return nil
		}
		m, err := env.ResolveModel(name)
		if err != nil {
			return nil
		}
		return m
	}
	var out []agentkit.Middleware
	if k := c.KeywordReply; k != nil && len(k.Rules) > 0 {
		var rules []prebuilt.ReplyRule
		for _, r := range k.Rules {
			rules = append(rules, prebuilt.ReplyRule{Pattern: r.Pattern, Reply: r.Reply})
		}
		out = append(out, prebuilt.KeywordReply(rules...))
	}
	if l := c.ModelLimit; l != nil && l.PerTask > 0 {
		out = append(out, prebuilt.ModelCallLimit(prebuilt.ModelCallLimitConfig{Thread: l.PerTask, Message: l.Message}))
	}
	if c.CompactTool != nil {
		out = append(out, prebuilt.CompactTool())
	}
	if s := c.ToolSelector; s != nil && env.ResolveModel != nil {
		if m := resolve(s.Model); m != nil {
			out = append(out, prebuilt.LLMToolSelector(prebuilt.ToolSelectorConfig{Model: m, Threshold: s.Threshold, Max: s.Max, Always: s.Always}))
		}
	}
	if ta := c.TruncateArgs; ta != nil {
		out = append(out, prebuilt.TruncateArgs(prebuilt.TruncateArgsConfig{Trigger: ta.Trigger, TriggerFraction: ta.TriggerFraction, Keep: ta.Keep, MaxChars: ta.MaxChars}))
	}
	if cl := c.ClearToolResults; cl != nil {
		out = append(out, prebuilt.ContextEditing(prebuilt.ContextEditingConfig{Trigger: cl.Trigger, TriggerFraction: cl.TriggerFraction,
			Keep: cl.Keep, PreviewLines: cl.PreviewLines, Exclude: cl.Exclude}))
	}
	if uc := c.UnsupportedContent; uc != nil && uc.Enabled {
		out = append(out, prebuilt.UnsupportedContent())
	}
	if l := c.ToolLimit; l != nil && (len(l.PerRun) > 0 || len(l.PerTask) > 0) {
		out = append(out, prebuilt.ToolCallLimit(prebuilt.ToolCallLimitConfig{Run: l.PerRun, Thread: l.PerTask}))
	}
	if r := c.ToolRetry; r != nil {
		backoff := r.Backoff
		if backoff <= 0 && r.BackoffMS > 0 {
			backoff = time.Duration(r.BackoffMS) * time.Millisecond
		}
		out = append(out, prebuilt.ToolRetry(prebuilt.ToolRetryConfig{MaxRetries: r.MaxRetries, Backoff: backoff, Tools: r.Tools, OnAnyError: r.OnAnyError}))
	}
	if rb := c.Rubric; rb != nil && len(rb.Criteria) > 0 {
		var gm model.Model
		if rb.Model != "" {
			gm = resolve(rb.Model)
		}
		out = append(out, prebuilt.Rubric(prebuilt.RubricConfig{Criteria: rb.Criteria, Grader: gm, MaxIterations: rb.MaxIterations}))
	}
	if r := c.ReplyCheck; r != nil && len(r.Rules) > 0 {
		var rules []prebuilt.CheckRule
		for _, x := range r.Rules {
			rules = append(rules, prebuilt.CheckRule{Pattern: x.Pattern, Must: x.Must, Feedback: x.Feedback})
		}
		out = append(out, prebuilt.ReplyCheck(rules...))
	}
	if r := c.ReplyRedact; r != nil && len(r.Rules) > 0 {
		var rules []prebuilt.RedactRule
		for _, x := range r.Rules {
			rules = append(rules, prebuilt.RedactRule{Pattern: x.Pattern, Replace: x.Replace})
		}
		out = append(out, prebuilt.ReplyRedact(rules...))
	}
	if p := c.PII; p != nil {
		custom := map[string]string{}
		for _, x := range p.Custom {
			custom[x.Name] = x.Pattern
		}
		out = append(out, prebuilt.PII(prebuilt.PIIConfig{Types: p.Types, Custom: custom, Strategy: p.Strategy, BlockMessage: p.BlockMessage,
			Input: p.Input, ToolResults: p.ToolResults, Reply: p.Reply}))
	}
	if t := c.ToolSearch; t != nil {
		out = append(out, prebuilt.ToolSearch(prebuilt.ToolSearchConfig{Threshold: t.Threshold, Always: t.Always, Max: t.Max}))
	}
	if n := c.RunNotify; n != nil && n.URL != "" && env.Notify != nil {
		url, notify := n.URL, env.Notify
		out = append(out, prebuilt.RunNotify(func(ctx context.Context, r prebuilt.RunReport) error {
			return notify(ctx, url, runtime.AgentResult{TaskID: r.Thread, RunID: r.Thread, Status: "succeeded", Result: r.Answer})
		}))
	}
	if env.Permissions != nil {
		perms := make([]agentkit.Permission, len(env.Permissions))
		for i, p := range env.Permissions {
			perms[i] = agentkit.Permission(p)
		}
		for i, mw := range out {
			out[i] = agentkit.Restrict(perms, mw)
		}
	}
	// the built-ins' phases and order constraints (middleware/placement.go),
	// moved by Places like the runtime chain
	s := agentkit.NewStack()
	for _, mw := range out {
		p := builtinPlacement[mw.Name()]
		if pl, ok := c.Places[mw.Name()]; ok {
			if pl.Phase != 0 {
				p.Phase = agentkit.Phase(pl.Phase)
			}
			if pl.After != nil {
				p.After = pl.After
			}
			if pl.Before != nil {
				p.Before = pl.Before
			}
		}
		s.AddAt(p, mw)
	}
	// registered custom middleware, granted like the built-ins
	for _, cc := range c.Custom {
		entry, ok := Lookup(cc.Name)
		if !ok {
			continue
		}
		mw, err := entry.Build(cc.Config, env)
		if err != nil || mw == nil {
			continue
		}
		if env.Permissions != nil {
			mw = agentkit.Restrict(agentPerms(env.Permissions), mw)
		}
		if cc.Place != nil {
			s.AddAt(agentkit.Placement{Phase: agentkit.Phase(cc.Place.Phase), After: cc.Place.After, Before: cc.Place.Before}, mw)
		} else {
			s.Add(mw)
		}
	}
	return s
}

func agentPerms(ps runtime.Permissions) []agentkit.Permission {
	out := make([]agentkit.Permission, len(ps))
	for i, p := range ps {
		out[i] = agentkit.Permission(p)
	}
	return out
}

// builtinPlacement mirrors middleware/placement.go for the agentkit
// built-ins (keys = middleware names).
var builtinPlacement = map[string]agentkit.Placement{
	"keyword_reply":       {Phase: agentkit.PhaseGuard},
	"model_limit":         {Phase: agentkit.PhaseBudget},
	"compact_tool":        {Phase: agentkit.PhaseCapability},
	"tool_selector":       {Phase: agentkit.PhaseContext},
	"truncate_args":       {Phase: agentkit.PhaseContext, After: []string{"tool_selector"}},
	"clear_tool_results":  {Phase: agentkit.PhaseContext, After: []string{"truncate_args"}},
	"unsupported_content": {Phase: agentkit.PhaseContext, After: []string{"clear_tool_results"}},
	"tool_search":         {Phase: agentkit.PhaseContext, After: []string{"tool_selector"}},
	"tool_limit":          {Phase: agentkit.PhaseTool},
	"tool_retry":          {Phase: agentkit.PhaseTool, After: []string{"tool_limit"}},
	"rubric":              {Phase: agentkit.PhaseShape},
	"reply_check":         {Phase: agentkit.PhaseShape, After: []string{"rubric"}},
	"reply_redact":        {Phase: agentkit.PhaseShape, After: []string{"reply_check", "rubric"}},
	"pii":                 {Phase: agentkit.PhaseShape, After: []string{"reply_redact", "reply_check", "rubric"}},
	"run_notify":          {Phase: agentkit.PhaseObserve},
}

// BuildExtensions builds only the config's external entries (still
// runtime middleware): with BuildAgentkit for the built-ins, the
// engine runs the whole governed chain.
func (c Config) BuildExtensions(env BuildEnv) []runtime.Middleware {
	only := c
	only.KeywordReply, only.ModelLimit, only.CompactTool, only.ToolSelector, only.TruncateArgs = nil, nil, nil, nil, nil
	only.ClearToolResults, only.UnsupportedContent, only.ToolLimit, only.ToolRetry, only.Rubric = nil, nil, nil, nil, nil
	only.ReplyCheck, only.ReplyRedact, only.PII, only.ToolSearch, only.RunNotify = nil, nil, nil, nil, nil
	only.Custom = nil
	return only.Build(env)
}

// Chain is a config built for the engine: the built-ins as agentkit
// middleware (Config.AgentMiddleware / DefinitionAgentMiddleware) and the
// custom and external entries as runtime middleware (until they move to
// agentkit too).
type Chain struct {
	Agent   []agentkit.Middleware
	Runtime []runtime.Middleware
}

// BuildChain builds the whole config for the engine.
func (c Config) BuildChain(env BuildEnv) Chain {
	return Chain{Agent: c.BuildAgentkit(env), Runtime: c.BuildExtensions(env)}
}

// Append adds o's middleware after c's.
func (c Chain) Append(o Chain) Chain {
	return Chain{Agent: append(append([]agentkit.Middleware(nil), c.Agent...), o.Agent...),
		Runtime: append(append([]runtime.Middleware(nil), c.Runtime...), o.Runtime...)}
}
