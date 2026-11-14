package govern

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/threads3/framework/i18n"
	"net/url"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern/remote"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
)

// Config is the declarative (JSON) form of an agent's built-in
// middleware. Order of the built chain is fixed and documented: tool
// selection → context editing (preparers), then limit → retry (tool
// wrappers: a blocked call is never retried).
type Config struct {
	ToolLimit          *middleware.ToolLimit          `json:"tool_limit,omitempty"`
	ToolRetry          *middleware.ToolRetry          `json:"tool_retry,omitempty"`
	ClearToolResults   *middleware.ClearToolResults   `json:"clear_tool_results,omitempty"`
	ToolSelector       *SelectorConfig                `json:"tool_selector,omitempty"`
	ToolSearch         *middleware.ToolSearch         `json:"tool_search,omitempty"`
	ModelLimit         *middleware.ModelLimit         `json:"model_limit,omitempty"`
	KeywordReply       *middleware.KeywordReply       `json:"keyword_reply,omitempty"`
	ReplyRedact        *middleware.ReplyRedact        `json:"reply_redact,omitempty"`
	PII                *middleware.PII                `json:"pii,omitempty"`
	ReplyCheck         *middleware.ReplyCheck         `json:"reply_check,omitempty"`
	Rubric             *RubricConfig                  `json:"rubric,omitempty"`
	TruncateArgs       *middleware.TruncateArgs       `json:"truncate_args,omitempty"`
	CompactTool        *middleware.CompactTool        `json:"compact_tool,omitempty"`
	UnsupportedContent *middleware.UnsupportedContent `json:"unsupported_content,omitempty"`
	RunNotify          *NotifyConfig                  `json:"run_notify,omitempty"`
	Custom             []CustomConfig                 `json:"custom,omitempty"`
	// External selects registered external middleware (HTTP services
	// speaking the middleware protocol; see package remote). The host
	// resolves them through BuildEnv.External.
	External []ExternalConfig `json:"external,omitempty"`
	// SubagentInherit names the entries sub-agents inherit when the child
	// does not configure them itself: built-in keys ("reply_redact"),
	// "custom:<name>", "external:<id>", "external:*". nil inherits the
	// guards (DefaultInherit); an empty list inherits nothing.
	SubagentInherit *[]string `json:"subagent_inherit,omitempty"`
	// Places moves built-in entries in the chain (key → placement; unset
	// fields keep the built-in's own phase and constraints); the default is
	// the documented fixed order above.
	Places map[string]agentkit.Placement `json:"places,omitempty"`
}

// DefaultInherit is what sub-agents inherit when SubagentInherit is unset:
// the output guards and every external middleware (organisational risk,
// compliance and audit services must not stop at a delegation).
var DefaultInherit = []string{"reply_redact", "reply_check", "pii", "external:*"}

func (c Config) inherits(name string) bool {
	list := DefaultInherit
	if c.SubagentInherit != nil {
		list = *c.SubagentInherit
	}
	for _, n := range list {
		if n == name || (n == "external:*" && strings.HasPrefix(name, "external:")) {
			return true
		}
	}
	return false
}

func inheritField[T any](allow bool, parent, child *T) *T {
	if child != nil {
		return child
	}
	if allow && parent != nil {
		cp := *parent
		return &cp
	}
	return nil
}

// Inherit returns child with the parent's inheritable entries added where
// the child has none of its own (the child's own config wins by name).
func Inherit(parent, child Config) Config {
	out := Config{
		ToolLimit:          inheritField(parent.inherits("tool_limit"), parent.ToolLimit, child.ToolLimit),
		ToolRetry:          inheritField(parent.inherits("tool_retry"), parent.ToolRetry, child.ToolRetry),
		ClearToolResults:   inheritField(parent.inherits("clear_tool_results"), parent.ClearToolResults, child.ClearToolResults),
		ToolSelector:       inheritField(parent.inherits("tool_selector"), parent.ToolSelector, child.ToolSelector),
		ToolSearch:         inheritField(parent.inherits("tool_search"), parent.ToolSearch, child.ToolSearch),
		ModelLimit:         inheritField(parent.inherits("model_limit"), parent.ModelLimit, child.ModelLimit),
		KeywordReply:       inheritField(parent.inherits("keyword_reply"), parent.KeywordReply, child.KeywordReply),
		ReplyRedact:        inheritField(parent.inherits("reply_redact"), parent.ReplyRedact, child.ReplyRedact),
		PII:                inheritField(parent.inherits("pii"), parent.PII, child.PII),
		ReplyCheck:         inheritField(parent.inherits("reply_check"), parent.ReplyCheck, child.ReplyCheck),
		Rubric:             inheritField(parent.inherits("rubric"), parent.Rubric, child.Rubric),
		TruncateArgs:       inheritField(parent.inherits("truncate_args"), parent.TruncateArgs, child.TruncateArgs),
		CompactTool:        inheritField(parent.inherits("compact_tool"), parent.CompactTool, child.CompactTool),
		UnsupportedContent: inheritField(parent.inherits("unsupported_content"), parent.UnsupportedContent, child.UnsupportedContent),
		RunNotify:          inheritField(parent.inherits("run_notify"), parent.RunNotify, child.RunNotify),
		Custom:             slices.Clone(child.Custom),
		External:           slices.Clone(child.External),
		SubagentInherit:    child.SubagentInherit,
		Places:             child.Places,
	}
	for _, cc := range parent.Custom {
		if parent.inherits("custom:"+cc.Name) && !slices.ContainsFunc(out.Custom, func(x CustomConfig) bool { return x.Name == cc.Name }) {
			out.Custom = append(out.Custom, cc)
		}
	}
	for _, ec := range parent.External {
		if parent.inherits("external:"+ec.ID) && !slices.ContainsFunc(out.External, func(x ExternalConfig) bool { return x.ID == ec.ID }) && len(out.External) < MaxExternal {
			out.External = append(out.External, ec)
		}
	}
	return out
}

// isBuiltinKey reports whether k names a built-in middleware entry on Config.
func isBuiltinKey(k string) bool {
	_, ok := catalogText[k]
	return ok
}

// activeBuiltins lists the built-in keys configured on c in sorted order.
func (c Config) activeBuiltins() []string {
	var out []string
	add := func(on bool, key string) {
		if on {
			out = append(out, key)
		}
	}
	add(c.ClearToolResults != nil, "clear_tool_results")
	add(c.CompactTool != nil, "compact_tool")
	add(c.KeywordReply != nil, "keyword_reply")
	add(c.ModelLimit != nil, "model_limit")
	add(c.PII != nil, "pii")
	add(c.ReplyCheck != nil, "reply_check")
	add(c.ReplyRedact != nil, "reply_redact")
	add(c.Rubric != nil, "rubric")
	add(c.RunNotify != nil, "run_notify")
	add(c.ToolLimit != nil, "tool_limit")
	add(c.ToolRetry != nil, "tool_retry")
	add(c.ToolSearch != nil, "tool_search")
	add(c.ToolSelector != nil, "tool_selector")
	add(c.TruncateArgs != nil, "truncate_args")
	add(c.UnsupportedContent != nil, "unsupported_content")
	return out
}

// ExternalConfig is one external middleware an agent uses.
type ExternalConfig struct {
	ID string `json:"id"`
	// Config is sent to the service with every request.
	Config json.RawMessage `json:"config,omitempty"`
	// Place overrides the registration's chain position.
	Place *agentkit.Placement `json:"place,omitempty"`
	// Revision pins the registration revision the agent was compiled
	// against (0 = the current one).
	Revision int `json:"revision,omitempty"`
	// Frequency thins out the model hooks further; an agent can only call
	// less often than the registration (remote.Sparser).
	Frequency *remote.Frequency `json:"frequency,omitempty"`
}

// MaxExternal bounds the external middleware of one agent.
const MaxExternal = 4

var externalIDRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// NotifyConfig configures RunNotify (delivery comes from BuildEnv.Notify).
type NotifyConfig struct {
	URL string `json:"url"`
}

func (NotifyConfig) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermNetwork}
}

// BuildEnv supplies what built-ins need from the host.
type BuildEnv struct {
	// ResolveModel maps a model name ("" = the agent's) for the tool
	// selector; nil disables it.
	ResolveModel func(name string) (model.Model, error)
	// Notify delivers run_notify callouts; nil disables run_notify.
	Notify func(ctx context.Context, url string, r runtime.AgentResult) error
	// External resolves an external middleware (already granted the
	// permissions its registration was approved for); nil skips them. A
	// registration that cannot be resolved should come back as a
	// middleware that fails per its fail mode, so the gap shows in traces.
	External func(ExternalConfig) (agentkit.Middleware, error)
	// Permissions restricts every built middleware with runtime.Grant
	// (nil = unrestricted). Use the trust tier of the config's source:
	// PermsProject for a repository file, PermsTenant for
	// a platform member's agent config.
	Permissions agentkit.Permissions
}

// RubricConfig configures the self-evaluation rubric middleware.
type RubricConfig struct {
	Criteria      []string `json:"criteria"`
	Model         string   `json:"model,omitempty"`
	MaxIterations int      `json:"max_iterations,omitempty"`
}

func (RubricConfig) Requires() []agentkit.Permission {
	return []agentkit.Permission{agentkit.PermRejectReply}
}

// SelectorConfig configures ToolSelector; Model names an engine model
// ("" = the agent's own).
type SelectorConfig struct {
	Model     string   `json:"model,omitempty"`
	Threshold int      `json:"threshold,omitempty"`
	Max       int      `json:"max,omitempty"`
	Always    []string `json:"always,omitempty"`
}

// Parse decodes a strict Config and validates it.
func Parse(raw []byte) (Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, i18n.Errorf("middleware config: %w", err)
	}
	return c, c.Validate()
}

func checkGlobs(what string, gs []string) error {
	if len(gs) > 32 {
		return i18n.Errorf("%s: at most 32 entries", what)
	}
	for _, g := range gs {
		if g == "" || len(g) > 128 {
			return i18n.Errorf("%s: tool names must be 1–128 characters", what)
		}
		if _, err := path.Match(g, ""); err != nil {
			return i18n.Errorf("%s: glob %q is invalid", what, g)
		}
	}
	return nil
}

func checkLimits(what string, m map[string]int) error {
	if len(m) > 64 {
		return i18n.Errorf("%s: at most 64 entries", what)
	}
	keys := make([]string, 0, len(m))
	for k, n := range m {
		if n < 1 || n > 10000 {
			return i18n.Errorf("%s: the limit of %s must be 1–10000", what, k)
		}
		keys = append(keys, k)
	}
	return checkGlobs(what, keys)
}

// Validate checks bounds; messages are localizable (package i18n).
func (c Config) Validate() error {
	for _, check := range []func(Config) error{
		checkToolLimit,
		checkToolRetry,
		checkClearToolResults,
		checkModelLimit,
		checkKeywordReply,
		checkToolSearch,
		checkPII,
		checkReplyRedact,
		checkReplyCheck,
		checkRubric,
		checkTruncateArgs,
		checkRunNotify,
		checkCustom,
		checkPlaces,
		checkInherit,
		checkExternal,
		checkOrder,
		checkToolSelector,
	} {
		if err := check(c); err != nil {
			return err
		}
	}
	return nil
}

func checkToolLimit(c Config) error {
	if l := c.ToolLimit; l != nil {
		if err := checkLimits(i18n.T("tool call limit (per run)"), l.PerRun); err != nil {
			return err
		}
		if err := checkLimits(i18n.T("tool call limit (per session)"), l.PerTask); err != nil {
			return err
		}
	}
	return nil
}

func checkToolRetry(c Config) error {
	if r := c.ToolRetry; r != nil {
		if r.MaxRetries < 0 || r.MaxRetries > 5 {
			return i18n.Errorf("tool retry: retries must be 0–5")
		}
		if r.BackoffMS < 0 || r.BackoffMS > 30000 {
			return i18n.Errorf("tool retry: the backoff must be 0–30000 ms")
		}
		if err := checkGlobs(i18n.T("tool retry"), r.Tools); err != nil {
			return err
		}
	}
	return nil
}

func checkClearToolResults(c Config) error {
	if cl := c.ClearToolResults; cl != nil {
		if cl.Trigger != 0 && (cl.Trigger < 2000 || cl.Trigger > 2000000) {
			return i18n.Errorf("clear old tool results: the trigger must be 2000–2000000 tokens")
		}
		if cl.TriggerFraction < 0 || cl.TriggerFraction > 1 {
			return i18n.Errorf("clear old tool results: the context fraction must be 0–1")
		}
		if cl.PreviewLines < 0 || cl.PreviewLines > 50 {
			return i18n.Errorf("clear old tool results: preview lines must be 0–50")
		}
		if cl.Keep < 0 || cl.Keep > 100 {
			return i18n.Errorf("clear old tool results: kept results must be 0–100")
		}
		if err := checkGlobs(i18n.T("clear old tool results"), cl.Exclude); err != nil {
			return err
		}
	}
	return nil
}

func checkModelLimit(c Config) error {
	if l := c.ModelLimit; l != nil {
		if l.PerTask < 1 || l.PerTask > 100000 {
			return i18n.Errorf("model call limit: per session must be 1–100000")
		}
		if len([]rune(l.Message)) > 500 {
			return i18n.Errorf("model call limit: the message is at most 500 characters")
		}
	}
	return nil
}

func checkKeywordReply(c Config) error {
	if k := c.KeywordReply; k != nil {
		if len(k.Rules) == 0 || len(k.Rules) > 50 {
			return i18n.Errorf("keyword reply: needs 1–50 rules")
		}
		for _, r := range k.Rules {
			if err := checkPattern(i18n.T("keyword reply"), r.Pattern); err != nil {
				return err
			}
			if r.Reply == "" || len([]rune(r.Reply)) > 4000 {
				return i18n.Errorf("keyword reply: the reply must be 1–4000 characters")
			}
		}
	}
	return nil
}

func checkToolSearch(c Config) error {
	if t := c.ToolSearch; t != nil {
		if t.Threshold < 0 || t.Threshold > 500 || t.Max < 0 || t.Max > 20 || len(t.Always) > 50 {
			return i18n.Errorf("tool search: threshold 0–500, 0–20 loaded per search, at most 50 always-on tools")
		}
	}
	return nil
}

func checkPII(c Config) error {
	if p := c.PII; p != nil {
		switch p.Strategy {
		case "", "mask", "hash", "block":
		default:
			return i18n.Errorf("PII: the strategy must be mask, hash or block")
		}
		for _, t := range p.Types {
			if !slices.Contains(middleware.PIITypes, t) {
				return i18n.Errorf("PII: unknown type %q", t)
			}
		}
		if len([]rune(p.BlockMessage)) > 500 {
			return i18n.Errorf("PII: the block message is at most 500 characters")
		}
		if len(p.Custom) > 20 {
			return i18n.Errorf("PII: at most 20 custom rules")
		}
		for _, x := range p.Custom {
			if x.Name == "" || len(x.Name) > 32 {
				return i18n.Errorf("PII: a custom rule needs a name of 1–32 characters")
			}
			if _, err := regexp.Compile(x.Pattern); err != nil || x.Pattern == "" {
				return i18n.Errorf("PII: the regex of rule %q is invalid", x.Name)
			}
		}
	}
	return nil
}

func checkReplyRedact(c Config) error {
	if r := c.ReplyRedact; r != nil {
		if len(r.Rules) == 0 || len(r.Rules) > 50 {
			return i18n.Errorf("reply redaction: needs 1–50 rules")
		}
		for _, x := range r.Rules {
			if err := checkPattern(i18n.T("reply redaction"), x.Pattern); err != nil {
				return err
			}
			if len(x.Replace) > 200 {
				return i18n.Errorf("reply redaction: the replacement is at most 200 characters")
			}
		}
	}
	return nil
}

func checkReplyCheck(c Config) error {
	if r := c.ReplyCheck; r != nil {
		if len(r.Rules) == 0 || len(r.Rules) > 20 {
			return i18n.Errorf("reply check: needs 1–20 rules")
		}
		for _, x := range r.Rules {
			if err := checkPattern(i18n.T("reply check"), x.Pattern); err != nil {
				return err
			}
			if x.Must != "match" && x.Must != "not_match" {
				return i18n.Errorf("reply check: the requirement must be match or not_match")
			}
			if len([]rune(x.Feedback)) > 500 {
				return i18n.Errorf("reply check: the feedback is at most 500 characters")
			}
		}
	}
	return nil
}

func checkRubric(c Config) error {
	if r := c.Rubric; r != nil {
		if len(r.Criteria) == 0 || len(r.Criteria) > 10 {
			return i18n.Errorf("rubric: needs 1–10 criteria")
		}
		for _, cr := range r.Criteria {
			if strings.TrimSpace(cr) == "" || len([]rune(cr)) > 500 {
				return i18n.Errorf("rubric: each criterion must be 1–500 characters")
			}
		}
		if r.MaxIterations < 0 || r.MaxIterations > 5 {
			return i18n.Errorf("rubric: max iterations must be 0–5")
		}
		if len(r.Model) > 128 || strings.ContainsAny(r.Model, " \t\n") {
			return i18n.Errorf("rubric: the model name is invalid")
		}
	}
	return nil
}

func checkTruncateArgs(c Config) error {
	if ta := c.TruncateArgs; ta != nil {
		if ta.Trigger != 0 && (ta.Trigger < 2000 || ta.Trigger > 2000000) {
			return i18n.Errorf("truncate old tool arguments: the trigger must be 2000–2000000 tokens")
		}
		if ta.TriggerFraction < 0 || ta.TriggerFraction > 1 {
			return i18n.Errorf("truncate old tool arguments: the context fraction must be 0–1")
		}
		if ta.Keep < 0 || ta.Keep > 100 {
			return i18n.Errorf("truncate old tool arguments: kept messages must be 0–100")
		}
		if ta.MaxChars != 0 && (ta.MaxChars < 100 || ta.MaxChars > 50000) {
			return i18n.Errorf("truncate old tool arguments: max characters must be 100–50000")
		}
	}
	return nil
}

func checkRunNotify(c Config) error {
	if n := c.RunNotify; n != nil {
		u, err := url.Parse(n.URL)
		if n.URL == "" || len(n.URL) > 2048 || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return i18n.Errorf("run notify: the URL must be a full http(s):// URL without user name or password")
		}
	}
	return nil
}

func checkCustom(c Config) error {
	if len(c.Custom) > 32 {
		return i18n.Errorf("too many custom middleware: at most 32")
	}
	seenCustom := map[string]bool{}
	for _, cc := range c.Custom {
		if cc.Name == "" {
			return i18n.Errorf("custom middleware: the name is missing")
		}
		if seenCustom[cc.Name] {
			return i18n.Errorf("custom middleware: %q is added twice", cc.Name)
		}
		seenCustom[cc.Name] = true
		entry, ok := Lookup(cc.Name)
		if !ok {
			return i18n.Errorf("custom middleware: %q is not registered", cc.Name)
		}
		if _, err := entry.Build(cc.Config, BuildEnv{}); err != nil {
			return err
		}
		if err := checkPlacement(cc.Name, cc.Place); err != nil {
			return err
		}
	}
	return nil
}

func checkPlaces(c Config) error {
	if len(c.Places) > 0 {
		for k, p := range c.Places {
			if !isBuiltinKey(k) {
				return i18n.Errorf("places: %q is not a built-in middleware", k)
			}
			if err := checkPlacement(k, &p); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkInherit(c Config) error {
	if c.SubagentInherit != nil {
		for _, n := range *c.SubagentInherit {
			if !isBuiltinKey(n) && !strings.HasPrefix(n, "custom:") && !strings.HasPrefix(n, "external:") {
				return i18n.Errorf("subagent_inherit: %q is not a built-in middleware, custom:<name> or external:<id>", n)
			}
		}
	}
	return nil
}

func checkExternal(c Config) error {
	if len(c.External) > MaxExternal {
		return i18n.Errorf("external middleware: at most %d per agent", MaxExternal)
	}
	seenExt := map[string]bool{}
	for _, ec := range c.External {
		if !externalIDRe.MatchString(ec.ID) {
			return i18n.Errorf("external middleware: id %q is invalid", ec.ID)
		}
		if seenExt[ec.ID] {
			return i18n.Errorf("external middleware: %q is added twice", ec.ID)
		}
		seenExt[ec.ID] = true
		if len(ec.Config) > 16<<10 {
			return i18n.Errorf("external middleware %q: the config is at most 16 KiB", ec.ID)
		}
		if t := bytes.TrimSpace(ec.Config); len(t) > 0 && t[0] != '{' {
			return i18n.Errorf("external middleware %q: the config must be a JSON object", ec.ID)
		}
		if err := checkPlacement(ec.ID, ec.Place); err != nil {
			return err
		}
		if ec.Revision < 0 {
			return i18n.Errorf("external middleware %q: the revision is invalid", ec.ID)
		}
		if ec.Frequency != nil {
			if err := ec.Frequency.Validate(); err != nil {
				return i18n.Errorf("external middleware %q: %v", ec.ID, err)
			}
		}
	}
	return nil
}

func checkOrder(c Config) error {
	if len(c.Custom) > 0 || len(c.Places) > 0 {
		if _, err := c.BuildChecked(BuildEnv{}); err != nil {
			return i18n.Errorf("custom middleware: contradictory order constraints (%v)", err)
		}
	}
	return nil
}

func checkToolSelector(c Config) error {
	if s := c.ToolSelector; s != nil {
		if s.Threshold < 0 || s.Threshold > 500 || s.Max < 0 || s.Max > 100 {
			return i18n.Errorf("tool selector: threshold 0–500, kept tools 0–100")
		}
		if err := checkGlobs(i18n.T("tool selector"), s.Always); err != nil {
			return err
		}
		if len(s.Model) > 128 || strings.ContainsAny(s.Model, " \t\n") {
			return i18n.Errorf("tool selector: the model name is invalid")
		}
	}
	return nil
}

// CheckNames reports middleware of c that would share a name in the
// built chain — a custom named like a built-in or another custom, an
// external id equal to either — since state namespaces, tool ownership,
// notes and placement constraints all go by name (runtime.LintChain).
// Hosts call it when a config is saved. Parse does not: a stored config
// that fails it keeps building exactly as before.
func (c Config) CheckNames() error {
	owner := map[string]string{}
	var bad []string
	add := func(name, what string) {
		if prev, dup := owner[name]; dup {
			bad = append(bad, i18n.Sprintf("%q is both %s and %s", name, prev, what))
			return
		}
		owner[name] = what
	}
	for _, k := range c.activeBuiltins() {
		add(k, i18n.T("a built-in middleware"))
	}
	for _, cc := range c.Custom {
		name := cc.Name
		if entry, ok := Lookup(cc.Name); ok {
			if mw, err := entry.Build(cc.Config, BuildEnv{}); err == nil && mw != nil {
				name = mw.Name()
			}
		}
		add(name, i18n.T("custom middleware ")+cc.Name)
	}
	for _, ec := range c.External {
		add(ec.ID, i18n.T("an external middleware"))
	}
	if len(bad) == 0 {
		return nil
	}
	return i18n.Errorf("duplicate middleware names (middleware with one name share state and tools; rename or remove one): %s", strings.Join(bad, i18n.T("; ")))
}

// Empty reports a config that builds nothing.
func (c Config) Empty() bool {
	return c.ToolLimit == nil && c.ToolRetry == nil && c.ClearToolResults == nil && c.ToolSelector == nil && c.ToolSearch == nil && c.ModelLimit == nil &&
		c.KeywordReply == nil && c.ReplyRedact == nil && c.PII == nil && c.ReplyCheck == nil && c.Rubric == nil &&
		c.TruncateArgs == nil && c.CompactTool == nil && c.UnsupportedContent == nil && c.RunNotify == nil && len(c.Custom) == 0 &&
		len(c.External) == 0 && c.SubagentInherit == nil && len(c.Places) == 0
}

// Build returns the configured middleware as agentkit middleware, ordered
// by Stack (the built-ins' placements reproduce the documented order;
// custom and external entries follow their own or their configured
// placement, else go last). If the placements contradict each other
// (Validate rejects that), the chain falls back to the listing order.
func (c Config) Build(env BuildEnv) []agentkit.Middleware { return c.BuildAgentkit(env) }

// BuildChecked is Build that reports a contradictory order.
func (c Config) BuildChecked(env BuildEnv) ([]agentkit.Middleware, error) {
	return c.agentStack(env).Build()
}

// Stack returns the configured middleware as an editable Stack, so hosts
// can Replace / Insert / Remove entries before building.
func (c Config) Stack(env BuildEnv) *agentkit.Stack { return c.agentStack(env) }

// Requirements lists what each configured middleware exercises through
// the engine, by name (only middleware that needs something).
func (c Config) Requirements() map[string][]agentkit.Permission {
	out := map[string][]agentkit.Permission{}
	add := func(set bool, name string, ps ...agentkit.Permission) {
		if set && len(ps) > 0 {
			out[name] = append(out[name], ps...)
		}
	}
	add(c.KeywordReply != nil && len(c.KeywordReply.Rules) > 0, "keyword_reply", middleware.KeywordReply{}.Requires()...)
	add(c.ModelLimit != nil && c.ModelLimit.PerTask > 0, "model_limit", middleware.ModelLimit{}.Requires()...)
	add(c.ReplyCheck != nil && len(c.ReplyCheck.Rules) > 0, "reply_check", middleware.ReplyCheck{}.Requires()...)
	add(c.Rubric != nil && len(c.Rubric.Criteria) > 0, "rubric", RubricConfig{}.Requires()...)
	add(c.ReplyRedact != nil && len(c.ReplyRedact.Rules) > 0, "reply_redact", middleware.ReplyRedact{}.Requires()...)
	add(c.PII != nil, "pii", middleware.PII{}.Requires()...)
	add(c.CompactTool != nil, "compact_tool", middleware.CompactTool{}.Requires()...)
	add(c.RunNotify != nil && c.RunNotify.URL != "", "run_notify", NotifyConfig{}.Requires()...)
	for _, cc := range c.Custom {
		if entry, ok := Lookup(cc.Name); ok {
			add(true, cc.Name, entry.Permissions...)
		}
	}
	return out
}

// CheckPermissions reports configured middleware that would need more
// than perms grants (nil perms = unrestricted: always nil). Hosts call it
// when a config from a restricted source is saved, so the refusal is an
// error message instead of a silent "permission denied" at run time.
func (c Config) CheckPermissions(perms agentkit.Permissions) error {
	if perms == nil {
		return nil
	}
	var bad []string
	for name, need := range c.Requirements() {
		if miss := perms.Missing(need); len(miss) > 0 {
			var ms []string
			for _, p := range miss {
				ms = append(ms, string(p))
			}
			bad = append(bad, i18n.Sprintf("%s needs %s", name, strings.Join(ms, i18n.T(", "))))
		}
	}
	if len(bad) == 0 {
		return nil
	}
	sort.Strings(bad)
	return i18n.Errorf("middleware permissions missing (not granted to this config source): %s", strings.Join(bad, i18n.T("; ")))
}

var validPhases = map[agentkit.Phase]bool{agentkit.PhaseDefault: true, agentkit.PhaseGuard: true, agentkit.PhaseBudget: true,
	agentkit.PhaseCapability: true, agentkit.PhaseContext: true, agentkit.PhaseTool: true, agentkit.PhaseShape: true, agentkit.PhaseObserve: true}

func checkPlacement(name string, p *agentkit.Placement) error {
	if p == nil {
		return nil
	}
	if !validPhases[p.Phase] {
		return i18n.Errorf("custom middleware %q: phase %d is invalid (0/10/20/30/40/50/60/70)", name, p.Phase)
	}
	if len(p.After)+len(p.Before) > 16 {
		return i18n.Errorf("custom middleware %q: at most 16 order constraints", name)
	}
	for _, n := range append(append([]string(nil), p.After...), p.Before...) {
		if n == "" || len(n) > 128 {
			return i18n.Errorf("custom middleware %q: an order constraint names an invalid middleware", name)
		}
	}
	return nil
}

func checkPattern(what, p string) error {
	if p == "" || len(p) > 500 {
		return i18n.Errorf("%s: the regex must be 1–500 characters", what)
	}
	if _, err := regexp.Compile(p); err != nil {
		return i18n.Errorf("%s: regex %q is invalid", what, p)
	}
	return nil
}
