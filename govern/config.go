package govern

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"path"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"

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
	Places map[string]runtime.Placement `json:"places,omitempty"`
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

// Inherit returns child with the parent's inheritable entries added where
// the child has none of its own (the child's own config wins by name).
func Inherit(parent, child Config) Config {
	var pm, cm map[string]json.RawMessage
	pb, _ := json.Marshal(parent)
	cb, _ := json.Marshal(child)
	_ = json.Unmarshal(pb, &pm)
	_ = json.Unmarshal(cb, &cm)
	if cm == nil {
		cm = map[string]json.RawMessage{}
	}
	for k, v := range pm {
		switch k {
		case "custom", "external", "subagent_inherit", "places":
			continue
		}
		if _, own := cm[k]; !own && parent.inherits(k) {
			cm[k] = v
		}
	}
	out := Config{}
	b, _ := json.Marshal(cm)
	_ = json.Unmarshal(b, &out)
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

// builtinKeys are the JSON keys of the built-in entries.
func builtinKeys() map[string]bool {
	out := map[string]bool{}
	t := reflect.TypeOf(Config{})
	for i := 0; i < t.NumField(); i++ {
		k, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		switch k {
		case "custom", "external", "subagent_inherit", "places", "", "-":
			continue
		}
		out[k] = true
	}
	return out
}

// ExternalConfig is one external middleware an agent uses.
type ExternalConfig struct {
	ID string `json:"id"`
	// Config is sent to the service with every request.
	Config json.RawMessage `json:"config,omitempty"`
	// Place overrides the registration's chain position.
	Place *runtime.Placement `json:"place,omitempty"`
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
	External func(ExternalConfig) (runtime.Middleware, error)
	// Permissions restricts every built middleware with runtime.Grant
	// (nil = unrestricted). Use the trust tier of the config's source:
	// PermsProject for a repository file, PermsTenant for
	// a platform member's agent config.
	Permissions runtime.Permissions
}

// RubricConfig configures the self-evaluation rubric middleware.
type RubricConfig struct {
	Criteria      []string `json:"criteria"`
	Model         string   `json:"model,omitempty"`
	MaxIterations int      `json:"max_iterations,omitempty"`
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
		return Config{}, fmt.Errorf("中间件配置解析失败：%w", err)
	}
	return c, c.Validate()
}

func checkGlobs(what string, gs []string) error {
	if len(gs) > 32 {
		return fmt.Errorf("%s：最多 32 项", what)
	}
	for _, g := range gs {
		if g == "" || len(g) > 128 {
			return fmt.Errorf("%s：工具名不能为空且不超过 128 字符", what)
		}
		if _, err := path.Match(g, ""); err != nil {
			return fmt.Errorf("%s：通配 %q 不合法", what, g)
		}
	}
	return nil
}

func checkLimits(what string, m map[string]int) error {
	if len(m) > 64 {
		return fmt.Errorf("%s：最多 64 条", what)
	}
	keys := make([]string, 0, len(m))
	for k, n := range m {
		if n < 1 || n > 10000 {
			return fmt.Errorf("%s：%s 的上限需在 1–10000 之间", what, k)
		}
		keys = append(keys, k)
	}
	return checkGlobs(what, keys)
}

// Validate checks bounds; messages are user-facing Chinese.
func (c Config) Validate() error {
	if l := c.ToolLimit; l != nil {
		if err := checkLimits("工具调用上限（每次运行）", l.PerRun); err != nil {
			return err
		}
		if err := checkLimits("工具调用上限（每个会话）", l.PerTask); err != nil {
			return err
		}
	}
	if r := c.ToolRetry; r != nil {
		if r.MaxRetries < 0 || r.MaxRetries > 5 {
			return fmt.Errorf("工具重试：次数需在 0–5 之间")
		}
		if r.BackoffMS < 0 || r.BackoffMS > 30000 {
			return fmt.Errorf("工具重试：间隔需在 0–30000 毫秒之间")
		}
		if err := checkGlobs("工具重试", r.Tools); err != nil {
			return err
		}
	}
	if cl := c.ClearToolResults; cl != nil {
		if cl.Trigger != 0 && (cl.Trigger < 2000 || cl.Trigger > 2000000) {
			return fmt.Errorf("清理旧工具输出：触发阈值需在 2000–2000000 token 之间")
		}
		if cl.TriggerFraction < 0 || cl.TriggerFraction > 1 {
			return fmt.Errorf("清理旧工具输出：上下文比例需在 0–1 之间")
		}
		if cl.PreviewLines < 0 || cl.PreviewLines > 50 {
			return fmt.Errorf("清理旧工具输出：首尾预览行数需在 0–50 之间")
		}
		if cl.Keep < 0 || cl.Keep > 100 {
			return fmt.Errorf("清理旧工具输出：保留条数需在 0–100 之间")
		}
		if err := checkGlobs("清理旧工具输出", cl.Exclude); err != nil {
			return err
		}
	}
	if l := c.ModelLimit; l != nil {
		if l.PerTask < 1 || l.PerTask > 100000 {
			return fmt.Errorf("模型调用上限：每个会话需在 1–100000 次之间")
		}
		if len([]rune(l.Message)) > 500 {
			return fmt.Errorf("模型调用上限：提示语不超过 500 字")
		}
	}
	if k := c.KeywordReply; k != nil {
		if len(k.Rules) == 0 || len(k.Rules) > 50 {
			return fmt.Errorf("关键词直接回复：需要 1–50 条规则")
		}
		for _, r := range k.Rules {
			if err := checkPattern("关键词直接回复", r.Pattern); err != nil {
				return err
			}
			if r.Reply == "" || len([]rune(r.Reply)) > 4000 {
				return fmt.Errorf("关键词直接回复：回复内容不能为空且不超过 4000 字")
			}
		}
	}
	if t := c.ToolSearch; t != nil {
		if t.Threshold < 0 || t.Threshold > 500 || t.Max < 0 || t.Max > 20 || len(t.Always) > 50 {
			return fmt.Errorf("按需检索工具：阈值需在 0–500、每次加载 0–20 个、常驻工具最多 50 个")
		}
	}
	if p := c.PII; p != nil {
		switch p.Strategy {
		case "", "mask", "hash", "block":
		default:
			return fmt.Errorf("个人信息遮盖：处理方式需为 mask、hash 或 block")
		}
		for _, t := range p.Types {
			if !slices.Contains(middleware.PIITypes, t) {
				return fmt.Errorf("个人信息遮盖：未知类型 %q", t)
			}
		}
		if len([]rune(p.BlockMessage)) > 500 {
			return fmt.Errorf("个人信息遮盖：拦截提示最多 500 字")
		}
		if len(p.Custom) > 20 {
			return fmt.Errorf("个人信息遮盖：自定义规则最多 20 条")
		}
		for _, x := range p.Custom {
			if x.Name == "" || len(x.Name) > 32 {
				return fmt.Errorf("个人信息遮盖：自定义规则需要 1–32 字符的名称")
			}
			if _, err := regexp.Compile(x.Pattern); err != nil || x.Pattern == "" {
				return fmt.Errorf("个人信息遮盖：规则 %q 的正则不合法", x.Name)
			}
		}
	}
	if r := c.ReplyRedact; r != nil {
		if len(r.Rules) == 0 || len(r.Rules) > 50 {
			return fmt.Errorf("回复内容遮盖：需要 1–50 条规则")
		}
		for _, x := range r.Rules {
			if err := checkPattern("回复内容遮盖", x.Pattern); err != nil {
				return err
			}
			if len(x.Replace) > 200 {
				return fmt.Errorf("回复内容遮盖：替换文本不超过 200 字符")
			}
		}
	}
	if r := c.ReplyCheck; r != nil {
		if len(r.Rules) == 0 || len(r.Rules) > 20 {
			return fmt.Errorf("回复校验：需要 1–20 条规则")
		}
		for _, x := range r.Rules {
			if err := checkPattern("回复校验", x.Pattern); err != nil {
				return err
			}
			if x.Must != "match" && x.Must != "not_match" {
				return fmt.Errorf("回复校验：要求必须是 match 或 not_match")
			}
			if len([]rune(x.Feedback)) > 500 {
				return fmt.Errorf("回复校验：反馈不超过 500 字")
			}
		}
	}
	if r := c.Rubric; r != nil {
		if len(r.Criteria) == 0 || len(r.Criteria) > 10 {
			return fmt.Errorf("AI 评分自检：需要 1–10 条评分标准")
		}
		for _, cr := range r.Criteria {
			if strings.TrimSpace(cr) == "" || len([]rune(cr)) > 500 {
				return fmt.Errorf("AI 评分自检：每条标准不能为空且不超过 500 字")
			}
		}
		if r.MaxIterations < 0 || r.MaxIterations > 5 {
			return fmt.Errorf("AI 评分自检：最多修订次数需在 0–5 之间")
		}
		if len(r.Model) > 128 || strings.ContainsAny(r.Model, " \t\n") {
			return fmt.Errorf("AI 评分自检：评分模型名不合法")
		}
	}
	if ta := c.TruncateArgs; ta != nil {
		if ta.Trigger != 0 && (ta.Trigger < 2000 || ta.Trigger > 2000000) {
			return fmt.Errorf("旧工具入参裁剪：触发阈值需在 2000–2000000 token 之间")
		}
		if ta.TriggerFraction < 0 || ta.TriggerFraction > 1 {
			return fmt.Errorf("旧工具入参裁剪：上下文比例需在 0–1 之间")
		}
		if ta.Keep < 0 || ta.Keep > 100 {
			return fmt.Errorf("旧工具入参裁剪：保留消息数需在 0–100 之间")
		}
		if ta.MaxChars != 0 && (ta.MaxChars < 100 || ta.MaxChars > 50000) {
			return fmt.Errorf("旧工具入参裁剪：参数最大字符数需在 100–50000 之间")
		}
	}
	if n := c.RunNotify; n != nil {
		u, err := url.Parse(n.URL)
		if n.URL == "" || len(n.URL) > 2048 || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return fmt.Errorf("运行结束通知：地址必须是 http(s):// 开头的完整地址（不含用户名密码）")
		}
	}
	if len(c.Custom) > 32 {
		return fmt.Errorf("自定义中间件过多：最多 32 个")
	}
	seenCustom := map[string]bool{}
	for _, cc := range c.Custom {
		if cc.Name == "" {
			return fmt.Errorf("自定义中间件：缺少名称")
		}
		if seenCustom[cc.Name] {
			return fmt.Errorf("自定义中间件：%q 重复添加", cc.Name)
		}
		seenCustom[cc.Name] = true
		entry, ok := Lookup(cc.Name)
		if !ok {
			return fmt.Errorf("自定义中间件：%q 未注册", cc.Name)
		}
		if _, err := entry.Build(cc.Config, BuildEnv{}); err != nil {
			return err
		}
		if err := checkPlacement(cc.Name, cc.Place); err != nil {
			return err
		}
	}
	if len(c.Places) > 0 {
		keys := builtinKeys()
		for k, p := range c.Places {
			if !keys[k] {
				return fmt.Errorf("places：%q 不是内置中间件", k)
			}
			if err := checkPlacement(k, &p); err != nil {
				return err
			}
		}
	}
	if c.SubagentInherit != nil {
		keys := builtinKeys()
		for _, n := range *c.SubagentInherit {
			if !keys[n] && !strings.HasPrefix(n, "custom:") && !strings.HasPrefix(n, "external:") {
				return fmt.Errorf("subagent_inherit：%q 不是内置中间件、custom:<名称> 或 external:<id>", n)
			}
		}
	}
	if len(c.External) > MaxExternal {
		return fmt.Errorf("外部中间件：每个 Agent 最多 %d 个", MaxExternal)
	}
	seenExt := map[string]bool{}
	for _, ec := range c.External {
		if !externalIDRe.MatchString(ec.ID) {
			return fmt.Errorf("外部中间件：id %q 不合法", ec.ID)
		}
		if seenExt[ec.ID] {
			return fmt.Errorf("外部中间件：%q 重复添加", ec.ID)
		}
		seenExt[ec.ID] = true
		if len(ec.Config) > 16<<10 {
			return fmt.Errorf("外部中间件 %q：配置不超过 16 KiB", ec.ID)
		}
		if t := bytes.TrimSpace(ec.Config); len(t) > 0 && t[0] != '{' {
			return fmt.Errorf("外部中间件 %q：配置必须是 JSON 对象", ec.ID)
		}
		if err := checkPlacement(ec.ID, ec.Place); err != nil {
			return err
		}
		if ec.Revision < 0 {
			return fmt.Errorf("外部中间件 %q：修订号不合法", ec.ID)
		}
		if ec.Frequency != nil {
			if err := ec.Frequency.Validate(); err != nil {
				return fmt.Errorf("外部中间件 %q：%v", ec.ID, err)
			}
		}
	}
	if len(c.Custom) > 0 || len(c.Places) > 0 {
		if _, err := c.BuildChecked(BuildEnv{}); err != nil {
			return fmt.Errorf("自定义中间件：顺序约束互相矛盾（%v）", err)
		}
	}
	if s := c.ToolSelector; s != nil {
		if s.Threshold < 0 || s.Threshold > 500 || s.Max < 0 || s.Max > 100 {
			return fmt.Errorf("智能选工具：阈值需在 0–500、保留数需在 0–100 之间")
		}
		if err := checkGlobs("智能选工具", s.Always); err != nil {
			return err
		}
		if len(s.Model) > 128 || strings.ContainsAny(s.Model, " \t\n") {
			return fmt.Errorf("智能选工具：模型名不合法")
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
			bad = append(bad, fmt.Sprintf("%q 同时是%s和%s", name, prev, what))
			return
		}
		owner[name] = what
	}
	var set map[string]json.RawMessage
	raw, _ := json.Marshal(c)
	_ = json.Unmarshal(raw, &set)
	keys := builtinKeys()
	for _, k := range slices.Sorted(maps.Keys(set)) {
		if keys[k] {
			add(k, "内置中间件")
		}
	}
	for _, cc := range c.Custom {
		name := cc.Name
		if entry, ok := Lookup(cc.Name); ok {
			if mw, err := entry.Build(cc.Config, BuildEnv{}); err == nil && mw != nil {
				name = mw.Name()
			}
		}
		add(name, "自定义中间件 "+cc.Name)
	}
	for _, ec := range c.External {
		add(ec.ID, "外部中间件")
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("中间件重名（重名的中间件会共用状态与工具归属，请改名或去掉其一）：%s", strings.Join(bad, "；"))
}

// Empty reports a config that builds nothing.
func (c Config) Empty() bool {
	return c.ToolLimit == nil && c.ToolRetry == nil && c.ClearToolResults == nil && c.ToolSelector == nil && c.ToolSearch == nil && c.ModelLimit == nil &&
		c.KeywordReply == nil && c.ReplyRedact == nil && c.PII == nil && c.ReplyCheck == nil && c.Rubric == nil &&
		c.TruncateArgs == nil && c.CompactTool == nil && c.UnsupportedContent == nil && c.RunNotify == nil && len(c.Custom) == 0 &&
		len(c.External) == 0 && c.SubagentInherit == nil && len(c.Places) == 0
}

// Build returns the middleware chain, ordered by Stack (the built-ins'
// placements reproduce the documented fixed order; custom entries follow
// their own or their configured placement, else go last). If the custom
// placements contradict each other (Validate rejects that), the chain
// falls back to the listing order.
func (c Config) Build(env BuildEnv) []runtime.Middleware {
	out, err := c.BuildChecked(env)
	if err != nil {
		return c.Stack(env).Entries()
	}
	return out
}

// BuildChecked is Build that reports a contradictory order.
func (c Config) BuildChecked(env BuildEnv) ([]runtime.Middleware, error) {
	return c.Stack(env).Build()
}

// Stack returns the configured middleware as an editable Stack, so hosts
// can Replace / Insert / Remove entries before building.
func (c Config) Stack(env BuildEnv) *middleware.Stack {
	resolveModel := env.ResolveModel
	var out []runtime.Middleware
	if k := c.KeywordReply; k != nil && len(k.Rules) > 0 {
		out = append(out, *k)
	}
	if l := c.ModelLimit; l != nil && l.PerTask > 0 {
		out = append(out, *l) // first: an exhausted budget skips everything else
	}
	if ct := c.CompactTool; ct != nil {
		out = append(out, *ct)
	}
	if s := c.ToolSelector; s != nil && resolveModel != nil {
		if m, err := resolveModel(s.Model); err == nil && m != nil {
			out = append(out, middleware.NewToolSelector(m, s.Threshold, s.Max, s.Always))
		}
	}
	if ta := c.TruncateArgs; ta != nil {
		out = append(out, *ta)
	}
	if cl := c.ClearToolResults; cl != nil {
		out = append(out, *cl)
	}
	if uc := c.UnsupportedContent; uc != nil && uc.Enabled {
		out = append(out, *uc)
	}
	if l := c.ToolLimit; l != nil && (len(l.PerRun) > 0 || len(l.PerTask) > 0) {
		out = append(out, *l)
	}
	if r := c.ToolRetry; r != nil {
		out = append(out, *r)
	}
	// after_model runs last to first: redaction (later in the list) runs
	// before the check sees the reply
	if rb := c.Rubric; rb != nil && len(rb.Criteria) > 0 {
		var gm model.Model
		if resolveModel != nil && rb.Model != "" {
			gm, _ = resolveModel(rb.Model)
		}
		out = append(out, &middleware.Rubric{Criteria: rb.Criteria, Grader: gm, MaxIterations: rb.MaxIterations})
	}
	if r := c.ReplyCheck; r != nil && len(r.Rules) > 0 {
		out = append(out, *r)
	}
	if r := c.ReplyRedact; r != nil && len(r.Rules) > 0 {
		out = append(out, *r)
	}
	if p := c.PII; p != nil {
		out = append(out, *p)
	}
	if t := c.ToolSearch; t != nil {
		out = append(out, *t)
	}
	if n := c.RunNotify; n != nil && n.URL != "" && env.Notify != nil {
		out = append(out, middleware.RunNotify{URL: n.URL, Send: env.Notify})
	}
	s := middleware.NewStack()
	for _, mw := range runtime.Grant(env.Permissions, out...) {
		if p, ok := c.Places[mw.Name()]; ok {
			// unset fields keep the built-in's own placement
			if pl, ok := runtime.Unwrap(mw).(runtime.Placer); ok {
				base := pl.Placement()
				if p.Phase == 0 {
					p.Phase = base.Phase
				}
				if p.After == nil {
					p.After = base.After
				}
				if p.Before == nil {
					p.Before = base.Before
				}
			}
			s.AddAt(p, mw)
		} else {
			s.Add(mw)
		}
	}
	for _, cc := range c.Custom {
		if entry, ok := Lookup(cc.Name); ok {
			if mw, err := entry.Build(cc.Config, env); err == nil && mw != nil {
				mw = runtime.Grant(env.Permissions, mw)[0]
				if cc.Place != nil {
					s.AddAt(*cc.Place, mw)
				} else {
					s.Add(mw)
				}
			}
		}
	}
	if env.External != nil {
		for _, ec := range c.External {
			mw, err := env.External(ec)
			if err != nil || mw == nil {
				continue
			}
			if ec.Place != nil {
				s.AddAt(*ec.Place, mw)
			} else {
				s.Add(mw)
			}
		}
	}
	return s
}

// Requirements lists what each configured middleware exercises through
// the engine, by name (only middleware that needs something).
func (c Config) Requirements() map[string][]runtime.Permission {
	out := map[string][]runtime.Permission{}
	add := func(set bool, name string, ps ...runtime.Permission) {
		if set && len(ps) > 0 {
			out[name] = append(out[name], ps...)
		}
	}
	add(c.KeywordReply != nil && len(c.KeywordReply.Rules) > 0, "keyword_reply", middleware.KeywordReply{}.Requires()...)
	add(c.ModelLimit != nil && c.ModelLimit.PerTask > 0, "model_limit", middleware.ModelLimit{}.Requires()...)
	add(c.ReplyCheck != nil && len(c.ReplyCheck.Rules) > 0, "reply_check", middleware.ReplyCheck{}.Requires()...)
	add(c.Rubric != nil && len(c.Rubric.Criteria) > 0, "rubric", (&middleware.Rubric{}).Requires()...)
	add(c.ReplyRedact != nil && len(c.ReplyRedact.Rules) > 0, "reply_redact", middleware.ReplyRedact{}.Requires()...)
	add(c.PII != nil, "pii", middleware.PII{}.Requires()...)
	add(c.CompactTool != nil, "compact_tool", middleware.CompactTool{}.Requires()...)
	add(c.RunNotify != nil && c.RunNotify.URL != "", "run_notify", middleware.RunNotify{}.Requires()...)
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
func (c Config) CheckPermissions(perms runtime.Permissions) error {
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
			bad = append(bad, fmt.Sprintf("%s 需要 %s", name, strings.Join(ms, "、")))
		}
	}
	if len(bad) == 0 {
		return nil
	}
	sort.Strings(bad)
	return fmt.Errorf("中间件权限不足（此配置来源未授予）：%s", strings.Join(bad, "；"))
}

var validPhases = map[runtime.Phase]bool{runtime.PhaseDefault: true, runtime.PhaseGuard: true, runtime.PhaseBudget: true,
	runtime.PhaseCapability: true, runtime.PhaseContext: true, runtime.PhaseTool: true, runtime.PhaseShape: true, runtime.PhaseObserve: true}

func checkPlacement(name string, p *runtime.Placement) error {
	if p == nil {
		return nil
	}
	if !validPhases[p.Phase] {
		return fmt.Errorf("自定义中间件 %q：阶段 %d 不合法（可选 0/10/20/30/40/50/60/70）", name, p.Phase)
	}
	if len(p.After)+len(p.Before) > 16 {
		return fmt.Errorf("自定义中间件 %q：顺序约束最多 16 条", name)
	}
	for _, n := range append(append([]string(nil), p.After...), p.Before...) {
		if n == "" || len(n) > 128 {
			return fmt.Errorf("自定义中间件 %q：顺序约束的中间件名不合法", name)
		}
	}
	return nil
}

func checkPattern(what, p string) error {
	if p == "" || len(p) > 500 {
		return fmt.Errorf("%s：正则不能为空且不超过 500 字符", what)
	}
	if _, err := regexp.Compile(p); err != nil {
		return fmt.Errorf("%s：正则 %q 写法不正确", what, p)
	}
	return nil
}
