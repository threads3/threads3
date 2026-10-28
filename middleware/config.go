package middleware

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"strings"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
)

// Config is the declarative (JSON) form of an agent's built-in
// middleware. Order of the built chain is fixed and documented: tool
// selection → context editing (preparers), then limit → retry (tool
// wrappers: a blocked call is never retried).
type Config struct {
	ToolLimit        *ToolLimit        `json:"tool_limit,omitempty"`
	ToolRetry        *ToolRetry        `json:"tool_retry,omitempty"`
	ClearToolResults *ClearToolResults `json:"clear_tool_results,omitempty"`
	ToolSelector     *SelectorConfig   `json:"tool_selector,omitempty"`
	ModelLimit       *ModelLimit       `json:"model_limit,omitempty"`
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

// Empty reports a config that builds nothing.
func (c Config) Empty() bool {
	return c.ToolLimit == nil && c.ToolRetry == nil && c.ClearToolResults == nil && c.ToolSelector == nil && c.ModelLimit == nil
}

// Build returns the middleware chain. resolveModel maps a model name
// ("" = the agent's default) to a model for the tool selector; nil
// disables the selector.
func (c Config) Build(resolveModel func(name string) (model.Model, error)) []runtime.Middleware {
	var out []runtime.Middleware
	if l := c.ModelLimit; l != nil && l.PerTask > 0 {
		out = append(out, *l) // first: an exhausted budget skips everything else
	}
	if s := c.ToolSelector; s != nil && resolveModel != nil {
		if m, err := resolveModel(s.Model); err == nil && m != nil {
			out = append(out, NewToolSelector(m, s.Threshold, s.Max, s.Always))
		}
	}
	if cl := c.ClearToolResults; cl != nil {
		out = append(out, *cl)
	}
	if l := c.ToolLimit; l != nil && (len(l.PerRun) > 0 || len(l.PerTask) > 0) {
		out = append(out, *l)
	}
	if r := c.ToolRetry; r != nil {
		out = append(out, *r)
	}
	return out
}
