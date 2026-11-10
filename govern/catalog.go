package govern

import (
	"encoding/json"
	"reflect"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/tool"
)

// CatalogEntry describes one built-in middleware of Config for UIs and
// APIs: the single source of names, hook points, permissions and the
// configuration schema (derived from the Go type).
type CatalogEntry struct {
	Key         string                `json:"key"` // Config JSON key
	Title       string                `json:"title"`
	Description string                `json:"description"`
	Hook        string                `json:"hook"`
	Requires    []agentkit.Permission `json:"requires,omitempty"`
	Schema      json.RawMessage       `json:"schema"`
}

var catalogText = map[string][3]string{ // key → title, hook, description
	"keyword_reply":       {"关键词直接回复", "before_agent", "用户的话匹配规则时直接回复设定的内容，不调用模型"},
	"model_limit":         {"模型调用上限", "before_model", "一个会话累计调用模型达到上限后直接回复提示语"},
	"tool_selector":       {"智能选工具", "before_model", "工具很多时每轮先挑出最相关的几个再发给模型"},
	"tool_search":         {"按需检索工具", "before_model", "工具很多时先隐藏一部分，Agent 用 tool_search 按关键词找到后再加载"},
	"truncate_args":       {"旧工具入参裁剪", "before_model", "把旧轮次工具调用里超长的参数截短"},
	"clear_tool_results":  {"清理旧工具输出", "before_model", "上下文过长时把较早的工具结果缩减为首尾预览"},
	"compact_tool":        {"按需压缩工具", "before_model", "提供 compact_conversation 工具，让 Agent 主动归档历史"},
	"unsupported_content": {"多模态兼容降级", "before_model", "不支持视觉的模型上把图片块替换为文本说明"},
	"rubric":              {"AI 评分自检（Rubric）", "after_model", "对照验收标准逐条打分，未通过时退回修订"},
	"reply_redact":        {"回复内容遮盖", "after_model", "把回复里匹配正则的内容替换掉"},
	"reply_check":         {"回复校验", "after_model", "回复不符合正则要求时退回重写"},
	"pii":                 {"个人信息遮盖", "before_model", "发给模型的用户消息、工具结果和模型回复里的邮箱、手机号、身份证号、银行卡号、IP 自动遮盖"},
	"tool_limit":          {"工具调用上限", "wrap_tool_call", "按工具限制每次运行 / 每个会话的调用次数"},
	"tool_retry":          {"失败自动重试", "wrap_tool_call", "只读工具遇到超时、限流、5xx 时自动重试"},
	"run_notify":          {"运行结束通知", "after_agent", "把运行结果（带签名）推送到你的服务"},
}

// Catalog lists the built-in middleware in Config field order.
func Catalog() []CatalogEntry {
	req := map[string][]agentkit.Permission{
		"keyword_reply": middleware.KeywordReply{}.Requires(), "model_limit": middleware.ModelLimit{}.Requires(), "reply_check": middleware.ReplyCheck{}.Requires(),
		"rubric": (&middleware.Rubric{}).Requires(), "reply_redact": middleware.ReplyRedact{}.Requires(), "compact_tool": middleware.CompactTool{}.Requires(),
		"run_notify": middleware.RunNotify{}.Requires(), "pii": middleware.PII{}.Requires(),
	}
	var out []CatalogEntry
	t := reflect.TypeOf(Config{})
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		txt, ok := catalogText[key]
		if !ok {
			continue // custom, external, subagent_inherit
		}
		out = append(out, CatalogEntry{Key: key, Title: txt[0], Hook: txt[1], Description: txt[2], Requires: req[key],
			Schema: tool.SchemaOf(reflect.New(f.Type.Elem()).Interface())})
	}
	return out
}
