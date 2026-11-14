package govern

import (
	"encoding/json"
	"reflect"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/i18n"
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

var catalogText = map[string][3]string{ // key → title, hook, description (English; Catalog localizes)
	"keyword_reply":       {"Keyword reply", "before_agent", "Replies with a fixed text when the user's message matches a rule, without calling the model"},
	"model_limit":         {"Model call limit", "before_model", "Replies with a message once a conversation reaches its model call limit"},
	"tool_selector":       {"Tool selector", "before_model", "With many tools, picks the most relevant ones for each turn before calling the model"},
	"tool_search":         {"Tool search", "before_model", "With many tools, hides some until the agent finds them by keyword with tool_search"},
	"truncate_args":       {"Truncate old tool arguments", "before_model", "Shortens long arguments of tool calls in older turns"},
	"clear_tool_results":  {"Clear old tool results", "before_model", "When the context grows long, shrinks older tool results to a head/tail preview"},
	"compact_tool":        {"Compact tool", "before_model", "Offers the compact_conversation tool so the agent can archive history itself"},
	"unsupported_content": {"Unsupported content fallback", "before_model", "Replaces image blocks with a text note for models without vision"},
	"rubric":              {"Rubric self-check", "after_model", "Scores the reply against acceptance criteria and sends it back for revision when it fails"},
	"reply_redact":        {"Reply redaction", "after_model", "Replaces what matches a regex in the reply"},
	"reply_check":         {"Reply check", "after_model", "Sends the reply back for a rewrite when it does not meet a regex requirement"},
	"pii":                 {"PII masking", "before_model", "Masks emails, phone numbers, ID numbers, bank card numbers and IPs in user messages, tool results and replies"},
	"tool_limit":          {"Tool call limit", "wrap_tool_call", "Limits calls per tool for each run / conversation"},
	"tool_retry":          {"Tool retry", "wrap_tool_call", "Retries read-only tools on timeouts, rate limits and 5xx"},
	"run_notify":          {"Run notification", "after_agent", "Pushes the signed run result to your service"},
}

// Catalog lists the built-in middleware in Config field order.
func Catalog() []CatalogEntry {
	req := map[string][]agentkit.Permission{
		"keyword_reply": middleware.KeywordReply{}.Requires(), "model_limit": middleware.ModelLimit{}.Requires(), "reply_check": middleware.ReplyCheck{}.Requires(),
		"rubric": RubricConfig{}.Requires(), "reply_redact": middleware.ReplyRedact{}.Requires(), "compact_tool": middleware.CompactTool{}.Requires(),
		"run_notify": NotifyConfig{}.Requires(), "pii": middleware.PII{}.Requires(),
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
		out = append(out, CatalogEntry{Key: key, Title: i18n.T(txt[0]), Hook: txt[1], Description: i18n.T(txt[2]), Requires: req[key],
			Schema: tool.SchemaOf(reflect.New(f.Type.Elem()).Interface())})
	}
	return out
}
