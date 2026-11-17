package rag

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/threads3/framework/i18n"
)

// Query rewrite (coreference resolution + expansion before searching): the
// prompt a host sends its model and the parse of the model's JSON answer.

// Turn is one exchange of the conversation a query follows.
type Turn struct {
	User      string `json:"user"`
	Assistant string `json:"assistant,omitempty"`
}

// MaxExpansions bounds the alternative phrasings a rewrite returns.
const MaxExpansions = 2

// RewritePrompt asks a model to make query self-contained given history
// (and, with expand, up to MaxExpansions phrasings), answering JSON
// {"query", "expansions"} (ParseRewrite).
func RewritePrompt(history []Turn, query string, expand bool) string {
	var b strings.Builder
	b.WriteString(i18n.T("You rewrite questions for knowledge-base search. Using the conversation history, rewrite the user's latest question as a complete question that can be searched on its own: resolve pronouns and omitted subjects and objects; do not answer it and do not add anything the conversation does not say; return a question that is already complete unchanged."))
	if expand {
		b.WriteString(i18n.Sprintf("Also give at most %d search phrasings with the same meaning in other words.", MaxExpansions))
	}
	b.WriteString(i18n.T("Output only JSON: {\"query\": \"the rewritten question\", \"expansions\": [\"phrasing\", …]}"))
	b.WriteString("\n\n")
	if len(history) > 0 {
		b.WriteString(i18n.T("Conversation history:") + "\n")
		for _, t := range history {
			b.WriteString(i18n.Sprintf("User: %s", clipText(t.User, 500)) + "\n")
			if t.Assistant != "" {
				b.WriteString(i18n.Sprintf("Assistant: %s", clipText(t.Assistant, 800)) + "\n")
			}
		}
		b.WriteString("\n")
	}
	b.WriteString(i18n.Sprintf("Latest question: %s", clipText(query, 1000)))
	return b.String()
}

// ParseRewrite reads the model's answer to RewritePrompt: the rewritten
// query (original when empty) and the distinct expansions (with expand).
func ParseRewrite(out, original string, expand bool) (string, []string, error) {
	i, j := strings.Index(out, "{"), strings.LastIndex(out, "}")
	if i < 0 || j < i {
		return "", nil, i18n.Errorf("the query rewrite output is not JSON")
	}
	var v struct {
		Query      string   `json:"query"`
		Expansions []string `json:"expansions"`
	}
	if err := json.Unmarshal([]byte(out[i:j+1]), &v); err != nil {
		return "", nil, i18n.Errorf("the query rewrite output is not valid JSON")
	}
	q := clipText(v.Query, 500)
	if q == "" {
		q = original
	}
	var ex []string
	if expand {
		for _, e := range v.Expansions {
			e = clipText(e, 500)
			if e != "" && e != q && e != original && !slices.Contains(ex, e) && len(ex) < MaxExpansions {
				ex = append(ex, e)
			}
		}
	}
	return q, ex, nil
}

func clipText(s string, n int) string {
	s = strings.TrimSpace(s)
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}
