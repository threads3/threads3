package prebuilt

import (
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// The estimate follows the provider's reported input tokens, within the
// clamp; without usage it is the plain heuristic.
func TestEstimateTokensCalibratesOnUsage(t *testing.T) {
	user := func(s string) schema.Message {
		return schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
	}
	reply := func(u *schema.Usage) schema.Message {
		return schema.Message{Role: schema.RoleAssistant, Usage: u, Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}
	}
	msgs := []schema.Message{user(strings.Repeat("word ", 400)), reply(nil), user("next")}
	r := &agentkit.ModelRequest{}
	plain := estimateTokens(r, msgs)
	if plain != estimateTokens(nil, msgs) {
		t.Fatalf("no usage: %d vs %d", plain, estimateTokens(nil, msgs))
	}
	prefix := estimateTokens(nil, msgs[:1])
	at := func(actual int64) int {
		m := append([]schema.Message(nil), msgs...)
		m[1] = reply(&schema.Usage{InputTokens: actual, Known: true})
		return estimateTokens(r, m)
	}
	if got := at(int64(prefix) * 11 / 10); got <= plain || got > plain*12/10 {
		t.Fatalf("10%% more reported: %d (plain %d)", got, plain)
	}
	if got := at(int64(prefix) * 5); got != int(float64(plain)*maxUsageScale) {
		t.Fatalf("clamped up: %d (plain %d)", got, plain)
	}
	if got := at(1); got != int(float64(plain)*minUsageScale) {
		t.Fatalf("clamped down: %d (plain %d)", got, plain)
	}
	m := append([]schema.Message(nil), msgs...)
	m[1] = reply(&schema.Usage{InputTokens: 999999})
	if estimateTokens(r, m) != plain {
		t.Fatal("unknown usage scaled the estimate")
	}
}

type countingModel struct {
	model.Model
	seen *model.Request
}

func (c *countingModel) EstimateTokens(req *model.Request) int64 { c.seen = req; return 4242 }

// A model with its own tokenizer counts instead of the heuristic.
func TestEstimateTokensUsesTheModelsCounter(t *testing.T) {
	cm := &countingModel{Model: fake.New(fake.Config{})}
	msgs := []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}
	if got := estimateTokens(&agentkit.ModelRequest{Model: cm, System: "sys"}, msgs); got != 4242 || cm.seen.System != "sys" || len(cm.seen.Messages) != 1 {
		t.Fatalf("%d %+v", got, cm.seen)
	}
}
