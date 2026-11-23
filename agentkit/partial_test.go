package agentkit_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func TestParsePartialJSON(t *testing.T) {
	type card struct {
		Title string   `json:"title"`
		Score int      `json:"score"`
		Tags  []string `json:"tags"`
	}
	c, ok := agentkit.ParsePartialJSON[card](`{"title":"Go 1.25`)
	if !ok || c.Title != "Go 1.25" {
		t.Fatalf("partial string: ok=%v %+v", ok, c)
	}
	c, ok = agentkit.ParsePartialJSON[card](`{"title":"Go","score":95,"tags":["fast","dur`)
	if !ok || c.Title != "Go" || c.Score != 95 || len(c.Tags) != 2 || c.Tags[1] != "dur" {
		t.Fatalf("partial array: ok=%v %+v", ok, c)
	}
	c, ok = agentkit.ParsePartialJSON[card](`{"title":"Go","sco`)
	if !ok || c.Title != "Go" {
		t.Fatalf("dangling key: ok=%v %+v", ok, c)
	}
	c, ok = agentkit.ParsePartialJSON[card]("```json\n{\"title\":\"Fenced\",\"score\":10}")
	if !ok || c.Title != "Fenced" || c.Score != 10 {
		t.Fatalf("fenced partial: ok=%v %+v", ok, c)
	}
}

type chunkedStreamModel struct {
	chunks []model.StreamEvent
	final  *schema.Message
}

func (m chunkedStreamModel) Info() model.Info { return model.Info{Provider: "fake", Model: "stream"} }
func (m chunkedStreamModel) Capabilities() model.Capabilities {
	return model.Capabilities{Tools: true, StructuredOutput: true}
}
func (m chunkedStreamModel) Stream(ctx context.Context, _ *model.Request) (model.Stream, error) {
	return model.NewStream(ctx, func(_ context.Context, emit func(model.StreamEvent) error) (*schema.Message, error) {
		for _, ev := range m.chunks {
			if err := emit(ev); err != nil {
				return nil, err
			}
		}
		return m.final, nil
	}), nil
}

func TestStreamOutputIncrementalAndComplete(t *testing.T) {
	type forecast struct {
		City    string `json:"city"`
		Summary string `json:"summary"`
	}
	finalJSON := `{"city":"Oslo","summary":"Clear skies"}`
	m := chunkedStreamModel{
		chunks: []model.StreamEvent{
			{Type: model.EventTextDelta, Delta: `{"city":"Os`},
			{Type: model.EventTextDelta, Delta: `lo","summary":"Clear`},
			{Type: model.EventTextDelta, Delta: ` skies"}`},
		},
		final: &schema.Message{
			ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: finalJSON}},
		},
	}
	a, err := agentkit.New(m, agentkit.WithOutput[forecast]())
	if err != nil {
		t.Fatal(err)
	}

	var partials []agentkit.PartialOutput[forecast]
	for p, err := range agentkit.StreamOutput[forecast](context.Background(), a, "t-part", agentkit.Prompt("weather")) {
		if err != nil {
			t.Fatal(err)
		}
		partials = append(partials, p)
	}
	if len(partials) < 2 {
		t.Fatalf("expected incremental partial updates, got %+v", partials)
	}
	if partials[0].Value.City != "Os" || partials[0].Complete {
		t.Fatalf("first partial: %+v", partials[0])
	}
	last := partials[len(partials)-1]
	if !last.Complete || last.Value.City != "Oslo" || last.Value.Summary != "Clear skies" {
		t.Fatalf("final partial: %+v", last)
	}

	// Also works with tool-based respond delta streaming.
	m2 := chunkedStreamModel{
		chunks: []model.StreamEvent{
			{Type: model.EventToolCallDelta, Index: 0, ToolCallID: "c1", ToolName: "respond", Delta: `{"city":"Tokyo"`},
			{Type: model.EventToolCallDelta, Index: 0, Delta: `,"summary":"Sunny"}`},
		},
		final: &schema.Message{
			ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "respond", Input: json.RawMessage(`{"city":"Tokyo","summary":"Sunny"}`)}},
		},
	}
	a2, err := agentkit.New(m2, agentkit.WithOutput[forecast]())
	if err != nil {
		t.Fatal(err)
	}
	var p2 []agentkit.PartialOutput[forecast]
	for p, err := range agentkit.StreamOutput[forecast](context.Background(), a2, "t-part2", agentkit.Prompt("weather")) {
		if err != nil {
			t.Fatal(err)
		}
		p2 = append(p2, p)
	}
	if len(p2) < 2 || !p2[len(p2)-1].Complete || p2[len(p2)-1].Value.City != "Tokyo" {
		t.Fatalf("tool respond partials: %+v", p2)
	}
}
