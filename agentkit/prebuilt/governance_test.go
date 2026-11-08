package prebuilt_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
)

func TestPIIMasksRequestAndReply(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("write to bob@example.com")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.PII(prebuilt.PIIConfig{})))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("my phone is 13812345678"))
	if err != nil {
		t.Fatal(err)
	}
	if sent := reqText(m.Requests()[0]); strings.Contains(sent, "13812345678") || !strings.Contains(sent, "[PHONE]") {
		t.Fatalf("request: %s", sent)
	}
	if res.Text() != "write to [EMAIL]" {
		t.Fatalf("stored reply %q", res.Text())
	}
	if !strings.Contains(agentkit.TextOf(res.Messages[0]), "13812345678") {
		t.Fatal("stored user input was masked")
	}
	blocked := fake.New(fake.Config{Steps: []fake.Step{text("never")}})
	b, _ := agentkit.New(blocked, agentkit.WithMiddleware(prebuilt.PII(prebuilt.PIIConfig{Strategy: "block", BlockMessage: "nope"})))
	if got, err := b.Run(ctx, "mail me at a@b.example"); err != nil || got != "nope" || len(blocked.Requests()) != 0 {
		t.Fatalf("block: %q %v calls=%d", got, err, len(blocked.Requests()))
	}
}

func TestReplyRedactAndCheck(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("price is secret-42"), text("price: 10 USD")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(
		prebuilt.ReplyRedact(prebuilt.RedactRule{Pattern: `secret-\d+`}),
		prebuilt.ReplyCheck(prebuilt.CheckRule{Pattern: `USD`, Must: "match", Feedback: "give the price in USD."})))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("price?"))
	if err != nil || res.Text() != "price: 10 USD" || len(res.Messages) != 2 {
		t.Fatalf("%q %v msgs=%d", res.Text(), err, len(res.Messages))
	}
	if second := reqText(m.Requests()[1]); !strings.Contains(second, "give the price in USD.") {
		t.Fatalf("feedback missing: %s", second)
	}
}

func TestRubricIterates(t *testing.T) {
	grader := fake.New(fake.Config{Steps: []fake.Step{
		text(`{"result":"needs_revision","criteria":[{"name":"has title","passed":false,"gap":"add a title"}]}`),
		text(`{"result":"satisfied","criteria":[{"name":"has title","passed":true}]}`),
	}})
	m := fake.New(fake.Config{Steps: []fake.Step{text("body"), text("# Title\nbody")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.Rubric(prebuilt.RubricConfig{Criteria: []string{"has title"}, Grader: grader})))
	if got, err := a.Run(ctx, "write"); err != nil || got != "# Title\nbody" {
		t.Fatalf("%q %v", got, err)
	}
	if !strings.Contains(reqText(m.Requests()[1]), "add a title") {
		t.Fatal("gap not fed back")
	}
}

func TestKeywordReplyAndRunNotify(t *testing.T) {
	var reports []prebuilt.RunReport
	m := fake.New(fake.Config{Steps: []fake.Step{text("model answer")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(
		prebuilt.KeywordReply(prebuilt.ReplyRule{Pattern: `(?i)opening hours`, Reply: "9-17"}),
		prebuilt.RunNotify(func(_ context.Context, r prebuilt.RunReport) error { reports = append(reports, r); return nil })))
	if got, _ := a.Run(ctx, "Opening hours?"); got != "9-17" || len(m.Requests()) != 0 {
		t.Fatalf("keyword: %q calls=%d", got, len(m.Requests()))
	}
	if got, _ := a.Run(ctx, "something else"); got != "model answer" {
		t.Fatalf("model: %q", got)
	}
	if len(reports) != 2 || reports[0].Answer != "9-17" || reports[1].Answer != "model answer" {
		t.Fatalf("reports: %+v", reports)
	}
}

func TestCompactToolFoldsWithSummarization(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"k", "compact_conversation", `{"summary":"WE DID X"}`}), text("after compaction"), text("next turn")}})
	a, err := agentkit.New(m, agentkit.WithMiddleware(prebuilt.CompactTool(), prebuilt.Summarization(prebuilt.SummarizationConfig{Trigger: 1 << 30})))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("old stuff ORIGINAL-QUESTION")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("continue")); err != nil {
		t.Fatal(err)
	}
	last := reqText(m.Requests()[2])
	if strings.Contains(last, "ORIGINAL-QUESTION") || !strings.Contains(last, "WE DID X") {
		t.Fatalf("not folded: %.400s", last)
	}
	var msgs []schema.Message
	_ = json.Unmarshal([]byte(last), &msgs)
	if len(msgs) == 0 || !strings.Contains(agentkit.TextOf(msgs[0]), "WE DID X") {
		t.Fatal("summary is not first")
	}
}

func TestGovernanceContracts(t *testing.T) {
	for _, mw := range []agentkit.Middleware{
		prebuilt.PII(prebuilt.PIIConfig{}),
		prebuilt.PII(prebuilt.PIIConfig{Strategy: "block"}),
		prebuilt.ReplyRedact(prebuilt.RedactRule{Pattern: "answer"}),
		prebuilt.ReplyCheck(prebuilt.CheckRule{Pattern: "never", Must: "match"}),
		prebuilt.KeywordReply(prebuilt.ReplyRule{Pattern: "weather", Reply: "sunny"}),
		prebuilt.CompactTool(),
	} {
		t.Run(mw.Name(), func(t *testing.T) { mwtest.Check(t, mw) })
	}
}

type rubricCtx struct{ criteria []string }

func TestRubricPerInvocationPersists(t *testing.T) {
	grader := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText,
			Text: `{"result":"satisfied","explanation":"ok","criteria":[{"name":"cites","passed":true}]}`}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText,
			Text: `{"result":"satisfied","explanation":"ok","criteria":[{"name":"cites","passed":true}]}`}}}},
	}})
	m := fake.New(fake.Config{Steps: []fake.Step{text("first [1]"), text("second [2]")}})
	rub := prebuilt.Rubric(prebuilt.RubricConfig{Grader: grader, From: func(ctx context.Context) []string {
		c, _ := agentkit.ContextAs[rubricCtx](ctx)
		return c.criteria
	}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(rub))
	if _, err := a.Invoke(context.Background(), "t", agentkit.Prompt("a"), agentkit.WithContext(rubricCtx{[]string{"cites sources"}})); err != nil {
		t.Fatal(err)
	}
	// second invocation without criteria: the stored ones still grade
	if _, err := a.Invoke(context.Background(), "t", agentkit.Prompt("b")); err != nil {
		t.Fatal(err)
	}
	if n := len(grader.Requests()); n != 2 || !strings.Contains(grader.Requests()[1].Messages[0].Content[0].Text, "cites sources") {
		t.Fatalf("grader calls %d", n)
	}
}
