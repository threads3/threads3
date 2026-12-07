package agentmw_test

import (
	"context"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/mwtest"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/assets/agentmw"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func testRef() assets.Ref {
	data := []byte("prompt")
	return assets.Ref{Kind: "prompt", Name: "system", Version: "7", Digest: assets.Digest(data)}
}

func TestMiddlewareContract(t *testing.T) {
	mwtest.Check(t, agentmw.New(testRef()))
}

func TestRuntimeRecordsRefsOnEveryModelResponse(t *testing.T) {
	ctx := context.Background()
	step := func(text string) fake.Step {
		return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{step("one"), step("two")}})
	store := log.NewMemory()
	ref := testRef()
	a, err := agent.New(agent.Config{Model: fm, Store: store, Middleware: []agent.Middleware{agentmw.New(ref)}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	res, err = a.Invoke(ctx, res.Thread, agent.Prompt("second"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := store.Open(ctx, res.Thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	entries, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, e := range entries {
		if !agentmw.RecordEntry.Is(e) {
			continue
		}
		count++
		rec, err := agentmw.RecordEntry.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.Refs) != 1 || rec.Refs[0] != ref {
			t.Fatalf("refs = %#v", rec.Refs)
		}
	}
	if count != 2 {
		t.Fatalf("asset entries = %d", count)
	}
}

func TestMiddlewareRejectsNonExactRefs(t *testing.T) {
	mw := agentmw.New(assets.Ref{Kind: "prompt", Name: "system", Version: "latest"})
	next := agent.ModelHandler(func(context.Context, *agent.ModelRequest) (*agent.ModelResponse, error) {
		return &agent.ModelResponse{}, nil
	})
	if _, err := mw.(agent.ModelWrapper).WrapModel(next)(context.Background(), &agent.ModelRequest{}); err == nil {
		t.Fatal("expected exactness error")
	}
}

func TestValidateRefsRejectsConflictingDigests(t *testing.T) {
	a := testRef()
	b := a
	b.Digest = assets.Digest([]byte("other"))
	if err := agentmw.ValidateRefs([]assets.Ref{a, b}); err == nil {
		t.Fatal("expected conflicting digest error")
	}
}
