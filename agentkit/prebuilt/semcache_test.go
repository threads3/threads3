package prebuilt_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel/kvstore"
)

type toyEmbedder struct{}

func (toyEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, s := range texts {
		s = strings.ToLower(s)
		var v [3]float32
		if strings.Contains(s, "refund") || strings.Contains(s, "return") {
			v[0] = 1
		}
		if strings.Contains(s, "shipping") {
			v[1] = 1
		}
		if v[0] == 0 && v[1] == 0 {
			v[2] = 1
		}
		out[i] = v[:]
	}
	return out, nil
}

func TestSemanticCacheServesSimilarPromptWithoutCallingModel(t *testing.T) {
	ctx := context.Background()
	st := kvstore.NewMemory(&kvstore.Index{Embed: toyEmbedder{}})
	mw := prebuilt.SemanticCache(prebuilt.SemanticCacheConfig{
		Store:     st,
		Threshold: 0.9,
		TTL:       time.Hour,
	})
	m := fake.Script(
		fake.Reply("Refunds are processed within 5 business days."),
		fake.Reply("Shipping takes 2 days."),
	)
	a, err := agentkit.New(m, agentkit.WithMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}

	// First prompt misses cache and populates store.
	res1, err := a.Chat(ctx, "t1", "How long do refunds take?")
	if err != nil || !strings.Contains(res1.Text(), "5 business days") {
		t.Fatalf("first: %v %q", err, res1.Text())
	}
	// Semantically equivalent phrasing hits cache -> model not called a second time.
	res2, err := a.Chat(ctx, "t2", "What is your return policy?")
	if err != nil || !strings.Contains(res2.Text(), "5 business days") {
		t.Fatalf("cached: %v %q", err, res2.Text())
	}
	if len(m.Requests()) != 1 {
		t.Fatalf("model called %d times, want 1 (semantic hit)", len(m.Requests()))
	}
	// Unrelated topic misses cache and calls model.
	res3, err := a.Chat(ctx, "t3", "How fast is shipping?")
	if err != nil || !strings.Contains(res3.Text(), "2 days") {
		t.Fatalf("third: %v %q", err, res3.Text())
	}
	if len(m.Requests()) != 2 {
		t.Fatalf("model called %d times, want 2", len(m.Requests()))
	}
}
