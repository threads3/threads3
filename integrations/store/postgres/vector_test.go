package postgres_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/threads3/framework/integrations/store/postgres"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/kernel/kvstore/storekv"
)

// axisEmbedder maps "item <n>" to a unit vector pointing at angle n.
type axisEmbedder struct{ calls int }

func (a *axisEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	a.calls++
	out := make([][]float32, len(texts))
	for i, t := range texts {
		var n int
		fmt.Sscanf(t, "item %d", &n)
		out[i] = []float32{float32(n), 1000 - float32(n), 1}
	}
	return out, nil
}

// With pgvector the nearest items come from the database (more items
// than the candidate limit) and rank like the in-process search.
func TestKernelStoreVectorSearch(t *testing.T) {
	st, _ := pgStore(t)
	if !st.(*postgres.Store).VectorSearch() {
		t.Skip("pgvector not installed")
	}
	emb := &axisEmbedder{}
	kv := storekv.New(st, "s1", &kvstore.Index{Embed: emb, Fields: []string{"text"}})
	ctx := context.Background()
	for n := range 300 {
		if err := kv.Put(ctx, []string{"u"}, fmt.Sprint(n), map[string]any{"text": fmt.Sprintf("item %d", n)}); err != nil {
			t.Fatal(err)
		}
	}
	emb.calls = 0
	got, err := kv.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "item 1000", Limit: 3})
	if err != nil || len(got) != 3 || got[0].Key != "299" || got[1].Key != "298" || got[2].Key != "297" {
		t.Fatalf("nearest: %v %v", keysOf(got), err)
	}
	if emb.calls != 1 {
		t.Fatalf("query embedded %d times", emb.calls)
	}
}

func keysOf(items []kvstore.Item) []string {
	var out []string
	for _, it := range items {
		out = append(out, it.Key)
	}
	return out
}
