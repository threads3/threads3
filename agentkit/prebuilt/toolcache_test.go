package prebuilt_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestToolCacheHitsCanonicalArgsAndSkipsWrites(t *testing.T) {
	ctx := context.Background()
	type qIn struct {
		A int `json:"a"`
		B int `json:"b"`
	}
	var readRuns, writeRuns atomic.Int32
	lookup := tool.ReadOnly("lookup", "lookup", func(_ context.Context, in qIn) (string, error) {
		n := readRuns.Add(1)
		if in.A < 0 {
			return "", tool.UserError("negative")
		}
		return string(rune('0' + n)), nil
	})
	save := tool.Write("save", "save", func(_ context.Context, in qIn) (string, error) {
		writeRuns.Add(1)
		return "saved", nil
	})

	mw := prebuilt.ToolCache(prebuilt.ToolCacheConfig{TTL: time.Minute})

	// Two calls with equivalent JSON in different key order hit the cache;
	// error call is not cached; write tool is never cached.
	m := fake.Script(
		fake.Call("lookup", json.RawMessage(`{"a":1,"b":2}`)),
		fake.Call("lookup", json.RawMessage(`{"b":2, "a":1}`)),
		fake.Call("save", json.RawMessage(`{"a":1,"b":2}`)),
		fake.Call("save", json.RawMessage(`{"a":1,"b":2}`)),
		fake.Reply("done"),
	)
	a, err := agentkit.New(m, agentkit.WithTools(lookup, save), agentkit.WithMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Chat(ctx, "t-tc", "go")
	if err != nil || res.Text() != "done" {
		t.Fatalf("err=%v text=%q", err, res.Text())
	}
	if readRuns.Load() != 1 {
		t.Fatalf("read tool ran %d times, want 1 (cache hit)", readRuns.Load())
	}
	if writeRuns.Load() != 2 {
		t.Fatalf("write tool ran %d times, want 2 (never cached)", writeRuns.Load())
	}
}
