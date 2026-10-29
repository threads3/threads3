package runtime

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// eventLog is a store whose only working method is ReadEvents.
type eventLog struct {
	store.Store
	evs  []schema.Event
	read int // events returned in total
}

func (l *eventLog) ReadEvents(ctx context.Context, q store.EventQuery) ([]schema.Event, error) {
	var out []schema.Event
	for _, ev := range l.evs {
		if ev.RunID == q.RunID && ev.Seq > q.AfterSeq {
			out = append(out, ev)
			if q.Limit > 0 && len(out) == q.Limit {
				break
			}
		}
	}
	l.read += len(out)
	return out, nil
}

func (l *eventLog) add(typ string, data any) {
	b, _ := json.Marshal(data)
	l.evs = append(l.evs, schema.Event{RunID: "r1", Seq: int64(len(l.evs) + 1), Type: typ, Data: b})
}

func TestStateCacheReadsOnlyNewEvents(t *testing.T) {
	l := &eventLog{}
	for i := 0; i < 600; i++ {
		l.add(schema.EventMessageDelta, map[string]int{"i": i})
	}
	l.add(schema.EventMiddlewareState, StateWrite{Middleware: "m", Key: "k", Value: json.RawMessage(`1`)})
	var c stateCache
	if ws := c.writes(context.Background(), l, "", "r1"); len(ws) != 1 || l.read != 601 {
		t.Fatalf("first load: %d writes, %d events read", len(ws), l.read)
	}
	if ws := c.writes(context.Background(), l, "", "r1"); len(ws) != 1 || l.read != 601 {
		t.Fatalf("a second load must read nothing: %d events read", l.read)
	}
	l.add(schema.EventMiddlewareState, StateWrite{Middleware: "m", Key: "k", Value: json.RawMessage(`2`)})
	ws := c.writes(context.Background(), l, "", "r1")
	if len(ws) != 2 || string(ws[1].Value) != "2" || l.read != 602 {
		t.Fatalf("new write: %d writes, %d events read", len(ws), l.read)
	}
	// callers get a copy
	ws[0].Key = "changed"
	if c.writes(context.Background(), l, "", "r1")[0].Key != "k" {
		t.Fatal("cached writes must not be shared")
	}
}
