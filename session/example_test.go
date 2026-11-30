package session_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
)

func text(role schema.Role, s string) session.Entry {
	return session.Message.MustNew(schema.Message{Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: s}}})
}

// A session is a tree: compaction and branching append entries, the model
// context is derived from the active branch, and nothing is rewritten.
func Example() {
	ctx := context.Background()
	st := session.NewMemory() // or session.NewJSONL(dir)
	h, _ := st.Create(ctx, session.Header{ID: "demo"})
	defer h.Close()

	es, _ := h.Append(ctx,
		text(schema.RoleUser, "Plan a trip to Oslo"),
		text(schema.RoleAssistant, "Day 1: museums. Day 2: fjords."),
		text(schema.RoleUser, "Make day 2 cheaper"),
		text(schema.RoleAssistant, "Day 2: city walk."))
	h.Append(ctx, session.Compaction.MustNew(session.CompactionData{
		Summary: "Trip to Oslo planned; day 2 made cheaper.", FirstKept: es[2].ID}))
	h.Flush(ctx) // the durability barrier

	v, _ := session.Load(ctx, h)
	for _, m := range v.Messages {
		fmt.Printf("%s: %s\n", m.Role, schema.Text(m.Content))
	}

	// Branch from the first answer: the other branch stays in the log.
	h.SetLeaf(es[1].ID)
	h.Append(ctx, text(schema.RoleUser, "Add a day 3"))
	v, _ = session.Load(ctx, h)
	all, _ := session.All(ctx, h)
	fmt.Println(len(v.Messages), "messages on this branch,", len(all), "entries in the log")
	// Output:
	// user: Trip to Oslo planned; day 2 made cheaper.
	// user: Make day 2 cheaper
	// assistant: Day 2: city walk.
	// 3 messages on this branch, 6 entries in the log
}
