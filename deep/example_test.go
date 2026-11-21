package deep_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
)

func Example() {
	// With a real model: a, err := deep.Open("anthropic:claude-sonnet-4-5", ...)
	m := fake.Script(
		fake.Call("write_file", map[string]any{"file_path": "/notes.md", "content": "# Findings\n"}),
		fake.Reply("Saved my findings to /notes.md."),
	)
	a, err := deep.New(m,
		deep.WithSystemPrompt("You are a research assistant."),
		deep.InMemory()) // default: durable SQLite threads in .threads3/deep.db
	if err != nil {
		panic(err)
	}
	defer a.Close()

	res, _ := a.Chat(context.Background(), "research-1", "Research Go generics and keep notes")
	fmt.Println(res.Text())
	fmt.Printf("%q\n", deep.Files.Get(res.State)["/notes.md"].Content)
	// Output:
	// Saved my findings to /notes.md.
	// "# Findings\n"
}
