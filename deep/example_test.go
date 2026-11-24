package deep_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func Example() {
	// With a real model: a, err := deep.Open("anthropic:claude-sonnet-4-5", ...)
	m := fake.Script(
		fake.Call("write_file", map[string]any{"file_path": "/notes.md", "content": "# Findings\n"}),
		fake.Reply("Saved my findings to /notes.md."),
	)
	a, err := deep.New(m,
		deep.WithSystemPrompt("You are a research assistant."),
		deep.InMemory()) // explicit in-memory threads (the default unless WithCheckpointer / WithStore is set)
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

// A tool under human approval pauses the conversation; Approve resumes it
// and the tool runs exactly once.
func ExampleWithInterruptOn() {
	deploy := tool.Write("deploy", "Deploy a version", func(ctx context.Context, in struct {
		Version string `json:"version"`
	}) (string, error) {
		return "deployed " + in.Version, nil
	})
	m := fake.Script(fake.Call("deploy", map[string]any{"version": "v1.4"}), fake.Reply("v1.4 is live."))
	a, err := deep.New(m, deep.InMemory(), deep.WithTools(deploy), deep.WithInterruptOn("deploy"))
	if err != nil {
		panic(err)
	}
	defer a.Close()

	ctx := context.Background()
	res, _ := a.Chat(ctx, "release-42", "Ship v1.4")
	fmt.Println("waiting for approval:", res.Interrupted())
	res, _ = a.Approve(ctx, "release-42", res)
	fmt.Println(res.Text())
	// Output:
	// waiting for approval: true
	// v1.4 is live.
}

// The main agent delegates to a specialist with the task tool; the
// sub-agent works in a thread of its own and reports back.
func ExampleWithSubAgents() {
	reviewer := fake.Script(fake.Reply("The changelog misses the breaking change."))
	m := fake.Script(
		fake.Call("task", map[string]any{"description": "Review CHANGELOG.md", "subagent_type": "reviewer"}),
		fake.Reply("Review done: one breaking change is missing."),
	)
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithSubAgents(deep.SubAgent{Name: "reviewer", Description: "Reviews changelogs", SystemPrompt: "Be strict.", Model: reviewer}))
	if err != nil {
		panic(err)
	}
	defer a.Close()
	for ev, err := range deep.ByTask(a.StreamChat(context.Background(), "", "Review the release")) {
		if err != nil {
			panic(err)
		}
		if ev.Event.Kind == deep.EventText && ev.Task == "" {
			fmt.Print(ev.Event.Text)
		}
	}
	fmt.Println()
	// Output:
	// Review done: one breaking change is missing.
}
