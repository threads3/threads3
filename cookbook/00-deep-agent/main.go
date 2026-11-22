// Deep agent quickstart: one call gives planning, files, sub-agents,
// summarization and durable SQLite threads (compare Deep Agents'
// create_deep_agent). Fake model by default; -live uses a real provider
// (deep.Open("anthropic:claude-sonnet-4-5") picks one by string).
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	dir, err := os.MkdirTemp("", "deep-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	m := demo.Model(live,
		fake.Call("todo_write", map[string]any{"todos": []map[string]string{{"content": "draft the haiku", "status": "in_progress"}}}),
		fake.Call("write_file", map[string]any{"file_path": "/haiku.md", "content": "goroutines hum\nchannels carry the spring rain\nthe scheduler naps"}),
		fake.Reply("I wrote a haiku about Go and saved it to /haiku.md."))

	a, err := deep.New(m,
		deep.WithSystemPrompt("You are a helpful assistant. Save what you write to a file."),
		deep.WithStateDir(dir)) // threads live in dir/deep.db
	if err != nil {
		return err
	}
	defer a.Close()

	// Stream with a range-over-func iterator.
	for ev, err := range a.StreamChat(ctx, "quickstart", "Write a haiku about Go and save it") {
		if err != nil {
			return err
		}
		switch ev.Kind {
		case deep.EventToolResult:
			fmt.Fprintf(out, "· %s done\n", ev.Tool.Name)
		case deep.EventText:
			fmt.Fprint(out, ev.Text)
		}
	}
	fmt.Fprintln(out)

	snap, err := a.State(ctx, "quickstart")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "files: %v\n", keys(deep.Files.Get(snap.State)))
	fmt.Fprintf(out, "plan: %v\n", deep.Todos.Get(snap.State))
	return nil
}

func keys[V any](m map[string]V) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
