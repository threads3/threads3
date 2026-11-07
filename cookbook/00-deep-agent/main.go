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

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	dir, err := os.MkdirTemp("", "deep-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	m := demo.Model(live,
		fake.Step{Message: demo.Call("c1", "todo_write", `{"todos":[{"content":"draft the haiku","status":"in_progress"}]}`)},
		fake.Step{Message: demo.Call("c2", "write_file", `{"file_path":"/haiku.md","content":"goroutines hum\nchannels carry the spring rain\nthe scheduler naps"}`)},
		fake.Step{Message: demo.Text("我写好了一首关于 Go 的俳句，保存在 /haiku.md。")})

	a, err := deep.New(m,
		deep.WithSystemPrompt("You are a helpful assistant. Save what you write to a file."),
		deep.WithStateDir(dir)) // threads live in dir/deep.db
	if err != nil {
		return err
	}
	defer a.Close()

	// Stream with a range-over-func iterator.
	for ev, err := range a.Stream(ctx, "quickstart", agentkit.Prompt("写一首关于 Go 的俳句并保存")) {
		if err != nil {
			return err
		}
		switch {
		case ev.Kind == agentkit.EventMessage && ev.Message.Role == "user":
			fmt.Fprintf(out, "· %s 完成\n", ev.Message.Content[0].ToolName)
		case ev.Kind == agentkit.EventText:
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
