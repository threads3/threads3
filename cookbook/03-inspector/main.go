// Inspector: an agent pauses for approval on a durable thread; the
// kernel inspector shows its checkpoints, conversation and the pending
// approval, and (read-write) resumes, replays or forks it. Run with
// -serve to open the debugger UI at http://127.0.0.1:7477/.
//
// The inspector reads kernel checkpoints — it serves state graphs and
// workflows, whose persistence they remain. Conversational agent threads
// are converging on the session log (see docs/migration.md): the agent
// below deliberately uses a checkpointer so the inspector has something
// to show, which is the one remaining reason to choose that combination.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/inspect"
	"github.com/threads3/threads3/tool"
)

// build returns an agent whose send_email tool needs approval.
// modelLog records the agent's model calls for the Model I/O tab.
var modelLog = agentkit.NewModelLog(0)

func build(live bool, _ string) (*agentkit.Agent, func() error, error) {
	sv := checkpoint.NewMemory()
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Description: "Send an email", Effect: tool.EffectExternalWrite,
		InputSchema: json.RawMessage(`{"type":"object","properties":{"to":{"type":"string"},"body":{"type":"string"}}}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) { return tool.TextResult("sent", false), nil })
	m := demo.Model(live,
		fake.Step{Message: demo.Call("c1", "send_email", `{"to":"team@example.com","body":"Release is out"}`)},
		fake.Step{Message: demo.Text("The team has been told.")},
		fake.Step{Message: demo.Text("Happy to help with anything else.")}) // a follow-up sent from the UI
	//lint:ignore SA1019 the inspector reads checkpoints — deliberate, see the package comment.
	a, err := agentkit.New(m, agentkit.WithTools(send), agentkit.WithCheckpointer(sv), agentkit.WithModelLog(modelLog),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_email": {}})))
	if err != nil {
		return nil, nil, err
	}
	return a, func() error { return nil }, nil
}

func run(ctx context.Context, live bool, out io.Writer) error {
	dir, err := os.MkdirTemp("", "t330-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	a, closeFn, err := build(live, dir)
	if err != nil {
		return err
	}
	defer closeFn()
	if _, err := a.Invoke(ctx, "release-1", agentkit.Prompt("Tell the team the release is out")); err != nil {
		return err
	}
	// what the debugger UI reads
	srv := httptest.NewServer(inspect.Handler(a.Graph(), inspect.Options{ModelLog: modelLog}))
	defer srv.Close()
	var threads struct{ Threads []string }
	if err := getJSON(srv.URL+"/threads", &threads); err != nil {
		return err
	}
	var st struct {
		Step       int
		Next       []string
		Interrupts []struct{ Node string }
	}
	if err := getJSON(srv.URL+"/threads/release-1/state", &st); err != nil {
		return err
	}
	fmt.Fprintf(out, "threads: %v\npaused at step %d before %v, %d pending approval(s)\n", threads.Threads, st.Step, st.Next, len(st.Interrupts))
	return nil
}

func getJSON(url string, v any) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func main() {
	live := flag.Bool("live", false, "use a real model (needs a provider key)")
	serve := flag.Bool("serve", false, "keep the thread and serve the debugger UI")
	addr := flag.String("addr", "127.0.0.1:7477", "listen address (keep it local)")
	flag.Parse()
	ctx := context.Background()
	if !*serve {
		if err := run(ctx, *live, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	a, closeFn, err := build(*live, "")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer closeFn()
	if _, err := a.Invoke(ctx, "release-1", agentkit.Prompt("Tell the team the release is out")); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	fmt.Printf("debugger UI: http://%s/  (thread release-1: approve or reject the pending send_email in the UI)\n", *addr)
	if err := http.ListenAndServe(*addr, inspect.Handler(a.Graph(), inspect.Options{ModelLog: modelLog})); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
