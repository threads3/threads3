// Kernel graph: a typed struct state with reducer tags, a map-reduce fan
// out (Send), a human-in-the-loop Interrupt, and crash-safe resume — the
// LangGraph StateGraph model in Go. Compile with a checkpointer and serve
// kernel/inspect's Handler on the compiled graph for the local debugger
// UI (checkpoint timeline, state diffs, approvals, replay & fork).
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"iter"
	"os"
	"strings"

	"github.com/threads3/threads3/kernel"
)

type State struct {
	Topics   []string `json:"topics"`
	Topic    string   `json:"topic"`                  // Send overlay: one per task
	Drafts   []string `json:"drafts" reduce:"append"` // parallel writes fold
	Approved string   `json:"approved"`
}

func run(ctx context.Context, _ bool, out io.Writer) error {
	g := kernel.NewStateGraph[State]().
		AddNode("draft", func(_ context.Context, s State) (State, error) {
			return State{Drafts: []string{"a paragraph on " + s.Topic}}, nil
		}).
		AddNode("review", func(ctx context.Context, s State) (State, error) {
			verdict, err := kernel.InterruptAs[string](ctx, fmt.Sprintf("review %d drafts", len(s.Drafts)))
			if err != nil {
				return State{}, err // pause: returned as is
			}
			return State{Approved: verdict}, nil
		}).
		AddSendEdges(kernel.START, func(s State) iter.Seq2[string, State] {
			return func(yield func(string, State) bool) {
				for _, t := range s.Topics {
					if !yield("draft", State{Topic: t}) {
						return
					}
				}
			}
		}).
		AddEdge("draft", "review")

	r, err := g.Compile() // add kernel.WithCheckpointer(sqlite) for durable threads
	if err != nil {
		return err
	}
	thread := kernel.Thread("article-1")
	s, pending, err := r.Run(ctx, thread, r.Input(State{Topics: []string{"goroutine", "channel", "select"}}))
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "drafts: %s\n", strings.Join(s.Drafts, " / "))
	fmt.Fprintf(out, "paused: %s\n", pending[0].Value)

	s, _, err = r.Run(ctx, thread, kernel.Resume("looks good"))
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "approved: %s\n", s.Approved)

	hist, _ := r.History(ctx, "article-1", 0)
	fmt.Fprintf(out, "checkpoints: %d\n", len(hist))
	return nil
}

func main() {
	live := flag.Bool("live", false, "unused (no model)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
