// Session log showcase: the append-only log as the conversation's truth.
// Three capabilities no snapshot checkpoint can offer, all offline:
//
//  1. Durable continuity — the agent is reassembled (a "process restart")
//     on the same JSONL store and the thread continues with full context.
//  2. Branching — session.Fork copies the thread at any entry; the fork
//     is a full execution state, so chatting on its id continues the
//     conversation from that point while the original branch is untouched.
//  3. Audit — session.Load shows exactly what the model saw, because the
//     messages ARE the log (not a projection of hidden state).
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/session"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	dir, err := os.MkdirTemp("", "sessionlog-demo")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	store := session.NewJSONL(filepath.Join(dir, "sessions"))

	agent := func(steps ...fake.Step) (*deep.Agent, error) {
		return deep.New(demo.Model(live, steps...),
			deep.WithName("support"),
			deep.WithSystemPrompt("You are a support agent. Answer briefly."),
			deep.WithSessionStore(store),
			deep.WithoutGeneralPurpose(),
		)
	}

	// 1. First turn: the user asks about export.
	a, err := agent(fake.Reply("Export with `threads3 export`. Formats: json, csv."))
	if err != nil {
		return err
	}
	const thread = "support-main"
	res, err := a.Chat(ctx, thread, "How do I export my data?")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "turn 1: %s\n", oneLine(res.Text()))
	a.Close()

	// Remember where the first turn ended — the branch point below.
	rh, err := store.Open(ctx, thread, session.ReadOnly)
	if err != nil {
		return err
	}
	forkAt := rh.Leaf()
	rh.Close()

	// 2. "Process restart": a freshly assembled agent on the same store
	// continues the thread with the whole conversation.
	a2, err := agent(fake.Reply("Yes — csv keeps formulas as text."))
	if err != nil {
		return err
	}
	res, err = a2.Chat(ctx, thread, "Does csv keep formulas?")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "turn 2 (after restart): %s\n", oneLine(res.Text()))
	a2.Close()

	// 3. Branch from the end of turn 1: what if the follow-up had been a
	// different question? The fork is a complete execution state — chat on
	// its session id and the conversation continues from there.
	fh, err := store.Open(ctx, thread, session.ReadOnly)
	if err != nil {
		return err
	}
	const branch = "support-branch"
	bh, err := session.Fork(ctx, store, fh, forkAt, session.Header{ID: branch})
	fh.Close()
	if err != nil {
		return err
	}
	bh.Close()
	a3, err := agent(fake.Reply("Import with `threads3 import`."))
	if err != nil {
		return err
	}
	res, err = a3.Chat(ctx, branch, "And how do I import?")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "branch: %s\n", oneLine(res.Text()))
	a3.Close()

	// 4. Audit: the log shows exactly what the model saw on each branch —
	// the original branch never learned about the import question.
	for _, id := range []string{thread, branch} {
		h, err := store.Open(ctx, id, session.ReadOnly)
		if err != nil {
			return err
		}
		v, err := session.Load(ctx, h)
		h.Close()
		if err != nil {
			return err
		}
		var roles []byte
		for _, m := range v.Messages {
			roles = append(roles, byte(m.Role[0]), ' ')
		}
		fmt.Fprintf(out, "audit %s: %d messages (%s)\n", id, len(v.Messages), roles)
	}
	return nil
}

func oneLine(s string) string {
	for i, r := range s {
		if r == '\n' {
			return s[:i]
		}
	}
	return s
}

func main() {
	live := flag.Bool("live", false, "use a real provider from the environment")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
