package main

// `threads3 inspect` — read the kernel threads of a local checkpoint file
// (deep agents' <stateDir>/deep.db by default): list threads, show a
// thread's state at any checkpoint, its history, or serve them read-only
// over HTTP (kernel/inspect) for a debugging UI.

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/sqlite"
	"github.com/threads3/framework/kernel/inspect"
)

func inspectCmd(args []string, stateDir string) {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	db := fs.String("db", filepath.Join(stateDir, "deep.db"), "checkpoint file (SQLite)")
	cpID := fs.String("checkpoint", "", "state at this checkpoint (time travel)")
	limit := fs.Int("limit", 20, "max threads / history entries")
	addr := fs.String("addr", "127.0.0.1:7477", "serve: listen address (keep it local)")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: threads3 inspect threads|state|history|serve [flags] [thread]")
		fs.PrintDefaults()
	}
	if len(args) == 0 {
		fs.Usage()
		os.Exit(2)
	}
	sub, rest := args[0], args[1:]
	_ = fs.Parse(rest)
	if _, err := os.Stat(*db); err != nil {
		fatal(fmt.Errorf("inspect: %w", err))
	}
	sv, err := sqlite.Open(*db)
	if err != nil {
		fatal(err)
	}
	defer sv.Close()
	// Reading needs no node code: a placeholder graph over the saver
	// resolves checkpoints, records and pending interrupts.
	r, err := kernel.New().AddNode("inspect", func(context.Context, kernel.State) (*kernel.Command, error) {
		return nil, errors.New("inspect is read-only")
	}).AddEdge(kernel.START, "inspect").Compile(kernel.WithCheckpointer(sv))
	if err != nil {
		fatal(err)
	}
	ctx := context.Background()
	thread := func() string {
		if fs.NArg() != 1 {
			fatal(fmt.Errorf("inspect %s: give one thread id", sub))
		}
		return fs.Arg(0)
	}
	switch sub {
	case "threads":
		ids, err := sv.Threads(ctx, *limit)
		if err != nil {
			fatal(err)
		}
		for _, id := range ids {
			fmt.Println(id)
		}
	case "state":
		s, err := r.GetState(ctx, kernel.Thread(thread()).At(*cpID))
		if err != nil {
			fatal(err)
		}
		printJSON(map[string]any{"checkpoint_id": s.CheckpointID, "parent_id": s.ParentID, "step": s.Step, "next": s.Next,
			"interrupts": s.Interrupts, "values": s.State.Values(), "created_at": s.CreatedAt})
	case "history":
		snaps, err := r.History(ctx, thread(), *limit)
		if err != nil {
			fatal(err)
		}
		for _, s := range snaps {
			fmt.Printf("%s  step %-3d  next %-24v  %s  interrupts %d\n", s.CheckpointID, s.Step, s.Next,
				s.CreatedAt.Format("2006-01-02 15:04:05"), len(s.Interrupts))
		}
	case "serve":
		fmt.Printf("inspecting %s read-only: debugger UI at http://%s/ (JSON API: /threads, /threads/{id}/state, /threads/{id}/history)\n", *db, *addr)
		srv := &http.Server{Addr: *addr, Handler: inspect.Handler(r, inspect.Options{ReadOnly: true, Saver: sv})}
		fatal(srv.ListenAndServe())
	default:
		fs.Usage()
		os.Exit(2)
	}
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		fatal(err)
	}
}
