package main

// `threads3 memory ls|rm` — inspect and delete long-term memory entries
// without opening an engine (reads the store directly so a running
// session holding the flock doesn't block inspection).

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/internal/configdir"
	"github.com/threads3/framework/memory"
)

// memoryStore builds the same Router local.Open wires: project entries
// from <stateDir>/state.db, user entries from <configDir>/memories.json.
func memoryStore(stateDir string) (memory.Store, func(), error) {
	var userStore memory.Store
	if dir := configdir.Dir(); dir != "" {
		userStore = memory.NewFileStore(
			filepath.Join(dir, "memories.json"), memory.KindUser)
	}
	var project memory.Store
	closeFn := func() {}
	dbPath := filepath.Join(stateDir, "state.db")
	if _, err := os.Stat(dbPath); err == nil {
		st, err := sqlite.Open(dbPath)
		if err != nil {
			return nil, nil, err
		}
		project = memory.NewProjectStore(st, "")
		closeFn = func() { st.Close() }
	}
	return &memory.Router{Project: project, User: userStore}, closeFn, nil
}

func memoryCmd(args []string, stateDir string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: threads3 memory ls [--kind project|user] | rm <id>")
		os.Exit(2)
	}
	ctx := context.Background()
	switch args[0] {
	case "ls":
		kind := ""
		for i := 1; i < len(args); i++ {
			if args[i] == "--kind" && i+1 < len(args) {
				kind = args[i+1]
				i++
			}
		}
		st, closeFn, err := memoryStore(stateDir)
		if err != nil {
			fatal(err)
		}
		defer closeFn()
		entries, err := st.List(ctx, kind)
		if err != nil {
			fatal(err)
		}
		for _, e := range entries {
			fmt.Printf("%s  %-7s  %s  %s\n", e.ID, e.Kind,
				e.CreatedAt.Format(time.DateOnly), e.Content)
		}
		if len(entries) == 0 {
			fmt.Println("no memories")
		}
	case "rm":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "usage: threads3 memory rm <id>")
			os.Exit(2)
		}
		st, closeFn, err := memoryStore(stateDir)
		if err != nil {
			fatal(err)
		}
		defer closeFn()
		if err := st.Delete(ctx, args[1]); err != nil {
			fatal(err)
		}
		fmt.Println("deleted", args[1])
	default:
		fmt.Fprintln(os.Stderr, "usage: threads3 memory ls [--kind project|user] | rm <id>")
		os.Exit(2)
	}
}
