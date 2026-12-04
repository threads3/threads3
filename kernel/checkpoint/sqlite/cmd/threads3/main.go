// threads3 is the framework migration command. During the v0.4 → v0.5
// migration it is built from the kernel/checkpoint/sqlite module so the
// main module keeps no SQLite dependency.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/threads3/threads3/internal/migrate"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
	"github.com/threads3/threads3/log"
)

func usage() {
	fmt.Fprintf(os.Stderr, `threads3 migrate — migrate threads3 v0.4 data

Usage:
  threads3 migrate jsonl -dir DIR
  threads3 migrate checkpoints -sqlite DB -out DIR [-thread ID ...] [-in-flight]

jsonl rewrites session v1 JSONL logs in DIR at the current log v2 format.
checkpoints copies the latest state of kernel SQLite checkpoint threads into
flow-compatible JSONL thread logs under DIR. In-flight threads are skipped
unless -in-flight is given; their unfinished kernel task outcomes are not
carried over and those tasks may run again.
`)
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "migrate" {
		usage()
		os.Exit(2)
	}
	if len(os.Args) < 3 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[2] {
	case "jsonl":
		err = migrateJSONL(os.Args[3:])
	case "checkpoints":
		err = migrateCheckpoints(os.Args[3:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "threads3 migrate:", err)
		os.Exit(1)
	}
}

func migrateJSONL(args []string) error {
	fs := flag.NewFlagSet("migrate jsonl", flag.ContinueOnError)
	dir := fs.String("dir", "", "JSONL session directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return fmt.Errorf("-dir is required")
	}
	rep, err := migrate.MigrateJSONL(context.Background(), *dir)
	if err != nil {
		return err
	}
	fmt.Printf("logs: %d, migrated: %d", rep.Logs, len(rep.Migrated))
	if len(rep.Migrated) != 0 {
		fmt.Printf(" (%s)", strings.Join(rep.Migrated, ", "))
	}
	fmt.Println()
	return nil
}

func migrateCheckpoints(args []string) error {
	fs := flag.NewFlagSet("migrate checkpoints", flag.ContinueOnError)
	dbPath := fs.String("sqlite", "", "kernel checkpoint SQLite database")
	outDir := fs.String("out", "", "output JSONL log directory")
	inFlight := fs.Bool("in-flight", false, "migrate threads with pending checkpoint work; unfinished tasks may run again")
	var threads threadList
	fs.Var(&threads, "thread", "kernel thread id (repeatable; default all)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dbPath == "" || *outDir == "" {
		return fmt.Errorf("-sqlite and -out are required")
	}
	if _, err := os.Stat(*dbPath); err != nil {
		return fmt.Errorf("open checkpoint database: %w", err)
	}
	saver, err := sqlite.Open(*dbPath)
	if err != nil {
		return err
	}
	defer saver.Close()
	rep, err := migrate.MigrateCheckpoints(context.Background(), saver, log.NewJSONL(*outDir), migrate.CheckpointOptions{Threads: threads, InFlight: *inFlight})
	if err != nil {
		return err
	}
	fmt.Print(migrate.DescribeThreads(rep))
	return nil
}

type threadList []string

func (t *threadList) String() string { return strings.Join(*t, ",") }
func (t *threadList) Set(v string) error {
	*t = append(*t, v)
	return nil
}
