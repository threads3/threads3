package main

// `threads3 triggers` — manage schedules and webhooks on a server.

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/threads3/framework/client"
)

func triggersCmd(args []string) {
	fs := flag.NewFlagSet("triggers", flag.ExitOnError)
	server := fs.String("remote", "", "threads3 server URL")
	tokenFile := fs.String("token-file", "", "user bearer token file")
	cron := fs.String("cron", "", `schedule: 5-field cron ("0 9 * * 1-5") or "@every 30m", "@daily"`)
	tz := fs.String("tz", "", "IANA timezone for --cron (default UTC)")
	webhook := fs.Bool("webhook", false, "create a webhook trigger instead of a schedule")
	agentName := fs.String("agent", "coding", "server agent to run")
	overlap := fs.String("overlap", "skip", "schedule overlap policy: skip|allow")
	fs.Parse(args)
	rest := fs.Args()
	usage := func() {
		fmt.Fprintln(os.Stderr, `usage: threads3 triggers --remote URL --token-file F
  add NAME --cron SPEC [--tz Asia/Shanghai] "prompt"
  add NAME --webhook "prompt"
  ls | rm ID`)
		os.Exit(2)
	}
	if *server == "" || len(rest) == 0 {
		usage()
	}
	c := client.New(*server, readToken(*tokenFile))
	ctx := context.Background()
	switch rest[0] {
	case "add":
		// flags may follow the name: re-parse the tail.
		if len(rest) < 2 {
			usage()
		}
		name := rest[1]
		fs.Parse(rest[2:])
		prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
		kind := "schedule"
		if *webhook {
			kind = "webhook"
		}
		if prompt == "" || (kind == "schedule" && *cron == "") {
			usage()
		}
		t, hookURL, hookTok, err := c.CreateTrigger(ctx, client.TriggerSpec{Name: name, Kind: kind,
			Cron: *cron, TZ: *tz, Agent: *agentName, Prompt: prompt, Overlap: *overlap})
		if err != nil {
			fatal(err)
		}
		fmt.Printf("trigger %s created (%s)\n", t.ID, t.Kind)
		if t.NextFire != nil {
			fmt.Printf("next fire: %s\n", t.NextFire.Local().Format("2006-01-02 15:04 MST"))
		}
		if hookTok != "" {
			fmt.Printf("webhook: POST %s%s\nheader X-Threads3-Hook-Token (shown once): %s\n", strings.TrimRight(*server, "/"), hookURL, hookTok)
		}
	case "ls":
		ts, err := c.ListTriggers(ctx)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("%-20s %-16s %-8s %-18s %-20s %s\n", "ID", "NAME", "KIND", "SCHEDULE", "NEXT", "LAST RUN")
		for _, t := range ts {
			next := "-"
			if t.NextFire != nil {
				next = t.NextFire.Local().Format("01-02 15:04 MST")
			}
			fmt.Printf("%-20s %-16s %-8s %-18s %-20s %s\n", t.ID, t.Name, t.Kind, t.Cron, next, t.LastRunID)
		}
	case "rm":
		if len(rest) != 2 {
			usage()
		}
		if err := c.DeleteTrigger(ctx, rest[1]); err != nil {
			fatal(err)
		}
		fmt.Println("trigger removed:", rest[1])
	default:
		usage()
	}
}
