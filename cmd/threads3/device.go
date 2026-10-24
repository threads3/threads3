package main

// `threads3 device` (run the device executor) and `threads3 devices
// add|ls|rm` (manage devices on a server) — design 11.

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/threads3/framework/client"
	"github.com/threads3/framework/remote"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/tools/coding"
)

func readToken(path string) string {
	if path == "" {
		fatal(fmt.Errorf("--token-file is required"))
	}
	b, err := os.ReadFile(path)
	if err != nil {
		fatal(fmt.Errorf("read token file: %w", err))
	}
	return strings.TrimSpace(string(b))
}

// deviceCmd runs this machine as a remote execution environment.
func deviceCmd(args []string) {
	fs := flag.NewFlagSet("device", flag.ExitOnError)
	server := fs.String("server", "", "threads3 server URL")
	tokenFile := fs.String("token-file", "", "file holding the device token")
	workspace := fs.String("w", ".", "workspace the device executes in")
	sb := fs.String("sandbox", "workspace-write", "sandbox mode: none|read-only|workspace-write")
	fs.Parse(args)
	if *server == "" {
		fatal(fmt.Errorf("--server is required"))
	}
	ws, err := filepath.Abs(*workspace)
	if err != nil {
		fatal(err)
	}
	mode := parseSandbox(*sb)
	if mode != sandbox.ModeNone && !sandbox.Default().Available() {
		fatal(fmt.Errorf("sandbox %s requested but unavailable on this platform (use --sandbox none to run trusted-local)", mode))
	}
	d := &remote.Device{
		Server: *server, Token: readToken(*tokenFile), Workspace: ws,
		Sandbox: mode, WritableRoots: sandboxRoots(), Tools: coding.Tools(),
		Logf: func(f string, a ...any) { fmt.Fprintf(os.Stderr, "device: "+f+"\n", a...) },
	}
	fmt.Printf("threads3 device | server=%s | workspace=%s | sandbox: %s\n", *server, ws,
		sandbox.Describe(sandbox.Default(), mode, false))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := d.Run(ctx); err != nil && ctx.Err() == nil {
		fatal(err)
	}
}

// devicesCmd manages devices through a server's user API.
func devicesCmd(args []string) {
	fs := flag.NewFlagSet("devices", flag.ExitOnError)
	server := fs.String("remote", "", "threads3 server URL")
	tokenFile := fs.String("token-file", "", "user bearer token file")
	fs.Parse(args)
	rest := fs.Args()
	if *server == "" || len(rest) == 0 {
		fmt.Fprintln(os.Stderr, "usage: threads3 devices --remote URL --token-file F add NAME | ls | rm ID")
		os.Exit(2)
	}
	c := client.New(*server, readToken(*tokenFile))
	ctx := context.Background()
	switch {
	case rest[0] == "add" && len(rest) == 2:
		id, tok, err := c.CreateDevice(ctx, rest[1])
		if err != nil {
			fatal(err)
		}
		fmt.Printf("device %s created.\ndevice token (shown once — store it on the device, e.g. in a 0600 file):\n%s\n", id, tok)
	case rest[0] == "ls":
		devs, err := c.ListDevices(ctx)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("%-22s %-16s %-8s %-10s %s\n", "ID", "NAME", "STATUS", "OS", "WORKSPACE")
		for _, d := range devs {
			st := "offline"
			if d.Online {
				st = "online"
			}
			fmt.Printf("%-22s %-16s %-8s %-10s %s\n", d.ID, d.Name, st, d.Capabilities.OS, d.Capabilities.Workspace)
		}
	case rest[0] == "rm" && len(rest) == 2:
		if err := c.DeleteDevice(ctx, rest[1]); err != nil {
			fatal(err)
		}
		fmt.Println("device revoked:", rest[1])
	default:
		fmt.Fprintln(os.Stderr, "usage: threads3 devices --remote URL --token-file F add NAME | ls | rm ID")
		os.Exit(2)
	}
}
