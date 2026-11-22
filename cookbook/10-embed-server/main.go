// Embedded server: run the HTTP API in-process on an ephemeral port and
// drive it with the Go client SDK.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/client"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/server"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t310-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model:     demo.Model(live, fake.Step{Message: demo.Text("An answer from the embedded server.")}),
		Coding:    true})
	if err != nil {
		return err
	}
	defer cli.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	def := agent.Definition{Name: "srv", Instructions: "Be brief.",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	srv := &http.Server{Handler: server.New(server.Config{Engine: cli.Engine, Token: "t",
		Agents: map[string]agent.Definition{"srv": def}})}
	go srv.Serve(ln)
	defer srv.Close()
	base := "http://" + ln.Addr().String()
	fmt.Fprintf(out, "server: %s\n", base)

	c := client.New(base, "t")
	ref, err := c.Submit(ctx, engine.SubmitRequest{Definition: def, Input: engine.TextInput("hi")})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "submitted %s\n", ref.RunID)
	done := make(chan struct{})
	go func() {
		defer close(done)
		evs, _ := c.Watch(ctx, ref.RunID, 0)
		for ev := range evs {
			if ev.Type == schema.EventRunFinished {
				fmt.Fprintln(out, "→ run.finished")
			}
		}
	}()
	v, err := c.Get(ctx, ref.RunID)
	for err == nil && v.Record.Status != "succeeded" && v.Record.Status != "failed" && v.Record.Status != "cancelled" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		v, err = c.Get(ctx, ref.RunID)
	}
	if err != nil {
		return err
	}
	<-done
	fmt.Fprintf(out, "[%s] %s\n", v.Record.Status, v.Record.Result)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
