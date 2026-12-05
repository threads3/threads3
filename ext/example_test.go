package ext_test

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func ExampleHost() {
	type shellIn struct {
		Cmd string `json:"cmd"`
	}
	shell := tool.External("shell", "Run a command", func(_ context.Context, in shellIn) (string, error) {
		return "ran " + in.Cmd, nil
	})
	// A policy extension: denies destructive commands at the tool seam.
	guard := ext.Func("guard", func(r *ext.Registry) error {
		return ext.Subscribe(r, ext.EventToolBefore, func(_ context.Context, ev *ext.ToolCallEvent) error {
			if strings.Contains(string(ev.Input), "rm -rf") {
				return errors.New("destructive command")
			}
			return nil
		})
	})
	h := ext.NewHost()
	if err := h.Load(guard); err != nil {
		panic(err)
	}
	m := fake.Script(fake.Call("shell", shellIn{Cmd: "rm -rf /"}), fake.Reply("Refused."))
	a, _ := agent.New(agent.Config{Model: m, Middleware: h.Middleware(), Tools: []tool.Tool{shell}})
	res, _ := a.Invoke(context.Background(), "t1", agent.Prompt("clean up"))
	fmt.Println(toolText(res, res.Messages[1].Content[0].ToolCallID))
	// Output: denied: destructive command
}
