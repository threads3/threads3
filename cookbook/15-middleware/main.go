// Custom middleware: write one-line hook functions, bundle tools + system
// prompt + hooks into a Deep Agents-style capability unit, or register a
// typed middleware factory for declarative JSON / platform configuration.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

type ticketIn struct {
	ID string `json:"id" desc:"工单编号"`
}

// 1. Vertical capability middleware: bundles its own tool + system-prompt
// instructions + a wrap_tool_call audit hook in a single unit.
type ticketLookup struct{}

func (ticketLookup) Name() string { return "ticket_lookup" }

func (ticketLookup) SystemPrompt(kernel.State) string {
	return "When the user asks about a ticket, call `get_ticket`."
}

func (ticketLookup) Tools() []tool.Tool {
	return []tool.Tool{tool.Typed(tool.Spec{
		Name: "get_ticket", Version: "1", Description: "查询工单状态", Effect: tool.EffectReadOnly,
	}, func(ctx context.Context, c tool.Call, in ticketIn) (tool.Result, error) {
		return tool.TextResult(fmt.Sprintf("工单 %s：处理中（负责人：王工）", in.ID), false), nil
	})}
}

func (ticketLookup) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	res, err := next(ctx, c)
	agentkit.EmitNote(ctx, agentkit.Note{Middleware: "ticket_lookup", Hook: "wrap_tool_call", Note: "queried " + c.Name})
	return res, err
}

var ticketCapability agentkit.Middleware = ticketLookup{}

// 2. Register a typed custom middleware so declarative JSON configs (and the
// platform UI) can instantiate it by name.
type watermarkCfg struct {
	Tag string `json:"tag"`
}

func init() {
	govern.RegisterTyped("watermark", "回复水印", "after_model", "在最终回复末尾附加水印标签",
		watermarkCfg{Tag: "[内部工单助手]"}, []string{"自定义扩展"},
		func(cfg watermarkCfg, _ govern.BuildEnv) (agentkit.Middleware, error) {
			return agentkit.WrapModelCall("watermark", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
				resp, err := next(ctx, r)
				if err != nil || resp == nil || resp.Message == nil {
					return resp, err
				}
				msg := *resp.Message
				msg.Content = append([]schema.Block(nil), msg.Content...)
				for _, b := range msg.Content {
					if b.Type == schema.BlockToolUse {
						return resp, nil
					}
				}
				for i, b := range msg.Content {
					if b.Type == schema.BlockText {
						msg.Content[i].Text += " " + cfg.Tag
					}
				}
				agentkit.EmitNote(ctx, agentkit.Note{Middleware: "watermark", Hook: "wrap_model_call", Note: "tagged " + cfg.Tag})
				out := *resp
				out.Message = &msg
				return &out, nil
			}), nil
		})
}

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t315-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)

	declCfg, err := govern.Parse([]byte(`{
		"tool_limit": {"per_run": {"get_ticket": 3}},
		"custom": [{"name": "watermark", "config": {"tag": "[已核验]"}}]
	}`))
	if err != nil {
		return err
	}

	chain := declCfg.BuildChain(govern.BuildEnv{})
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("c1", "get_ticket", `{"id":"T-1024"}`)},
			fake.Step{Message: demo.Text("工单 T-1024 正在处理中。")}),
		Coding: true, Engine: runtime.Config{AgentMiddleware: append([]agentkit.Middleware{ticketCapability}, chain.Agent...)},
	})
	if err != nil {
		return err
	}
	defer cli.Close()

	// Note: def.Tools does not need to list "get_ticket" — ticketCapability provides it!
	def := agent.Definition{
		Name:         "support",
		Instructions: "你是工单助手。",
		Policy:       policy.Config{Mode: policy.ModeFullAuto},
	}
	v, err := cli.Run(ctx, def, "查一下 T-1024 的进度")
	if err != nil {
		return err
	}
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
