package agentkit_test

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

type weatherIn struct {
	City string `json:"city" desc:"city name"`
}

// scripted replaces a real model (agentkit.New(provider.Open("openai:gpt-5")) etc.).
func scripted(steps ...*schema.Message) *fake.Model {
	var ss []fake.Step
	for _, m := range steps {
		ss = append(ss, fake.Step{Message: m})
	}
	return fake.New(fake.Config{Steps: ss})
}

func reply(text string) *schema.Message {
	return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

func callTool(name, input string) *schema.Message {
	return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: name, Input: json.RawMessage(input)}}}
}

func ExampleNew() {
	weather := tool.Typed(tool.Spec{Name: "weather", Version: "1", Description: "Current weather", Effect: tool.EffectReadOnly},
		func(_ context.Context, _ tool.Call, in weatherIn) (tool.Result, error) {
			return tool.TextResult("sunny in "+in.City, false), nil
		})
	m := scripted(callTool("weather", `{"city":"Oslo"}`), reply("It is sunny in Oslo."))

	a, _ := agentkit.New(m, agentkit.WithSystemPrompt("Be brief."), agentkit.WithTools(weather))
	answer, _ := a.Run(context.Background(), "Weather in Oslo?")
	fmt.Println(answer)
	// Output: It is sunny in Oslo.
}

func ExampleHumanInTheLoop() {
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) { return tool.TextResult("sent", false), nil })
	m := scripted(callTool("send_email", `{"to":"team"}`), reply("Mail sent."))
	a, _ := agentkit.New(m, agentkit.WithTools(send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_*": {}})))

	ctx := context.Background()
	res, _ := a.Invoke(ctx, "thread-1", agentkit.Prompt("Tell the team"))
	for _, req := range agentkit.Requests(res) {
		fmt.Println("approve?", req.Tool, string(req.Args))
	}
	res, _ = a.Invoke(ctx, "thread-1", agentkit.ApproveAll(res))
	fmt.Println(res.Text())
	// Output:
	// approve? send_email {"to":"team"}
	// Mail sent.
}

type Forecast struct {
	City  string `json:"city"`
	TempC int    `json:"temp_c"`
}

func ExampleOutput() {
	m := scripted(callTool("respond", `{"city":"Oslo","temp_c":4}`))
	a, _ := agentkit.New(m, agentkit.WithOutput[Forecast]())
	res, _ := a.Invoke(context.Background(), "", agentkit.Prompt("Forecast for Oslo"))
	f, _ := agentkit.Output[Forecast](res)
	fmt.Printf("%+v\n", f)
	// Output: {City:Oslo TempC:4}
}
