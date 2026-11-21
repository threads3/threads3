package agentkit_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

type weatherIn struct {
	City string `json:"city" desc:"city name"`
}

func ExampleNew() {
	weather := tool.ReadOnly("weather", "Current weather",
		func(_ context.Context, in weatherIn) (string, error) {
			return "sunny in " + in.City, nil
		})
	m := fake.Script(
		fake.Call("weather", weatherIn{City: "Oslo"}),
		fake.Reply("It is sunny in Oslo."),
	)

	a, _ := agentkit.New(m, agentkit.WithSystemPrompt("Be brief."), agentkit.WithTools(weather))
	answer, _ := a.Run(context.Background(), "Weather in Oslo?")
	fmt.Println(answer)
	// Output: It is sunny in Oslo.
}

func ExampleHumanInTheLoop() {
	type mailIn struct {
		To string `json:"to"`
	}
	send := tool.External("send_email", "Send an email",
		func(_ context.Context, _ mailIn) (string, error) { return "sent", nil })
	m := fake.Script(
		fake.Call("send_email", mailIn{To: "team"}),
		fake.Reply("Mail sent."),
	)
	a, _ := agentkit.New(m, agentkit.WithTools(send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_*": {}})))

	ctx := context.Background()
	res, _ := a.Chat(ctx, "thread-1", "Tell the team")
	for _, req := range agentkit.Requests(res) {
		fmt.Println("approve?", req.Tool, string(req.Args))
	}
	res, _ = a.Approve(ctx, "thread-1", res)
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
	m := fake.Script(fake.Call("respond", Forecast{City: "Oslo", TempC: 4}))
	a, _ := agentkit.New(m, agentkit.WithOutput[Forecast]())
	res, _ := a.Chat(context.Background(), "", "Forecast for Oslo")
	f, _ := agentkit.Output[Forecast](res)
	fmt.Printf("%+v\n", f)
	// Output: {City:Oslo TempC:4}
}
