package prebuilt_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func ExampleLogging() {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	a, _ := agentkit.New(
		fake.Script(fake.Reply("All good.")),
		agentkit.WithMiddleware(prebuilt.Logging(prebuilt.LoggingConfig{Logger: logger})),
	)
	ans, _ := a.Run(context.Background(), "status?")
	fmt.Println(ans)
	// Output:
	// All good.
}

func ExampleToolCallLimit() {
	ping := tool.ReadOnly("ping", "Ping", func(_ context.Context, _ struct{}) (string, error) {
		return "pong", nil
	})
	m := fake.Script(
		fake.Call("ping", nil),
		fake.Call("ping", nil), // blocked by limit=1
		fake.Reply("Reached limit."),
	)
	a, _ := agentkit.New(m,
		agentkit.WithTools(ping),
		agentkit.WithMiddleware(prebuilt.ToolCallLimit(prebuilt.ToolCallLimitConfig{
			Run: map[string]int{"ping": 1},
		})),
	)
	ans, _ := a.Run(context.Background(), "ping twice")
	fmt.Println(ans)
	// Output:
	// Reached limit.
}
