package prebuilt_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/mwtest"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestLoggingMiddleware(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	mw := prebuilt.Logging(prebuilt.LoggingConfig{Logger: logger, LogArgs: true})
	// Contract check: Logging must never mutate requests or break replay idempotency.
	mwtest.Check(t, mw)

	buf.Reset()
	type in struct {
		City string `json:"city"`
	}
	weather := tool.ReadOnly("weather", "Weather", func(_ context.Context, a in) (string, error) {
		return "sunny in " + a.City, nil
	})
	m := fake.Script(
		fake.Call("weather", in{City: "Oslo"}),
		fake.Reply("Sunny!"),
	)
	a, err := agentkit.New(m,
		agentkit.WithName("demo"),
		agentkit.WithTools(weather),
		agentkit.WithMiddleware(mw),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Chat(context.Background(), "t-log", "weather?"); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{`"msg":"agentkit.model_call"`, `"msg":"agentkit.tool_call"`, `"tool":"weather"`, `"thread":"t-log"`, `"agent":"demo"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("logs lack %s:\n%s", want, out)
		}
	}
}
