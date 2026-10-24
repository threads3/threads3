//go:build live

package local_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/anthropic"
	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/store"
)

// TestLiveReadFile asks whichever provider is configured a question that
// requires the read_file tool. Skipped when no API key is present.
func TestLiveReadFile(t *testing.T) {
	var m model.Model
	name := ""
	if k := os.Getenv("OPENROUTER_API_KEY"); k != "" {
		liveModel := os.Getenv("THREADS3_LIVE_MODEL")
		if liveModel == "" {
			liveModel = "nvidia/nemotron-3-ultra-550b-a55b:free"
		}
		m = openai.New(openai.Config{
			APIKey: k, BaseURL: "https://openrouter.ai/api/v1",
			Model: liveModel, ProviderName: "openrouter", API: "chat",
			Headers: map[string]string{
				"HTTP-Referer": "https://github.com/threads3/framework",
				"X-Title":      "threads3",
			},
		})
		name = "openrouter/" + liveModel
	} else if k := os.Getenv("ANTHROPIC_API_KEY"); k != "" {
		m = anthropic.New(anthropic.Config{APIKey: k, Model: "claude-sonnet-4-5"})
		name = "anthropic"
	} else if k := os.Getenv("OPENAI_API_KEY"); k != "" {
		m = openai.New(openai.Config{APIKey: k, Model: "gpt-5"})
		name = "openai"
	} else {
		t.Skip("no OPENROUTER_API_KEY, ANTHROPIC_API_KEY or OPENAI_API_KEY set")
	}
	t.Logf("provider: %s", name)

	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "target.txt"),
		[]byte("the magic word is halcyon"), 0o644); err != nil {
		t.Fatal(err)
	}
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: m, Coding: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "live", Instructions: "Use tools to answer. Be brief.",
		Tools:  local.CodingToolNames(),
		Policy: policy.Config{Mode: policy.ModeFullAuto},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	ref, err := cli.Start(ctx, def,
		"读取文件 target.txt 并告诉我 magic word 是什么", "")
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	v, err := cli.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if v.Record.Status != store.RunSucceeded {
		t.Fatalf("status = %s err=%+v", v.Record.Status, v.Record.Error)
	}
	t.Logf("result: %s", v.Record.Result)
	// A read_file call must have executed.
	found := false
	for _, c := range v.Calls {
		if c.Name == "read_file" && c.Status == store.CallSucceeded {
			found = true
		}
	}
	if !found {
		var names []string
		for _, c := range v.Calls {
			names = append(names, c.Name)
		}
		t.Fatalf("read_file not executed; calls=%v result=%q", names, v.Record.Result)
	}
	_ = json.RawMessage{}
}
