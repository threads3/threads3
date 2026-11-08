package deep

import (
	"context"
	"fmt"
	"strings"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

const consolidatorPrompt = `You maintain an assistant's long-term memory. Read the conversations below and save only durable, reusable facts with memory_write: user preferences and facts about the user (scope "user"), and lessons, conventions or facts that help with every user (scope "agent"). Search first (memory_search) and do not save duplicates; delete memories the conversations prove wrong (memory_delete). Never save secrets, one-off details or the conversation itself. Reply with a one-line summary of what changed.`

// ConsolidateConfig configures Consolidate.
type ConsolidateConfig struct {
	// Model runs the consolidation agent.
	Model model.Model
	// Memory is the LongTermMemory middleware to write into (same Store
	// and User function as the agent's).
	Memory agentkit.Middleware
	// Agent names the memories' owner (the agent scope) and Context is
	// passed as the runtime context (e.g. who the user is).
	Agent   string
	Context any
	// MaxChars bounds the transcript (default 60000, oldest cut first).
	MaxChars int
}

// Consolidate reviews threads of a deep agent and saves what is worth
// remembering into long-term memory (Deep Agents' background
// consolidation; run it from a cron or after conversations end). It
// returns the consolidator's summary.
func Consolidate(ctx context.Context, a *Agent, cfg ConsolidateConfig, threads ...string) (string, error) {
	if cfg.Model == nil || cfg.Memory == nil {
		return "", fmt.Errorf("deep: Consolidate needs a model and the memory middleware")
	}
	if cfg.MaxChars <= 0 {
		cfg.MaxChars = 60000
	}
	var b strings.Builder
	for _, th := range threads {
		snap, err := a.State(ctx, th)
		if err != nil {
			continue
		}
		fmt.Fprintf(&b, "\n=== conversation %s ===\n", th)
		for _, m := range agentkit.Messages.Get(snap.State) {
			for _, bl := range m.Content {
				if bl.Type == schema.BlockText && strings.TrimSpace(bl.Text) != "" {
					fmt.Fprintf(&b, "%s: %s\n", m.Role, bl.Text)
				}
			}
		}
	}
	transcript := b.String()
	if transcript == "" {
		return "nothing to consolidate", nil
	}
	if len(transcript) > cfg.MaxChars {
		transcript = transcript[len(transcript)-cfg.MaxChars:]
	}
	name := cfg.Agent
	if name == "" {
		name = a.Name()
	}
	c, err := agentkit.New(cfg.Model, agentkit.WithName(name), agentkit.WithSystemPrompt(consolidatorPrompt),
		agentkit.WithMiddleware(cfg.Memory), agentkit.WithCheckpointer(checkpoint.NewMemory()))
	if err != nil {
		return "", err
	}
	var opts []agentkit.InvokeOption
	if cfg.Context != nil {
		opts = append(opts, agentkit.WithContext(cfg.Context))
	}
	res, err := c.Invoke(ctx, "", agentkit.Prompt("Conversations to review:\n"+transcript), opts...)
	if err != nil {
		return "", err
	}
	return res.Text(), nil
}
