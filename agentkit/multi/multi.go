// Package multi provides high-level multi-agent orchestration patterns on
// top of agentkit:
//
//   - Swarm: decentralized sticky-handoff multi-agent team where specialists
//     hand control to one another on one shared thread and the active
//     specialist persists across turns.
//   - ParallelEnsemble: runs multiple specialist/model agents concurrently
//     on the same task and synthesizes their answers into one consensus
//     output.
package multi

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// SwarmMember describes one specialist in a Swarm.
type SwarmMember struct {
	Name         string
	Description  string
	SystemPrompt string
	Model        model.Model
	Tools        []tool.Tool
}

// NewSwarm builds a decentralized multi-agent Swarm on a single durable
// thread: entry handles the initial turn, any member can hand off to any
// peer via the transfer tool, and subsequent user messages continue directly
// with whichever specialist is currently active (sticky handoff).
func NewSwarm(entry SwarmMember, peers []SwarmMember, opts ...agentkit.Option) (*agentkit.Agent, error) {
	if entry.Model == nil {
		return nil, fmt.Errorf("multi.NewSwarm: entry member %q requires a Model", entry.Name)
	}
	if entry.Name == "" {
		entry.Name = "triage"
	}
	handoffs := make([]prebuilt.HandoffAgent, 0, len(peers))
	for _, p := range peers {
		handoffs = append(handoffs, prebuilt.HandoffAgent{
			Name:         p.Name,
			Description:  p.Description,
			SystemPrompt: p.SystemPrompt,
			Model:        p.Model,
			Tools:        p.Tools,
		})
	}
	baseOpts := []agentkit.Option{
		agentkit.WithName(entry.Name),
		agentkit.WithSystemPrompt(entry.SystemPrompt),
		agentkit.WithTools(entry.Tools...),
		agentkit.WithMiddleware(prebuilt.Handoffs(entry.Name, handoffs...)),
	}
	return agentkit.New(entry.Model, append(baseOpts, opts...)...)
}

// EnsembleMember is one participant in a ParallelEnsemble.
type EnsembleMember struct {
	Name  string
	Agent *agentkit.Agent
}

// MemberOutput records one ensemble member's independent response.
type MemberOutput struct {
	Name     string
	Text     string
	Usage    schema.Usage
	Duration time.Duration
	Err      error
}

// EnsembleResult contains every member's individual answer plus the final
// synthesized consensus answer.
type EnsembleResult struct {
	Answer      string
	Members     []MemberOutput
	Synthesis   *agentkit.Result
	TotalUsage  schema.Usage
	Concurrency int
}

// ParallelEnsemble invokes every member concurrently on prompt (each on its
// own isolated thread), then passes all successful answers to synthesizer to
// produce a single consensus / critiqued final answer. If synthesizer is nil,
// Answer contains the concatenated successful member responses.
func ParallelEnsemble(ctx context.Context, prompt string, members []EnsembleMember, synthesizer *agentkit.Agent, opts ...agentkit.InvokeOption) (*EnsembleResult, error) {
	if len(members) == 0 {
		return nil, fmt.Errorf("multi.ParallelEnsemble: at least one member is required")
	}
	outs := make([]MemberOutput, len(members))
	var wg sync.WaitGroup
	for i, m := range members {
		wg.Go(func() {
			start := time.Now()
			name := m.Name
			if name == "" && m.Agent != nil {
				name = m.Agent.Name()
			}
			if m.Agent == nil {
				outs[i] = MemberOutput{Name: name, Err: fmt.Errorf("nil agent"), Duration: time.Since(start)}
				return
			}
			res, err := m.Agent.Chat(ctx, "", prompt, opts...)
			mo := MemberOutput{Name: name, Duration: time.Since(start), Err: err}
			if err == nil && res != nil {
				mo.Text = res.Text()
				mo.Usage = res.Usage()
			}
			outs[i] = mo
		})
	}
	wg.Wait()

	totalUsage := schema.Usage{Known: true}
	var successful []MemberOutput
	for _, o := range outs {
		if o.Err == nil {
			successful = append(successful, o)
			if o.Usage.Known {
				totalUsage.Add(&o.Usage)
			} else {
				totalUsage.Known = false
			}
		}
	}
	if len(successful) == 0 {
		return &EnsembleResult{Members: outs, TotalUsage: totalUsage, Concurrency: len(members)},
			fmt.Errorf("multi.ParallelEnsemble: all %d members failed (first: %w)", len(outs), outs[0].Err)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Original task:\n%s\n\nCandidate responses from %d agents:\n", prompt, len(successful))
	for _, o := range successful {
		fmt.Fprintf(&b, "\n--- %s ---\n%s\n", o.Name, o.Text)
	}
	if synthesizer == nil {
		return &EnsembleResult{
			Answer:      b.String(),
			Members:     outs,
			TotalUsage:  totalUsage,
			Concurrency: len(members),
		}, nil
	}

	synthPrompt := b.String() + "\nSynthesize the most accurate, well-reasoned final answer, resolving any contradictions between candidates."
	sres, err := synthesizer.Chat(ctx, "", synthPrompt, opts...)
	if err != nil {
		return &EnsembleResult{Members: outs, TotalUsage: totalUsage, Concurrency: len(members)}, err
	}
	su := sres.Usage()
	if su.Known {
		totalUsage.Add(&su)
	} else {
		totalUsage.Known = false
	}
	return &EnsembleResult{
		Answer:      sres.Text(),
		Members:     outs,
		Synthesis:   sres,
		TotalUsage:  totalUsage,
		Concurrency: len(members),
	}, nil
}
