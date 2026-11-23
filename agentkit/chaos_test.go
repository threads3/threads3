package agentkit_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

var errAgentCrash = errors.New("chaos: agent checkpoint crash")

type chaosSaver struct {
	*checkpoint.Memory
	mu     sync.Mutex
	failAt int
	writes int
}

func (c *chaosSaver) check() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes++
	if c.failAt > 0 && c.writes == c.failAt {
		return errAgentCrash
	}
	return nil
}

func (c *chaosSaver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	if err := c.check(); err != nil {
		return err
	}
	return c.Memory.Put(ctx, cp)
}

func (c *chaosSaver) PutRecord(ctx context.Context, threadID, checkpointID string, rec checkpoint.Record) error {
	if err := c.check(); err != nil {
		return err
	}
	return c.Memory.PutRecord(ctx, threadID, checkpointID, rec)
}

// TestChaosAgentCrashRecoveryAcrossAllToolCalls injects a storage crash at
// every persistence boundary of a multi-tool turn (including a non-idempotent
// external_write tool) and verifies that recovery completes with identical
// output and never executes an external side effect twice.
func TestChaosAgentCrashRecoveryAcrossAllToolCalls(t *testing.T) {
	ctx := context.Background()

	type lookupIn struct {
		Key string `json:"key"`
	}
	type sendIn struct {
		To string `json:"to"`
	}

	makeModel := func() model.Model {
		return model.FromFunc(model.Info{Provider: "fake", Model: "chaos"}, model.Capabilities{Tools: true},
			func(_ context.Context, req *model.Request) (*schema.Message, error) {
				for _, msg := range req.Messages {
					for _, b := range msg.Content {
						if b.Type == schema.BlockToolResult {
							return &schema.Message{
								ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
								Content: []schema.Block{{Type: schema.BlockText, Text: "all done"}},
							}, nil
						}
					}
				}
				return &schema.Message{
					ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
					Content: []schema.Block{
						{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: []byte(`{"key":"a"}`)},
						{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "lookup", Input: []byte(`{"key":"b"}`)},
						{Type: schema.BlockToolUse, ToolCallID: "c3", ToolName: "send_mail", Input: []byte(`{"to":"ops"}`)},
					},
				}, nil
			})
	}

	makeAgent := func(sv checkpoint.Saver, readCount, extCount *atomic.Int32) *agentkit.Agent {
		readTool := tool.ReadOnly("lookup", "lookup value", func(_ context.Context, in lookupIn) (string, error) {
			readCount.Add(1)
			return "val:" + in.Key, nil
		})
		sendTool := tool.External("send_mail", "send mail", func(_ context.Context, in sendIn) (string, error) {
			extCount.Add(1)
			return "sent:" + in.To, nil
		})
		a, err := agentkit.New(makeModel(),
			agentkit.WithCheckpointer(sv),
			agentkit.WithTools(readTool, sendTool),
			agentkit.WithMaxParallelTools(1),
		)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}

	// Measure total writes on a clean run.
	baseSV := &chaosSaver{Memory: checkpoint.NewMemory()}
	var br, be atomic.Int32
	baseRes, err := makeAgent(baseSV, &br, &be).Invoke(ctx, "t-base", agentkit.Prompt("go"))
	if err != nil || baseRes.Text() != "all done" {
		t.Fatalf("baseline: %v %q", err, baseRes.Text())
	}
	if br.Load() != 2 || be.Load() != 1 {
		t.Fatalf("baseline tool counts: read=%d ext=%d", br.Load(), be.Load())
	}
	totalWrites := baseSV.writes

	// Inject crash at every write 1..totalWrites, recover on a fresh Agent.
	for k := 1; k <= totalWrites; k++ {
		t.Run(fmt.Sprintf("crash_write_%d", k), func(t *testing.T) {
			sv := &chaosSaver{Memory: checkpoint.NewMemory(), failAt: k}
			var rCnt, eCnt atomic.Int32
			_, err := makeAgent(sv, &rCnt, &eCnt).Invoke(ctx, "t", agentkit.Prompt("go"))
			if !errors.Is(err, errAgentCrash) {
				t.Fatalf("write %d: want injected crash, got %v", k, err)
			}
			// Lift crash and recover on a brand-new Agent.
			sv.failAt = 0
			recovered := makeAgent(sv, &rCnt, &eCnt)
			var res *agentkit.Result
			if k == 1 {
				res, err = recovered.Invoke(ctx, "t", agentkit.Prompt("go"))
			} else {
				res, err = recovered.Invoke(ctx, "t", agentkit.Continue())
			}
			if err != nil {
				t.Fatalf("write %d recovery failed: %v", k, err)
			}
			// If the external_write tool crashed mid-flight (after BeginEffect,
			// before result record), it must pause for reconciliation.
			if res.Interrupted() {
				reqs := agentkit.Requests(res)
				if len(reqs) != 1 {
					t.Fatalf("write %d unexpected interrupt count: %+v", k, reqs)
				}
				for _, req := range reqs {
					if req.Kind != agentkit.KindOutcomeUnknown || req.Tool != "send_mail" {
						t.Fatalf("write %d unexpected interrupt: %+v", k, req)
					}
				}
				res, err = recovered.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
					return agentkit.Decision{Type: agentkit.Applied, Message: "verified sent"}
				}))
				if err != nil {
					t.Fatalf("write %d reconcile failed: %v", k, err)
				}
			}
			if res.Text() != "all done" {
				t.Fatalf("write %d final text=%q, want %q", k, res.Text(), "all done")
			}
			// External side effect MUST execute strictly once across crash + recovery.
			if eCnt.Load() != 1 {
				t.Fatalf("write %d: external side effect ran %d times (must be strictly 1)", k, eCnt.Load())
			}
		})
	}
}
