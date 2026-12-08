package improve_test

import (
	"testing"
	"time"

	"github.com/threads3/threads3/improve"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func TestCollectSignalsInfersToolFailuresAndRejections(t *testing.T) {
	use := log.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "call1", ToolName: "write_file"}}})
	use.ID = "use"
	use.Time = time.Now()
	result := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "call1", IsError: true, Content: []schema.Block{{Type: schema.BlockText, Text: "tool call rejected"}}}}})
	result.ID = "result"
	result.Parent = "use"
	result.Time = use.Time.Add(time.Second)
	signals := improve.CollectThread("t", []log.Entry{use, result}, time.Time{})
	if len(signals) != 1 {
		t.Fatalf("signals %+v", signals)
	}
	if signals[0].Kind != improve.SignalApprovalRejected || signals[0].Tool != "write_file" || signals[0].Thread != "t" || signals[0].Weight != 2 {
		t.Fatalf("signal %+v", signals[0])
	}
}
