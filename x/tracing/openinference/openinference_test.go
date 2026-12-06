package openinference

import (
	"testing"

	"github.com/threads3/threads3/agent"
)

func TestKindMapping(t *testing.T) {
	if kind(agent.KindAgent) != "AGENT" || kind(agent.KindModel) != "LLM" || kind(agent.KindTool) != "TOOL" {
		t.Fatal("kind mapping")
	}
}
