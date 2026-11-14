package serve

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/framework/deep"
)

func TestConfigErrors(t *testing.T) {
	ag := map[string]deep.EngineAgent{"a": {}}
	for want, cfg := range map[string]Config{
		"Token is required": {Workspace: t.TempDir(), Agents: ag},
		"no agents":         {Workspace: t.TempDir(), Token: "t"},
		`"b" is not in`:     {Workspace: t.TempDir(), Token: "t", Agents: ag, A2A: "b"},
	} {
		if _, err := New(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", want, err)
		}
	}
}
