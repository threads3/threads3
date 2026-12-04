package deep

import (
	"reflect"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/log"
)

func TestConfigOptionsMapRepresentativeFields(t *testing.T) {
	filesBackend := StateBackend()
	skillBackend := StateBackend()
	memStore := kvstore.NewMemory(nil)
	threads := log.NewMemory()
	generalPurpose := false
	cfg := Config{
		Name:         "cfg",
		SystemPrompt: "system",
		Files: FilesConfig{
			Backend:       filesBackend,
			Tools:         []string{ToolReadFile},
			Permissions:   []Permission{{Operations: []Operation{OpRead}, Paths: []string{"/**"}}},
			OffloadTokens: 123,
			Dialect:       DialectCoding,
		},
		SubAgents: SubAgentsConfig{GeneralPurpose: &generalPurpose, MaxRunning: 7},
		Skills:    SkillsConfig{Backend: skillBackend, GateOffered: true},
		Memory:    MemoryConfig{Files: []string{"AGENTS.md"}, Store: memStore},
		Approval: ApprovalConfig{
			InterruptOn: []string{"send*"},
			Configs:     map[string]agentkit.InterruptConfig{"deploy": {Allowed: []agentkit.DecisionType{agentkit.Approve}}},
		},
		Context:     ContextConfig{Summarization: SummarizationConfig{Trigger: 99}, PromptCaching: "off"},
		Persistence: PersistenceConfig{Store: threads},
	}
	var got config
	for _, opt := range cfg.options() {
		if err := opt(&got); err != nil {
			t.Fatal(err)
		}
	}
	if got.name != "cfg" || got.system != "system" || !got.noGeneral || got.maxRunning != 7 {
		t.Fatalf("basic fields = %+v", got)
	}
	if got.fsCfg == nil || got.fsCfg.Backend != filesBackend || got.fsCfg.OffloadTokens != 123 || got.fsCfg.Dialect != DialectCoding {
		t.Fatalf("files = %+v", got.fsCfg)
	}
	if got.skillBackend != skillBackend || !got.skillGate {
		t.Fatalf("skills backend/gate not mapped")
	}
	if !reflect.DeepEqual(got.memory, []string{"AGENTS.md"}) || got.kv != memStore {
		t.Fatalf("memory = %v %T", got.memory, got.kv)
	}
	wantApprovals := map[string]agentkit.InterruptConfig{"send*": {}, "deploy": {Allowed: []agentkit.DecisionType{agentkit.Approve}}}
	if !reflect.DeepEqual(got.interruptOn, wantApprovals) {
		t.Fatalf("approvals = %+v", got.interruptOn)
	}
	if got.summary.Trigger != 99 || got.promptCaching != "off" || got.sessions != threads {
		t.Fatalf("context/persistence = %+v", got)
	}
}
