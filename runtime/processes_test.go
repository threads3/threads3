package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func TestProcessesTailAndUserKill(t *testing.T) {
	procsAvailable(t)
	release := make(chan struct{})
	calls := 0
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(`{"command":"echo hello-from-proc; echo second-line; sleep 30","run_in_background":true}`))},
		{Message: textMsg("started")},
	}})
	e := codingEngine(t, testStore(t), &patchIDModel{inner: fm, before: func() {
		calls++
		if calls == 2 {
			<-release // keep the run alive while the process runs
		}
	}})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("bash", "bash_output", "kill_process"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	var procs []runtime.ProcessInfo
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		procs, _ = e.Processes(context.Background(), "local", ref.TaskID)
		if len(procs) == 1 && procs[0].Status == store.ResourceRunning {
			break
		}
	}
	if len(procs) != 1 || procs[0].Status != "running" || !strings.Contains(procs[0].Command, "sleep 30") || procs[0].PID <= 0 || procs[0].RunID != ref.RunID || procs[0].StartedAt.IsZero() {
		close(release)
		t.Fatalf("processes: %+v", procs)
	}
	id := procs[0].ID
	// the tail shows the log and does not move the agent's cursor (read it twice, same text)
	var tail runtime.ProcessOutput
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		tail, _ = e.ProcessTail(context.Background(), "local", id, 65536)
		if strings.Contains(tail.Text, "second-line") {
			break
		}
	}
	again, _ := e.ProcessTail(context.Background(), "local", id, 65536)
	if !strings.Contains(tail.Text, "hello-from-proc") || again.Text != tail.Text || tail.Truncated || tail.Status != "running" {
		close(release)
		t.Fatalf("tail: %+v / %+v", tail, again)
	}
	small, _ := e.ProcessTail(context.Background(), "local", id, 8)
	if !small.Truncated || len(small.Text) > 8 || !strings.HasSuffix(tail.Text, small.Text) {
		t.Fatalf("limited tail: %+v", small)
	}
	// scope isolation
	if _, err := e.Processes(context.Background(), "other", ref.TaskID); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.Processes(context.Background(), "other", ref.TaskID); len(got) != 0 {
		t.Fatalf("another scope sees processes: %+v", got)
	}
	if _, err := e.ProcessTail(context.Background(), "other", id, 100); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("tail of a foreign process: %v", err)
	}
	if _, err := e.KillProcess(context.Background(), "other", id); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("kill of a foreign process: %v", err)
	}
	// the user kills it
	st, err := e.KillProcess(context.Background(), "local", id)
	if err != nil || st != "killed" && st != "exited" {
		t.Fatalf("kill: %q %v", st, err)
	}
	after, _ := e.Processes(context.Background(), "local", ref.TaskID)
	if after[0].Status == "running" {
		t.Fatalf("still running: %+v", after)
	}
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 200)
	found := false
	for _, ev := range evs {
		if ev.Type == schema.EventProcessKilled {
			var d map[string]string
			json.Unmarshal(ev.Data, &d)
			found = d["proc_id"] == id && d["by"] == "user"
		}
	}
	if !found {
		t.Fatal("no process.killed event")
	}
	close(release)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if _, err := e.ProcessTail(context.Background(), "local", "proc_nope", 10); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("unknown id: %v", err)
	}
}

func TestEngineModelInfo(t *testing.T) {
	m := fake.New(fake.Config{Capabilities: model.Capabilities{MaxContext: 128000, Tools: true}})
	e := graphEngine(t, testStore(t), m, regWith(t), nil, nil, nil)
	if c, ok := e.ModelInfo(""); !ok || c.MaxContext != 128000 {
		t.Fatalf("default: %+v %v", c, ok)
	}
	if c, ok := e.ModelInfo("fake"); !ok || c.MaxContext != 128000 {
		t.Fatalf("named: %+v %v", c, ok)
	}
	if _, ok := e.ModelInfo("ghost"); ok {
		t.Fatal("unknown model reported")
	}
}
