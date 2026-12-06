package serve

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
)

type testDevInspector struct {
	Agent
}

func (testDevInspector) DevExtensions() (ext.Snapshot, bool) {
	return ext.Snapshot{Loaded: []string{"kit"}, Events: []ext.EventSpec{{Name: "kit/ping"}}}, true
}

func devServerWithThread(t *testing.T) (*httptest.Server, string, []log.Entry) {
	t.Helper()
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(context.Background(), "dev-advanced", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.RegisterInfo(AgentInfo{Name: "tester", Diagnostics: DiagnosticsFor(testDevInspector{a})}, func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, Surfaces: []Surface{SurfaceDev}, DevWrite: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	entries, err := a.Entries(context.Background(), "dev-advanced")
	if err != nil {
		t.Fatal(err)
	}
	return ts, "dev-advanced", entries
}

func TestDevAdvancedReadEndpoints(t *testing.T) {
	ts, thread, entries := devServerWithThread(t)
	if len(entries) < 2 {
		t.Fatal("not enough entries")
	}
	for _, path := range []string{"approvals", "workflow", "extensions"} {
		resp, err := ts.Client().Get(ts.URL + "/v1/dev/threads/" + thread + "/" + path)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 200 {
			t.Fatalf("%s status %d", path, resp.StatusCode)
		}
		_ = resp.Body.Close()
	}
	resp, err := ts.Client().Get(ts.URL + "/v1/dev/threads/" + thread + "/extensions")
	if err != nil {
		t.Fatal(err)
	}
	var extOut struct {
		Registry bool `json:"registry_available"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&extOut); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if !extOut.Registry {
		t.Fatal("extension inspector snapshot not used")
	}
	resp, err = ts.Client().Get(ts.URL + "/v1/dev/threads/" + thread + "/compare?a=" + entries[0].ID + "&b=" + entries[len(entries)-1].ID)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("compare status %d", resp.StatusCode)
	}
	var out struct {
		Common int `json:"common"`
		BOnly  []struct {
			ID string `json:"id"`
		} `json:"b_only"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out.Common != 1 || len(out.BOnly) != len(entries)-1 {
		t.Fatalf("compare common=%d b=%d", out.Common, len(out.BOnly))
	}
}
