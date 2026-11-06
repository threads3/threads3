package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// AG-UI (design 21 T4): a finished tool-using run replays as the protocol's
// event sequence, bounded by RUN_STARTED and RUN_FINISHED.
func TestAGUIStream(t *testing.T) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("echoed", false), nil
		})
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{"x":1}`))},
		{Message: textMsg("done")},
	}, echo)
	ref := f.submit("go", "")
	f.waitStatus(ref.RunID, store.RunSucceeded)

	r, _ := http.NewRequest(http.MethodGet, f.ts.URL+"/v1/runs/"+ref.RunID+"/agui", nil)
	r.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("agui: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	var types []string
	var evs []map[string]any
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatal(err)
		}
		types = append(types, ev["type"].(string))
		evs = append(evs, ev)
	}
	got := strings.Join(types, ",")
	want := "RUN_STARTED,TOOL_CALL_START,TOOL_CALL_ARGS,TOOL_CALL_END,TOOL_CALL_RESULT,TEXT_MESSAGE_START,TEXT_MESSAGE_CONTENT,TEXT_MESSAGE_END,RUN_FINISHED"
	if got != want {
		t.Fatalf("events:\n got %s\nwant %s", got, want)
	}
	for _, ev := range evs {
		switch ev["type"] {
		case "RUN_STARTED":
			if ev["runId"] != ref.RunID || ev["threadId"] != ref.TaskID {
				t.Fatalf("run started: %v", ev)
			}
		case "TOOL_CALL_START":
			if ev["toolCallId"] != "c1" || ev["toolCallName"] != "echo" {
				t.Fatalf("tool call: %v", ev)
			}
		case "TOOL_CALL_ARGS":
			if ev["delta"] != `{"x":1}` {
				t.Fatalf("args: %v", ev)
			}
		case "TOOL_CALL_RESULT":
			if ev["content"] != "echoed" || ev["role"] != "tool" {
				t.Fatalf("result: %v", ev)
			}
		case "TEXT_MESSAGE_CONTENT":
			if ev["delta"] != "done" {
				t.Fatalf("text: %v", ev)
			}
		case "RUN_FINISHED":
			if ev["result"] != "done" {
				t.Fatalf("finished: %v", ev)
			}
		}
	}
	// another scope / unknown run: a JSON error before any stream
	r2, _ := http.NewRequest(http.MethodGet, f.ts.URL+"/v1/runs/run_missing/agui", nil)
	r2.Header.Set("Authorization", "Bearer "+testToken)
	resp2, err := http.DefaultClient.Do(r2)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Fatalf("missing run: %d", resp2.StatusCode)
	}
}

// AG-UI input: a RunAgentInput starts a run and streams it back; the
// threadId of RUN_STARTED continues the conversation.
func TestAGUIRunAgentInput(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("one")}, {Message: textMsg("two")}})
	post := func(body string) []map[string]any {
		r, _ := http.NewRequest(http.MethodPost, f.ts.URL+"/v1/agui/coding", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+testToken)
		r.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("post: %d", resp.StatusCode)
		}
		var evs []map[string]any
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if l := sc.Text(); strings.HasPrefix(l, "data: ") {
				var ev map[string]any
				_ = json.Unmarshal([]byte(l[6:]), &ev)
				evs = append(evs, ev)
			}
		}
		return evs
	}
	first := post(`{"threadId":"client-thread","runId":"r1","messages":[{"id":"u1","role":"user","content":"hello"}],"tools":[],"context":[],"state":{},"forwardedProps":{}}`)
	if len(first) < 2 || first[0]["type"] != "RUN_STARTED" || first[len(first)-1]["type"] != "RUN_FINISHED" || first[len(first)-1]["result"] != "one" {
		t.Fatalf("first: %v", first)
	}
	thread := first[0]["threadId"].(string)
	second := post(`{"threadId":"` + thread + `","messages":[{"id":"u1","role":"user","content":"hello"},{"id":"a1","role":"assistant","content":"one"},{"id":"u2","role":"user","content":[{"type":"text","text":"again"}]}]}`)
	if second[0]["threadId"] != thread || second[len(second)-1]["result"] != "two" {
		t.Fatalf("second: %v", second)
	}
	r, _ := http.NewRequest(http.MethodPost, f.ts.URL+"/v1/agui/coding", strings.NewReader(`{"messages":[]}`))
	r.Header.Set("Authorization", "Bearer "+testToken)
	resp, _ := http.DefaultClient.Do(r)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("no user message: %d", resp.StatusCode)
	}
}

// ?types= on the SSE stream keeps matching event families (+ run.finished).
func TestSSETypesFilter(t *testing.T) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) { return tool.TextResult("x", false), nil })
	f := newFixture(t, []fake.Step{{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))}, {Message: textMsg("done")}}, echo)
	ref := f.submit("go", "")
	f.waitStatus(ref.RunID, store.RunSucceeded)
	r, _ := http.NewRequest(http.MethodGet, f.ts.URL+"/v1/runs/"+ref.RunID+"/events?types=tool", nil)
	r.Header.Set("Authorization", "Bearer "+testToken)
	r.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var types []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if l := sc.Text(); strings.HasPrefix(l, "event: ") {
			types = append(types, l[7:])
		}
	}
	if len(types) < 2 || types[len(types)-1] != "run.finished" {
		t.Fatalf("types: %v", types)
	}
	for _, ty := range types[:len(types)-1] {
		if !strings.HasPrefix(ty, "tool.") {
			t.Fatalf("filtered stream carried %s: %v", ty, types)
		}
	}
}

// A sub-agent's progress arrives as CUSTOM subagent.* events (design 22 F5).
func TestAGUISubagent(t *testing.T) {
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("t1", "task", json.RawMessage(`{"description":"look into the child side","prompt":"kid"}`))},
		{Message: textMsg("child says hi")},
		{Message: textMsg("parent done")},
	})
	ref, err := f.e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "p", Model: "fake", Tools: []string{"task"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	f.waitStatus(ref.RunID, store.RunSucceeded)
	r, _ := http.NewRequest(http.MethodGet, f.ts.URL+"/v1/runs/"+ref.RunID+"/agui", nil)
	r.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), `"name":"subagent.finished"`) || !strings.Contains(string(b), `"RUN_FINISHED"`) {
		t.Fatalf("stream: %s", b)
	}
}

// A sub-agent's approval reaches the AG-UI client as CUSTOM
// approval_requested (with the child's path and run id); answering it lets
// the child and then the parent finish.
func TestAGUISubagentApproval(t *testing.T) {
	danger := tool.Func(tool.Spec{Name: "danger", Version: "1", Effect: tool.EffectExternalWrite, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("done it", false), nil
		})
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("t1", "task", json.RawMessage(`{"description":"do the risky child thing","prompt":"do the risky thing"}`))},
		{Message: toolMsg("d1", "danger", json.RawMessage(`{}`))},
		{Message: textMsg("child finished")},
		{Message: textMsg("parent done")},
	}, danger)
	ref, err := f.e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "p", Model: "fake", Tools: []string{"task", "danger"},
		Policy: policy.Config{Mode: policy.ModeSuggest, Rules: []policy.Rule{{Tool: "task", Decision: policy.DecisionAllow}}}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second) // a dropped approval would hang the stream
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, http.MethodGet, f.ts.URL+"/v1/runs/"+ref.RunID+"/agui", nil)
	r.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	var seen []string
	asked, resolved, finished := false, false, false
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev struct {
			Type  string         `json:"type"`
			Name  string         `json:"name"`
			Value map[string]any `json:"value"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatal(err)
		}
		seen = append(seen, ev.Type+":"+ev.Name)
		switch {
		case ev.Name == "approval_requested":
			if ev.Value["call_id"] != "d1" || ev.Value["run_id"] == ref.RunID || ev.Value["path"] == nil {
				t.Fatalf("approval event: %+v", ev.Value)
			}
			asked = true
			if err := f.e.Decide(context.Background(), runtime.Decision{CallID: "d1", Approve: true}); err != nil {
				t.Fatal(err)
			}
		case ev.Name == "approval_resolved":
			resolved = true
		case ev.Type == "RUN_FINISHED":
			finished = true
		}
	}
	if !asked || !resolved || !finished {
		t.Fatalf("asked=%v resolved=%v finished=%v: %v", asked, resolved, finished, seen)
	}
}
