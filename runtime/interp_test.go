package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// js_eval (design 21 T2): JavaScript in QuickJS/WASM, bridged tool calls
// checked like direct ones, no host filesystem, bounded time and memory.
func TestInterpreterTool(t *testing.T) {
	ws := t.TempDir()
	secret := filepath.Join(ws, "secret.txt")
	if err := os.WriteFile(secret, []byte("TOP-SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	lookup := funcTool("lookup", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in struct{ ID int }
		_ = json.Unmarshal(c.Input, &in)
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: `{"id":` + strings.Repeat("", 0) + string(rune('0'+in.ID)) + `,"score":` + string(rune('0'+in.ID*2)) + `}`}}}, nil
	})
	writes := 0
	write := funcTool("write_note", tool.EffectExternalWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		writes++
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "written"}}}, nil
	})
	run := func(t *testing.T, code string) string {
		t.Helper()
		in, _ := json.Marshal(map[string]string{"code": code})
		fm := fake.New(fake.Config{Steps: []fake.Step{
			{Message: toolMsg("c1", "js_eval", in)}, {Message: textMsg("done")},
		}})
		e, err := runtime.New(context.Background(), runtime.Config{
			Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
			Tools: regWith(t, lookup, write), Workdir: ws, Retry: fastRetry(),
			Interpreter: &runtime.InterpreterConfig{Tools: []string{"lookup", "write_note"}, Timeout: 3 * time.Second, MemoryMB: 32},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { e.Close() })
		ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("js_eval", "lookup", "write_note"), Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(context.Background(), ref.RunID)
		for _, c := range v.Calls {
			if c.Name == "js_eval" && c.Result != nil {
				var b strings.Builder
				for _, x := range c.Result.Content {
					b.WriteString(x.Text)
				}
				return b.String()
			}
		}
		t.Fatal("no js_eval result")
		return ""
	}

	t.Run("pure JS with console and return", func(t *testing.T) {
		out := run(t, `const xs = [3,1,2]; console.log("n=" + xs.length); return xs.sort().map(x => x * 10);`)
		if !strings.Contains(out, "n=3") || !strings.Contains(out, "[10,20,30]") {
			t.Fatalf("out: %s", out)
		}
	})
	t.Run("bridged read-only tool calls aggregate in code", func(t *testing.T) {
		out := run(t, `let total = 0; for (const id of [1,2,3]) { const r = JSON.parse(await tools.lookup({id})); total += r.score; } return {total};`)
		if !strings.Contains(out, `{"total":12}`) {
			t.Fatalf("out: %s", out)
		}
	})
	t.Run("a tool that changes things runs as a nested call when the policy allows it", func(t *testing.T) {
		out := run(t, `return await tools.writeNote({});`)
		if writes != 1 || !strings.Contains(out, `"written"`) {
			t.Fatalf("writes %d, out: %s", writes, out)
		}
	})
	t.Run("tools outside the allowlist are refused", func(t *testing.T) {
		out := run(t, `try { await tools.jsEval({code: "1"}); return "ran"; } catch (e) { return "refused: " + e.message; }`)
		if !strings.Contains(out, "refused") {
			t.Fatalf("out: %s", out)
		}
	})
	t.Run("no host files, even through qjs:std", func(t *testing.T) {
		out := run(t, `
			const seen = [];
			seen.push(typeof std, typeof os);
			try { const m = await import("qjs:std"); const f = m.loadFile("/secret.txt"); seen.push("file:" + f); } catch (e) { seen.push("import:" + e.message); }
			try { const m = await import("qjs:std"); seen.push("abs:" + m.loadFile(`+"`"+`${"`+secret+`"}`+"`"+`)); } catch (e) { seen.push("abs-err"); }
			return seen;`)
		if strings.Contains(out, "TOP-SECRET") {
			t.Fatalf("the interpreter read a host file: %s", out)
		}
	})
	t.Run("time limit", func(t *testing.T) {
		start := time.Now()
		out := run(t, `while (true) {}`)
		if !strings.Contains(out, "stopped") || time.Since(start) > 15*time.Second {
			t.Fatalf("out: %s (%s)", out, time.Since(start))
		}
	})
	t.Run("memory limit", func(t *testing.T) {
		out := run(t, `const a = []; while (true) a.push("x".repeat(1 << 20));`)
		if !strings.Contains(out, "error") && !strings.Contains(out, "stopped") {
			t.Fatalf("out: %s", out)
		}
	})
}

func jsResult(t *testing.T, v runtime.RunView, callID string) string {
	t.Helper()
	for _, c := range v.Calls {
		if c.CallID == callID && c.Result != nil {
			var b strings.Builder
			for _, x := range c.Result.Content {
				b.WriteString(x.Text)
			}
			return b.String()
		}
	}
	t.Fatalf("no result for %s: %+v", callID, v.Calls)
	return ""
}

func jsMsg(callID, code string) *schema.Message {
	in, _ := json.Marshal(map[string]string{"code": code})
	return toolMsg(callID, "js_eval", in)
}

// js_eval `state` persists across calls and runs of a task, only when
// the script succeeds.
func TestInterpreterState(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: jsMsg("c1", `state.n = (state.n || 0) + 1; return state.n;`)}, {Message: textMsg("a")},
		{Message: jsMsg("c2", `state.n += 10; throw new Error("boom");`)}, {Message: textMsg("b")},
		{Message: jsMsg("c3", `state.n += 1; return state;`)}, {Message: textMsg("c")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Interpreter: &runtime.InterpreterConfig{Timeout: 3 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ctx := context.Background()
	var task string
	var outs []string
	for i, id := range []string{"c1", "c2", "c3"} {
		ref, err := e.Submit(ctx, runtime.SubmitRequest{TaskID: task, Definition: autoDef("js_eval"), Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		task = ref.TaskID
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(ctx, ref.RunID)
		outs = append(outs, jsResult(t, v, id))
		_ = i
	}
	if !strings.Contains(outs[0], "result:\n1") || !strings.Contains(outs[1], "boom") || !strings.Contains(outs[2], `{"n":2}`) {
		t.Fatalf("outs: %q", outs)
	}
}

// task() in js_eval starts sub-agents concurrently and resolves to their
// reports; children link to the js_eval call.
func TestInterpreterTask(t *testing.T) {
	rm := &routingModel{fn: func(req *model.Request) model.Stream {
		switch u := lastUserText(req); {
		case u == "go":
			return &oneShot{msg: jsMsg("c1", `const [a, b] = await Promise.all([task("alpha"), task({description: "second child agent task", prompt: "beta"})]); return [a, b];`)}
		case u == "alpha" || u == "beta":
			return text("report-" + u)
		}
		return text("parent done")
	}}
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": rm},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		Interpreter: &runtime.InterpreterConfig{Tools: []string{"task"}, Timeout: 3 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("js_eval", "task"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if out := jsResult(t, v, "c1"); !strings.Contains(out, `["report-alpha","report-beta"]`) {
		t.Fatalf("out: %s", out)
	}
	if len(v.Children) != 2 {
		t.Fatalf("children: %+v", v.Children)
	}
}

// A bridged call that needs approval parks js_eval; approving re-runs the
// script, earlier nested calls are not repeated and the approved one runs.
func TestInterpreterApprovalSuspends(t *testing.T) {
	var mu sync.Mutex
	writes := map[string]int{}
	write := tool.Func(tool.Spec{Name: "write_note", Version: "1", Effect: tool.EffectExternalWrite, Description: "w",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			var in struct{ Text string }
			_ = json.Unmarshal(c.Input, &in)
			mu.Lock()
			writes[in.Text]++
			mu.Unlock()
			return tool.TextResult("wrote "+in.Text, false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: jsMsg("c1", `
			const a = await tools.writeNote({text: "one"});
			let b;
			try { b = await tools.writeNote({text: "two"}); } catch (e) { b = "refused: " + e.message; }
			return [a, b];`)},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t, write), Workdir: t.TempDir(), Retry: fastRetry(),
		Interpreter: &runtime.InterpreterConfig{Tools: []string{"*"}, Timeout: 3 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ctx := context.Background()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: suggestDef("js_eval", "write_note"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	pendingOn := func(id string) {
		t.Helper()
		waitFor(t, "approval "+id, func() bool {
			v, _ := e.Get(ctx, ref.RunID)
			for _, p := range v.Pending {
				if p.CallID == id {
					return v.Record.Status == store.RunWaiting
				}
			}
			return false
		})
	}
	pendingOn("c1-j1")
	if err := e.Decide(ctx, runtime.Decision{CallID: "c1-j1", Approve: true}); err != nil {
		t.Fatal(err)
	}
	pendingOn("c1-j2")
	if err := e.Decide(ctx, runtime.Decision{CallID: "c1-j2", Approve: false}); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, ref.RunID)
	out := jsResult(t, v, "c1")
	if !strings.Contains(out, `"wrote one"`) || !strings.Contains(out, "refused: tool call denied by the user") {
		t.Fatalf("out: %s", out)
	}
	mu.Lock()
	defer mu.Unlock()
	if writes["one"] != 1 || writes["two"] != 0 {
		t.Fatalf("writes: %v", writes)
	}
	assertProtocolValid(t, viewMessages(v))
}

// Nested call records of several js_eval calls in one run get their own
// (turn, idx) keys: none collides with another or with a top-level call.
func TestInterpreterNestedRecordsPerRun(t *testing.T) {
	writes := 0
	write := funcTool("write_note", tool.EffectExternalWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		writes++
		return tool.TextResult("written", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: jsMsg("c1", `return await tools.writeNote({});`)},
		{Message: jsMsg("c2", `await tools.writeNote({}); return await tools.writeNote({});`)},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t, write), Workdir: t.TempDir(), Retry: fastRetry(),
		Interpreter: &runtime.InterpreterConfig{Tools: []string{"*"}, Timeout: 3 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("js_eval", "write_note"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	ids := map[string]bool{}
	for _, c := range v.Calls {
		ids[c.CallID] = c.Status == store.CallSucceeded
	}
	for _, id := range []string{"c1", "c1-j1", "c2", "c2-j1", "c2-j2"} {
		if !ids[id] {
			t.Fatalf("call %s missing or not succeeded: %+v", id, v.Calls)
		}
	}
	if writes != 3 || !strings.Contains(jsResult(t, v, "c2"), `"written"`) {
		t.Fatalf("writes=%d c2=%q", writes, jsResult(t, v, "c2"))
	}
}
