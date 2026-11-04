package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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
	t.Run("a tool that changes things is refused", func(t *testing.T) {
		out := run(t, `try { await tools.writeNote({}); return "ran"; } catch (e) { return "refused: " + e.message; }`)
		if writes != 0 || !strings.Contains(out, "refused") || !strings.Contains(out, "call it directly") {
			t.Fatalf("writes %d, out: %s", writes, out)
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
