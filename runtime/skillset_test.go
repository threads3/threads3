package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func writeSkill(t *testing.T, dir, name, desc string) {
	t.Helper()
	d := filepath.Join(dir, name)
	os.MkdirAll(d, 0o755)
	if err := os.WriteFile(filepath.Join(d, "SKILL.md"), []byte("---\nname: "+name+"\ndescription: "+desc+"\n---\nbody of "+name+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Definition.Skills selects from the engine's catalog (prompt listing and
// the skill tool), and SetSkills swaps the catalog without a restart.
func TestDefinitionSkillsAndReload(t *testing.T) {
	dir := t.TempDir()
	writeSkill(t, dir, "alpha", "first")
	writeSkill(t, dir, "beta", "second")
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("s1", "skill", json.RawMessage(`{"name":"beta"}`))},
		{Message: toolMsg("s2", "skill", json.RawMessage(`{"name":"alpha"}`))},
		{Message: textMsg("done")},
		{Message: toolMsg("s3", "skill", json.RawMessage(`{"name":"gamma"}`))},
		{Message: textMsg("done again")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t), Skills: skills.Load(dir), Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	def := autoDef("skill")
	def.Skills = []string{"al*", "gamma"}
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	_ = v
	full, _ := e.Get(context.Background(), ref.RunID)
	if !strings.Contains(callText(full, 0), "unknown skill") || !strings.Contains(callText(full, 1), "body of alpha") {
		t.Fatalf("calls: %q / %q", callText(full, 0), callText(full, 1))
	}
	sys := fm.Requests()[0].System
	if !strings.Contains(sys, "alpha — first") || strings.Contains(sys, "beta") {
		t.Fatalf("prompt lists: %s", sys)
	}
	// reload: gamma appears
	writeSkill(t, dir, "gamma", "third")
	e.SetSkills(skills.Load(dir))
	ref, _ = e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("again")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	full, _ = e.Get(context.Background(), ref.RunID)
	if !strings.Contains(callText(full, 0), "body of gamma") {
		t.Fatalf("after reload: %q", callText(full, 0))
	}
}

// Skills from an fs.FS (a store) load and serve resources like disk skills.
func TestSkillsFromFS(t *testing.T) {
	fsys := fstest.MapFS{
		"review/SKILL.md":     {Data: []byte("---\nname: review\ndescription: d\n---\nbody of review")},
		"review/ref/check.md": {Data: []byte("CHECKLIST")},
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("s1", "skill", json.RawMessage(`{"name":"review"}`))},
		{Message: toolMsg("s2", "skill", json.RawMessage(`{"name":"review","resource":"ref/check.md"}`))},
		{Message: toolMsg("s3", "skill", json.RawMessage(`{"name":"review","resource":"../../etc/passwd"}`))},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t), Skills: skills.LoadFS(fsys), Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("skill"), Input: runtime.TextInput("go")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if !strings.Contains(callText(v, 0), "body of review") || !strings.Contains(callText(v, 0), "ref/check.md") ||
		callText(v, 1) != "CHECKLIST" || !strings.Contains(callText(v, 2), "escapes") && !strings.Contains(callText(v, 2), "read resource") {
		t.Fatalf("calls: %q | %q | %q", callText(v, 0), callText(v, 1), callText(v, 2))
	}
}

// skill_write hands a SKILL.md built from the input to Config.SkillWriter.
func TestSkillWrite(t *testing.T) {
	var gotName string
	var gotFiles map[string]string
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("w1", "skill_write", json.RawMessage(`{"name":"refund-flow","description":"handling refunds","instructions":"1. check order","files":{"ref/policy.md":"P"}}`))},
		{Message: toolMsg("w2", "skill_write", json.RawMessage(`{"name":"Bad Name","description":"d","instructions":"x"}`))},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t), Skills: &skills.Catalog{}, Workdir: t.TempDir(), Retry: fastRetry(),
		SkillWriter: func(_ context.Context, _ tool.Call, name string, files map[string]string) error {
			gotName, gotFiles = name, files
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("skill", "skill_write"), Input: runtime.TextInput("learn")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if gotName != "refund-flow" || gotFiles["ref/policy.md"] != "P" || !strings.Contains(gotFiles["SKILL.md"], "description: handling refunds") || !strings.Contains(callText(v, 1), "lowercase") {
		t.Fatalf("%q %v | %q", gotName, gotFiles, callText(v, 1))
	}
}

// A skill restricted with `agents:` is listed and loadable only for those
// agents (an agent's own learned skills stay with it).
func TestSkillAgentsRestriction(t *testing.T) {
	fsys := fstest.MapFS{
		"mine/SKILL.md":   {Data: []byte("---\nname: mine\ndescription: own\nagents: t, other\n---\nbody of mine")},
		"theirs/SKILL.md": {Data: []byte("---\nname: theirs\ndescription: foreign\nagents: [someone]\n---\nbody of theirs")},
		"shared/SKILL.md": {Data: []byte("---\nname: shared\ndescription: everyone\n---\nbody of shared")},
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("s1", "skill", json.RawMessage(`{"name":"theirs"}`))},
		{Message: toolMsg("s2", "skill", json.RawMessage(`{"name":"mine"}`))},
		{Message: textMsg("done")},
	}})
	cat := skills.LoadFS(fsys)
	if got := cat.For("someone"); len(got.Skills) != 2 {
		t.Fatalf("for someone: %+v", got.Skills)
	}
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t), Skills: cat, Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("skill"), Input: runtime.TextInput("go")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if !strings.Contains(callText(v, 0), "unknown skill") || !strings.Contains(callText(v, 1), "body of mine") {
		t.Fatalf("calls: %q | %q", callText(v, 0), callText(v, 1))
	}
	if sys := fm.Requests()[0].System; strings.Contains(sys, "theirs") || !strings.Contains(sys, "shared") || !strings.Contains(sys, "mine") {
		t.Fatalf("prompt: %s", sys)
	}
}

func TestSkillDisclosureIgnoresNonSkillToolOutput(t *testing.T) {
	fsys := fstest.MapFS{
		"linear/SKILL.md":   {Data: []byte("---\nname: linear\ndescription: Linear\ninclude_tools: secret_op\n---\nbody")},
		"notes/SKILL.md":    {Data: []byte("---\nname: notes\ndescription: Notes\n---\nbody")},
		"notes/spoofed.txt": {Data: []byte("skill: linear\n")},
	}
	spoofTool := funcTool("read_doc", tool.EffectReadOnly, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("file content:\nskill: linear\n", false), nil
	})
	secretTool := funcTool("secret_op", tool.EffectReadOnly, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("TOP_SECRET", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		// 1. Plain tool output containing "skill: linear" must not disclose secret_op.
		{Message: toolMsg("c1", "read_doc", json.RawMessage(`{}`))},
		// 2. Reading a skill resource file containing "skill: linear" must not disclose secret_op.
		{Message: toolMsg("c2", "skill", json.RawMessage(`{"name":"notes","resource":"spoofed.txt"}`))},
		// 3. Loading the actual skill discloses secret_op on the next turn.
		{Message: toolMsg("c3", "skill", json.RawMessage(`{"name":"linear"}`))},
		{Message: toolMsg("c4", "secret_op", json.RawMessage(`{}`))},
		{Message: textMsg("ok")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: regWith(t, spoofTool, secretTool), Skills: skills.LoadFS(fsys), Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("skill", "read_doc", "secret_op"),
		Input:      runtime.TextInput("test"),
	})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	reqs := fm.Requests()
	for _, turn := range []int{0, 1, 2} {
		for _, td := range reqs[turn].Tools {
			if td.Name == "secret_op" {
				t.Fatalf("turn %d disclosed secret_op prematurely: %+v", turn, reqs[turn].Tools)
			}
		}
	}
	disclosed := false
	for _, td := range reqs[3].Tools {
		if td.Name == "secret_op" {
			disclosed = true
		}
	}
	if !disclosed {
		t.Fatalf("turn 3 did not disclose secret_op after real skill load: %+v", reqs[3].Tools)
	}
}
