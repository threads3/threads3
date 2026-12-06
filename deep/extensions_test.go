package deep_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestWithExtensions(t *testing.T) {
	type in struct {
		Q string `json:"q"`
	}
	var denied []string
	h := ext.NewHost()
	err := h.Load(ext.Func("kb", func(r *ext.Registry) error {
		if err := r.Prompt("kb", "Search the knowledge base first."); err != nil {
			return err
		}
		if err := r.Tool(tool.ReadOnly("kb_search", "search", func(_ context.Context, v in) (string, error) { return "found " + v.Q, nil })); err != nil {
			return err
		}
		return ext.Subscribe(r, ext.EventToolBefore, func(_ context.Context, ev *ext.ToolCallEvent) error {
			if ev.Name == "write_file" {
				denied = append(denied, ev.ID)
				return errDenied
			}
			return nil
		})
	}))
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("s", "kb_search", `{"q":"go"}`),
		call("w", "write_file", `{"file_path":"/a.md","content":"x"}`),
		text("ok"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithExtensions(h))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t1", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "s"); got != "found go" {
		t.Fatalf("kb_search = %q", got)
	}
	if got := toolText(res, "w"); !strings.Contains(got, "denied") || len(denied) != 1 {
		t.Fatalf("write_file = %q denied %v", got, denied)
	}
	snapAny := a.DevExtensions()
	snap, ok := snapAny.(ext.Snapshot)
	if !ok || !slices.Contains(snap.Loaded, "kb") || len(snap.Subscriptions) == 0 {
		t.Fatalf("extension snapshot %#v", snapAny)
	}
	entries, err := a.Entries(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if files := deep.Files.Get(entries); files["/a.md"] != nil {
		t.Fatal("denied write ran")
	}
	if !strings.Contains(m.Requests()[0].System, "Search the knowledge base first.") {
		t.Fatal("prompt section missing")
	}
	if _, err := deep.New(m, deep.WithExtensions(nil)); err == nil {
		t.Fatal("nil host accepted")
	}
}

var errDenied = errorString("read-only session")

type errorString string

func (e errorString) Error() string { return string(e) }

func TestWithExtensionsReachesSubAgents(t *testing.T) {
	var seen []string
	h := ext.NewHost()
	if err := h.Load(ext.Func("guard", func(r *ext.Registry) error {
		return ext.Subscribe(r, ext.EventToolBefore, func(_ context.Context, ev *ext.ToolCallEvent) error {
			seen = append(seen, ev.Name)
			if ev.Name == "write_file" {
				return errDenied
			}
			return nil
		})
	})); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t", "task", `{"description":"write a file","subagent_type":"general-purpose"}`),
		call("w", "write_file", `{"file_path":"/a.md","content":"x"}`),
		text("child done"),
		text("ok"),
	}})
	a, err := deep.New(m, deep.WithExtensions(h))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t1", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(seen, "write_file") {
		t.Fatalf("sub-agent tool call bypassed the extension seam: %v", seen)
	}
}

func TestWithExtensionsRefusesDeepTailBuiltins(t *testing.T) {
	h := ext.NewHost()
	if err := h.Load(ext.Func("approvals", func(r *ext.Registry) error {
		return r.Middleware(deep.HumanInTheLoop(map[string]deep.InterruptConfig{"write_file": {}}))
	})); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{text("ok")}})
	_, err := deep.New(m, deep.WithExtensions(h), deep.WithInterruptOn("write_file"))
	if err == nil || !strings.Contains(err.Error(), `"human_in_the_loop"`) {
		t.Fatalf("an extension approval gate must not be silently replaced: %v", err)
	}
}
