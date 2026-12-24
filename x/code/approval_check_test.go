package code_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/x/code"
)

func TestConditionalApproval(t *testing.T) {
	edited := json.RawMessage(`{"path":"edited.txt","content":"new"}`)
	token := json.RawMessage(`"generation-4"`)
	for _, tc := range []struct {
		name       string
		answer     deep.Decision
		deny       bool
		wantChecks int
		written    string
		failure    string
	}{
		{"approve", deep.Decision{Type: deep.ApproveIf, Condition: token}, false, 1, "original.txt", ""},
		{"changed", deep.Decision{Type: deep.ApproveIf, Condition: token}, true, 1, "", "approval condition failed: changed"},
		{"edited", deep.Decision{Type: deep.EditIf, Args: edited, Condition: token}, false, 1, "edited.txt", ""},
		{"edited conflict", deep.Decision{Type: deep.EditIf, Args: edited, Condition: token}, true, 1, "", "approval condition failed: changed"},
		{"missing", deep.Decision{Type: deep.ApproveIf}, false, 0, "", "condition required"},
		{"null", deep.Decision{Type: deep.EditIf, Args: edited, Condition: json.RawMessage("null")}, false, 0, "", "condition required"},
		{"malformed edit", deep.Decision{Type: deep.EditIf, Args: json.RawMessage(`{"path":123}`), Condition: token}, false, 0, "", "invalid"},
		{"unexpected arguments", deep.Decision{Type: deep.ApproveIf, Args: edited, Condition: token}, false, 0, "", "replacement arguments"},
		{"unconditional with condition", deep.Decision{Type: deep.Approve, Condition: token}, false, 0, "", "requires approve_if"},
		{"ordinary approval", deep.Decision{Type: deep.Approve}, false, 0, "original.txt", ""},
		{"reject", deep.Decision{Type: deep.Reject}, false, 0, "", "rejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workdir, conf := setupProject(t)
			m := fake.New(fake.Config{Steps: []fake.Step{
				callStep("write", "write_file", `{"path":"original.txt","content":"new"}`),
				textStep("done"), textStep("next turn"),
			}})
			checks := 0
			check := func(_ context.Context, c tool.Call, raw json.RawMessage) error {
				checks++
				expected := "original.txt"
				if tc.answer.Type == deep.EditIf {
					expected = "edited.txt"
				}
				if c.CallID != "write" || !strings.Contains(string(c.Input), expected) || string(raw) != string(token) {
					return errors.New("incorrect condition or arguments")
				}
				c.Input[0] = 'X' // Changing the inspection copy must not change the actual call.
				if tc.deny {
					return errors.New("changed")
				}
				return nil
			}
			a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk, ApprovalChecks: map[string]deep.ApprovalCheck{"write_file": check}})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			res, err := a.Invoke(ctx, "", deep.Prompt("write"))
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
				t.Fatalf("expected one pending write, got %v", res.Status)
			}
			key := res.Pending[0].Key
			req := deep.Requests(res)[key]
			if !slices.Contains(req.Allowed, deep.ApproveIf) || !slices.Contains(req.Allowed, deep.EditIf) || checks != 0 {
				t.Fatalf("conditional decisions not offered: %+v, checks=%d", req, checks)
			}
			res, err = a.Resume(ctx, res.Thread, map[string]any{key: tc.answer})
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != agent.StatusReady {
				t.Fatalf("resume status: %s", res.Status)
			}
			found := false
			for _, msg := range res.Messages {
				for _, block := range msg.Content {
					if block.Type != schema.BlockToolResult || block.ToolCallID != "write" {
						continue
					}
					found = true
					if block.IsError != (tc.failure != "") || len(block.Content) == 0 || !strings.Contains(block.Content[0].Text, tc.failure) {
						t.Fatalf("unexpected result: %+v", block)
					}
				}
			}
			if !found {
				t.Fatal("missing tool outcome")
			}
			for _, name := range []string{"original.txt", "edited.txt"} {
				b, err := os.ReadFile(filepath.Join(workdir, name))
				if (name == tc.written && (err != nil || string(b) != "new")) || (name != tc.written && !os.IsNotExist(err)) {
					t.Fatalf("unexpected file %q: %s %v", name, b, err)
				}
			}
			if _, err := a.Invoke(ctx, res.Thread, deep.Prompt("continue")); err != nil {
				t.Fatal(err)
			}
			if checks != tc.wantChecks {
				t.Fatalf("ran %d checks during execution and replay, want %d", checks, tc.wantChecks)
			}
		})
	}
}

func TestApprovalChecksUpgradePreservesPendingPrompt(t *testing.T) {
	dir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("write", "write_file", `{"path":"prior.txt","content":"before"}`), textStep("done"),
	}})
	cfg := code.Config{Workdir: dir, ConfigDir: conf, ApprovalMode: code.ModeAsk,
		ApprovalChecks: map[string]deep.ApprovalCheck{"edit_file": func(context.Context, tool.Call, json.RawMessage) error { return nil }},
	}
	a, err := code.New(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.Invoke(ctx, "", deep.Prompt("write"))
	if err != nil || len(first.Pending) != 1 {
		t.Fatalf("initial approval: %+v %v", first, err)
	}
	key := first.Pending[0].Key
	if slices.Contains(deep.Requests(first)[key].Allowed, deep.ApproveIf) {
		t.Fatal("unexpected opt-in")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.ApprovalChecks["write_file"] = func(context.Context, tool.Call, json.RawMessage) error { return errors.New("new rule") }
	b, err := code.New(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	res, err := b.Resume(ctx, first.Thread, map[string]any{key: deep.Decision{Type: deep.Approve}})
	if err != nil || res.Status != agent.StatusReady {
		t.Fatalf("resume with existing prompt: %+v %v", res, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "prior.txt")); err != nil || string(data) != "before" {
		t.Fatalf("prior task: %q %v", data, err)
	}
}
