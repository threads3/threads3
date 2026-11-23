package tool_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/threads3/threads3/tool"
)

func ExampleReadOnly() {
	type weatherIn struct {
		City string `json:"city" desc:"City name"`
	}
	weather := tool.ReadOnly("weather", "Current weather", func(_ context.Context, in weatherIn) (string, error) {
		return "sunny in " + in.City, nil
	})
	res, _ := weather.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"city":"Oslo"}`)})
	fmt.Println(weather.Spec().Effect, res.Content[0].Text)
	// Output:
	// read_only sunny in Oslo
}

func TestSimpleConstructors(t *testing.T) {
	type in struct {
		Name string `json:"name" desc:"Target"`
	}
	type out struct {
		OK   bool   `json:"ok"`
		Call string `json:"call"`
	}

	ro := tool.ReadOnly("lookup", "Look up item", func(ctx context.Context, a in) (out, error) {
		c, ok := tool.CallFrom(ctx)
		if !ok {
			return out{}, errors.New("missing call in ctx")
		}
		if a.Name == "bad" {
			return out{}, tool.UserError("unknown item %q", a.Name)
		}
		if a.Name == "boom" {
			return out{}, errors.New("db down")
		}
		return out{OK: true, Call: c.CallID}, nil
	}, tool.WithTimeout(5*time.Second), tool.WithVersion("2"))

	sp := ro.Spec()
	if sp.Effect != tool.EffectReadOnly || sp.Version != "2" || sp.Timeout != 5*time.Second {
		t.Fatalf("unexpected spec: %+v", sp)
	}

	res, err := ro.Execute(context.Background(), tool.Call{CallID: "c9", Input: json.RawMessage(`{"name":"ok"}`)})
	if err != nil || res.IsError || res.Content[0].Text != `{"ok":true,"call":"c9"}` {
		t.Fatalf("ok call: res=%+v err=%v", res, err)
	}

	res, err = ro.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"name":"bad"}`)})
	if err != nil || !res.IsError || res.Content[0].Text != `unknown item "bad"` {
		t.Fatalf("user error: res=%+v err=%v", res, err)
	}

	if _, err := ro.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"name":"boom"}`)}); err == nil {
		t.Fatal("expected infrastructure error")
	}

	wr := tool.Write("save", "Save", func(_ context.Context, a in) (string, error) { return a.Name, nil })
	if wr.Spec().Effect != tool.EffectWorkspaceWrite {
		t.Fatalf("write effect = %q", wr.Spec().Effect)
	}
	ext := tool.External("send", "Send", func(_ context.Context, a in) (tool.Result, error) {
		return tool.TextResult("sent "+a.Name, false), nil
	}, tool.WithIdempotent(), tool.WithDeferLoading())
	if ext.Spec().Effect != tool.EffectExternalWrite || !ext.Spec().Idempotent || !ext.Spec().DeferLoading {
		t.Fatalf("external spec = %+v", ext.Spec())
	}
	res, err = ext.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"name":"mail"}`)})
	if err != nil || res.IsError || res.Content[0].Text != "sent mail" {
		t.Fatalf("external result = %+v err=%v", res, err)
	}

	noArgs := tool.NoArgs("status", "Current status", func(context.Context) (string, error) {
		return "healthy", nil
	})
	if noArgs.Spec().Effect != tool.EffectReadOnly {
		t.Fatalf("noArgs effect = %q", noArgs.Spec().Effect)
	}
	if err := tool.Validate(noArgs.Spec(), json.RawMessage(`{}`)); err != nil {
		t.Fatalf("validate empty object: %v", err)
	}
	res, err = noArgs.Execute(context.Background(), tool.Call{})
	if err != nil || res.IsError || res.Content[0].Text != "healthy" {
		t.Fatalf("noArgs result = %+v err=%v", res, err)
	}
}
