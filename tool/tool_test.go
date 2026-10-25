package tool

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/threads3/framework/schema"
)

func spec(name string) Spec {
	return Spec{
		Name:    name,
		Version: "1",
		Effect:  EffectReadOnly,
		InputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {"path": {"type": "string"}},
			"required": ["path"],
			"additionalProperties": false
		}`),
	}
}

func TestRegistry(t *testing.T) {
	r := NewRegistry()
	t1 := Func(spec("b_tool"), nil)
	t2 := Func(spec("a_tool"), nil)
	if err := r.Register(t1); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := r.Register(t2); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := r.Register(Func(spec("b_tool"), nil)); err == nil {
		t.Fatal("duplicate register should fail")
	}
	if err := r.Register(Func(Spec{Name: "bad name!"}, nil)); err == nil {
		t.Fatal("invalid name should fail")
	}
	if _, ok := r.Get("a_tool"); !ok {
		t.Fatal("Get a_tool")
	}
	if _, ok := r.Get("nope"); ok {
		t.Fatal("Get should miss")
	}
	defs := r.Defs()
	if len(defs) != 2 || defs[0].Name != "a_tool" || defs[1].Name != "b_tool" {
		t.Fatalf("defs = %+v", defs)
	}
}

func TestFunc(t *testing.T) {
	f := Func(spec("echo"), func(ctx context.Context, c Call) (Result, error) {
		return TextResult("ok", false), nil
	})
	res, err := f.Execute(context.Background(), Call{Input: json.RawMessage(`{"path":"x"}`)})
	if err != nil || res.Content[0].Text != "ok" {
		t.Fatalf("res=%+v err=%v", res, err)
	}
}

func TestValidate(t *testing.T) {
	s := spec("t")
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"valid", `{"path":"a.txt"}`, false},
		{"missing required", `{}`, true},
		{"wrong type", `{"path":3}`, true},
		{"extra prop", `{"path":"x","zzz":1}`, true},
		{"not json", `{`, true},
		{"empty input treated as {}", ``, true},
	}
	for _, tt := range tests {
		err := Validate(s, json.RawMessage(tt.input))
		if tt.wantErr && err == nil {
			t.Errorf("%s: expected error", tt.name)
		}
		if !tt.wantErr && err != nil {
			t.Errorf("%s: %v", tt.name, err)
		}
	}
}

func TestValidateNoSchema(t *testing.T) {
	if err := Validate(Spec{Name: "x"}, json.RawMessage(`anything`)); err != nil {
		t.Fatalf("no-schema validate: %v", err)
	}
}

func TestValidateInvalidSchema(t *testing.T) {
	s := Spec{Name: "x", InputSchema: json.RawMessage(`{`)}
	if err := Validate(s, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected compile error")
	}
}

func TestValidateErrorIsSchemaError(t *testing.T) {
	err := Validate(spec("t"), json.RawMessage(`{}`))
	var se *schema.Error
	if !errors.As(err, &se) || se.Code != schema.CodeInvalidInput {
		t.Fatalf("err = %v", err)
	}
}

func TestRegistryPutRemove(t *testing.T) {
	r := NewRegistry()
	a := Func(spec("demo"), nil)
	b := Func(Spec{Name: "demo", Version: "2", Description: "v2"}, nil)
	if err := r.Put(a); err != nil {
		t.Fatal(err)
	}
	if got, _ := r.Get("demo"); got != a {
		t.Fatal("Put did not register")
	}
	if err := r.Put(b); err != nil {
		t.Fatal(err)
	}
	if got, _ := r.Get("demo"); got != b {
		t.Fatal("Put did not replace")
	}
	if err := r.Put(Func(Spec{Name: "bad name!"}, nil)); err == nil {
		t.Fatal("Put accepted invalid name")
	}
	if !r.Remove("demo") || r.Remove("demo") {
		t.Fatal("Remove did not report existence")
	}
	if _, ok := r.Get("demo"); ok {
		t.Fatal("tool still present after Remove")
	}
}
