package tool

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

type nestedIn struct {
	Query string         `json:"q" desc:"搜索词"`
	Limit int            `json:"limit,omitempty" desc:"最大条数"`
	Page  *int           `json:"page"`
	Tags  []string       `json:"tags"`
	Attrs map[string]int `json:"attrs,omitempty"`
	When  time.Time      `json:"when,omitempty"`
	Mode  string         `json:"mode" enum:"fast,full"`
	Inner innerIn        `json:"inner"`
	Extra any            `json:"extra,omitempty"`
	Skip  string         `json:"-"`
	//lint:ignore U1000 unexported fields must stay out of the schema
	priv int
}

type innerIn struct {
	Name  string  `json:"name"`
	Score float64 `json:"score,omitempty"`
}

func TestTypedSchema(t *testing.T) {
	tl := Typed(Spec{Name: "search", Version: "1"}, func(ctx context.Context, c Call, in nestedIn) (Result, error) {
		return TextResult("ok", false), nil
	})
	var got map[string]any
	if err := json.Unmarshal(tl.Spec().InputSchema, &got); err != nil {
		t.Fatal(err)
	}
	props := got["properties"].(map[string]any)
	// required: q, tags, inner, mode (limit/page/attrs/when/extra optional)
	req := map[string]bool{}
	for _, r := range got["required"].([]any) {
		req[r.(string)] = true
	}
	for _, want := range []string{"q", "tags", "inner", "mode"} {
		if !req[want] {
			t.Errorf("missing required %s: %v", want, got["required"])
		}
	}
	for _, opt := range []string{"limit", "page", "attrs", "when", "extra"} {
		if req[opt] {
			t.Errorf("%s should be optional", opt)
		}
	}
	if props["q"].(map[string]any)["description"] != "搜索词" {
		t.Error("desc tag")
	}
	if props["limit"].(map[string]any)["type"] != "integer" {
		t.Error("int kind")
	}
	if props["tags"].(map[string]any)["items"].(map[string]any)["type"] != "string" {
		t.Error("slice items")
	}
	if props["attrs"].(map[string]any)["additionalProperties"].(map[string]any)["type"] != "integer" {
		t.Error("map additionalProperties")
	}
	if props["when"].(map[string]any)["format"] != "date-time" {
		t.Error("time format")
	}
	if props["mode"].(map[string]any)["enum"] == nil || props["mode"].(map[string]any)["type"] != "string" {
		t.Error("enum tag")
	}
	if props["inner"].(map[string]any)["type"] != "object" {
		t.Error("nested struct")
	}
	if _, has := props["Skip"]; has {
		t.Error("json:\"-\" must be skipped")
	}
	if _, has := props["priv"]; has {
		t.Error("unexported must be skipped")
	}
	if got["additionalProperties"] != false {
		t.Error("top-level additionalProperties")
	}
}

func TestTypedExecute(t *testing.T) {
	var seen nestedIn
	tl := Typed(Spec{Name: "search", Version: "1"}, func(ctx context.Context, c Call, in nestedIn) (Result, error) {
		seen = in
		return TextResult("found "+in.Query, false), nil
	})
	res, err := tl.Execute(context.Background(), Call{Input: json.RawMessage(`{"q":"hi","tags":["a"],"mode":"fast","inner":{"name":"x"},"page":2}`)})
	if err != nil || res.IsError {
		t.Fatalf("execute: %v %+v", err, res)
	}
	if seen.Query != "hi" || *seen.Page != 2 || seen.Inner.Name != "x" {
		t.Fatalf("decoded: %+v", seen)
	}
	// unknown field → IsError "invalid arguments"
	res, err = tl.Execute(context.Background(), Call{Input: json.RawMessage(`{"q":"x","tags":[],"mode":"fast","inner":{"name":"","nope":1}}`)})
	if err != nil || !res.IsError || !strings.Contains(res.Content[0].Text, "invalid arguments") {
		t.Fatalf("unknown field: %+v %v", res, err)
	}
	// custom schema wins over derivation
	tl2 := Typed(Spec{Name: "s", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(ctx context.Context, c Call, in nestedIn) (Result, error) {
		return TextResult("ok", false), nil
	})
	if string(tl2.Spec().InputSchema) != `{"type":"object"}` {
		t.Error("custom schema must win")
	}
}

func TestTypedCycle(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("cycle must panic")
		}
	}()
	type loop struct {
		Next *loop `json:"next,omitempty"`
	}
	Typed(Spec{Name: "x"}, func(ctx context.Context, c Call, in loop) (Result, error) {
		return TextResult("", false), nil
	})
}

func TestTypedEmptyInputIsEmptyObject(t *testing.T) {
	type opt struct {
		Q string `json:"q,omitempty"`
	}
	tl := Typed(Spec{Name: "opt"}, func(ctx context.Context, c Call, in opt) (Result, error) {
		return TextResult("q="+in.Q, false), nil
	})
	res, err := tl.Execute(context.Background(), Call{})
	if err != nil || res.IsError || res.Content[0].Text != "q=" {
		t.Fatalf("empty input: %+v %v", res, err)
	}
}

func TestTypedConstraintTags(t *testing.T) {
	type query struct {
		Limit int      `json:"limit" min:"1" max:"100" default:"20"`
		Code  string   `json:"code" min:"3" max:"8" pattern:"^[A-Z]+$" default:"ABC"`
		Tags  []string `json:"tags,omitempty" min:"1" max:"3"`
		Flag  bool     `json:"flag,omitempty" default:"true"`
	}
	tl := Typed(Spec{Name: "search"}, func(_ context.Context, _ Call, in query) (Result, error) {
		return TextResult(in.Code, false), nil
	})
	sp := tl.Spec()
	var sc map[string]any
	if err := json.Unmarshal(sp.InputSchema, &sc); err != nil {
		t.Fatal(err)
	}
	props := sc["properties"].(map[string]any)
	limit := props["limit"].(map[string]any)
	if limit["minimum"] != float64(1) || limit["maximum"] != float64(100) || limit["default"] != float64(20) {
		t.Fatalf("limit schema: %+v", limit)
	}
	code := props["code"].(map[string]any)
	if code["minLength"] != float64(3) || code["maxLength"] != float64(8) || code["pattern"] != "^[A-Z]+$" || code["default"] != "ABC" {
		t.Fatalf("code schema: %+v", code)
	}
	tags := props["tags"].(map[string]any)
	if tags["minItems"] != float64(1) || tags["maxItems"] != float64(3) {
		t.Fatalf("tags schema: %+v", tags)
	}
	flag := props["flag"].(map[string]any)
	if flag["default"] != true {
		t.Fatalf("flag schema: %+v", flag)
	}

	// JSON Schema validator enforces the derived constraints at runtime.
	if err := Validate(sp, json.RawMessage(`{"limit":10,"code":"HELLO","tags":["a"]}`)); err != nil {
		t.Fatalf("valid input rejected: %v", err)
	}
	for _, bad := range []string{
		`{"limit":0,"code":"HELLO"}`,
		`{"limit":101,"code":"HELLO"}`,
		`{"limit":10,"code":"ab"}`,
		`{"limit":10,"code":"lower"}`,
		`{"limit":10,"code":"HELLO","tags":[]}`,
		`{"limit":10,"code":"HELLO","tags":["a","b","c","d"]}`,
	} {
		if err := Validate(sp, json.RawMessage(bad)); err == nil {
			t.Errorf("invalid input %s unexpectedly accepted", bad)
		}
	}
}
