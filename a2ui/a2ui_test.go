package a2ui

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

const form = `{"version":"1.0","createSurface":{"surfaceId":"order","catalogId":"` + BasicCatalogID + `","sendDataModel":true,
"components":[
 {"id":"root","component":"Column","children":["title","qty","send"]},
 {"id":"title","component":"Text","text":{"@path":"/title"}},
 {"id":"qty","component":"TextField","label":"Quantity","value":{"@path":"/qty"},"variant":"number"},
 {"id":"send_label","component":"Text","text":"Order"},
 {"id":"send","component":"Button","child":"send_label","variant":"primary","action":{"event":{"name":"place_order","context":{"qty":{"@path":"/qty"}}}}}
],"dataModel":{"title":"Coffee","qty":1}}}`

func msgs(s ...string) []json.RawMessage {
	out := make([]json.RawMessage, len(s))
	for i, m := range s {
		out[i] = json.RawMessage(m)
	}
	return out
}

func TestValidate(t *testing.T) {
	if err := Validate(msgs(form,
		`{"version":"1.0","updateDataModel":{"surfaceId":"order","path":"/qty","value":2}}`,
		`{"version":"1.0","deleteSurface":{"surfaceId":"order"}}`)); err != nil {
		t.Fatalf("valid messages refused: %v", err)
	}
	for name, c := range map[string]struct{ msg, want string }{
		"unknown component": {strings.Replace(form, `"component":"Column"`, `"component":"Carousel"`, 1), "schema"},
		"no root":           {strings.Replace(form, `"id":"root"`, `"id":"top"`, 1), `"root"`},
		"missing child":     {strings.Replace(form, `"child":"send_label"`, `"child":"nope"`, 1), `references "nope"`},
		"bad id":            {strings.Replace(form, `"id":"title"`, `"id":"the-title"`, 1), "identifier"},
		"duplicate id":      {strings.Replace(form, `"id":"qty"`, `"id":"title"`, 1), "used twice"},
		"other catalog":     {strings.Replace(form, BasicCatalogID, "https://x.example/cat.json", 1), "catalogId"},
		"two kinds":         {`{"version":"1.0","deleteSurface":{"surfaceId":"a"},"updateDataModel":{"surfaceId":"a","value":1}}`, "schema"},
		"script url":        {`{"version":"1.0","createSurface":{"surfaceId":"s","catalogId":"` + BasicCatalogID + `","components":[{"id":"root","component":"Image","url":"javascript:alert(1)"}]}}`, "not allowed"},
	} {
		err := Validate(msgs(c.msg))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v (want %q)", name, err, c.want)
		}
	}
}

func TestSafeURL(t *testing.T) {
	for u, ok := range map[string]bool{
		"https://example.com/a.png": true, "http://x/y": true, "data:image/png;base64,AA": true, "/img/a.png": true, "a.png": true,
		"javascript:alert(1)": false, "JavaScript:x": false, "file:///etc/passwd": false, "//evil.com/x": false, `\\evil`: false,
		"https:host": false, "https:///x": false, " ht\ttps://x": false, "": false, "blob:abc": false,
	} {
		if SafeURL(u) != ok {
			t.Errorf("SafeURL(%q) = %v", u, !ok)
		}
	}
}

func TestToolAndTranscript(t *testing.T) {
	ctx := context.Background()
	in, _ := json.Marshal(Input{Messages: msgs(form)})
	res, err := Tool().Execute(ctx, tool.Call{Input: in})
	if err != nil || res.IsError || !strings.Contains(schema.Text(res.Content), "order") {
		t.Fatalf("%+v %v", res, err)
	}
	bad, _ := json.Marshal(Input{Messages: msgs(`{"version":"1.0","createSurface":{"surfaceId":"x","components":[{"id":"top","component":"Text","text":"a"}]}}`)})
	if res, _ := Tool().Execute(ctx, tool.Call{Input: bad}); !res.IsError || !strings.Contains(schema.Text(res.Content), "root") {
		t.Fatalf("invalid call: %+v", res)
	}
	transcript := []schema.Message{
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: ToolName, Input: bad}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1", ToolName: ToolName, IsError: true}}},
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: ToolName, Input: in}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c2", ToolName: ToolName}}},
	}
	if got := Rendered(transcript); len(got) != 1 || !strings.Contains(string(got[0]), `"surfaceId":"order"`) {
		t.Fatalf("rendered: %s", got)
	}
}

const ticketCatalog = `{"catalogId":"example.com:tickets","components":{
 "Ticket":{"type":"object","properties":{"component":{"const":"Ticket"},"title":{"type":"string"},"seats":{"type":"integer"}},"required":["component","title"]}},
 "$defs":{"anyComponent":{"oneOf":[{"$ref":"#/components/Ticket"}]}}}`

func TestCustomCatalogAndLimits(t *testing.T) {
	v, err := NewValidator(ValidatorOptions{Catalog: &Catalog{Schema: json.RawMessage(ticketCatalog)}, Limits: Limits{Messages: 1}})
	if err != nil {
		t.Fatal(err)
	}
	ok := `{"version":"1.0","createSurface":{"surfaceId":"t","catalogId":"example.com:tickets","components":[{"id":"root","component":"Ticket","title":"Opera","seats":2}]}}`
	if err := v.Validate(msgs(ok)); err != nil {
		t.Fatalf("custom component refused: %v", err)
	}
	if err := v.Validate(msgs(form)); err == nil || !strings.Contains(err.Error(), "Ticket") {
		t.Fatalf("basic surface on a custom catalog: %v", err)
	}
	if err := v.Validate(msgs(ok, ok)); err == nil || !strings.Contains(err.Error(), "at most 1 messages") {
		t.Fatalf("limit: %v", err)
	}
	tl, err := NewTool(Options{Name: "show_ticket", Validator: v})
	if err != nil || tl.Spec().Name != "show_ticket" || !strings.Contains(tl.Spec().Description, "Ticket") {
		t.Fatalf("%v %+v", err, tl.Spec())
	}
	if _, err := NewValidator(ValidatorOptions{Catalog: &Catalog{Schema: json.RawMessage(`{"catalogId":"x"}`)}}); err == nil {
		t.Fatal("a catalog without anyComponent accepted")
	}
	strict, _ := NewValidator(ValidatorOptions{URLAllowed: func(u string) bool { return strings.HasPrefix(u, "https://cdn.example/") }})
	img := `{"version":"1.0","createSurface":{"surfaceId":"s","catalogId":"` + BasicCatalogID + `","components":[{"id":"root","component":"Image","url":"https://other.example/a.png"}]}}`
	if err := strict.Validate(msgs(img)); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("URL policy: %v", err)
	}
}

// A deterministic tool shows UI through its result; channels find it next
// to render_ui calls (and under renamed render tools with RenderedBy).
func TestResultUIAndRenderedBy(t *testing.T) {
	res, err := Result(nil, msgs(form), "")
	if err != nil || res.IsError || len(ResultMessages(res.Content)) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if _, err := Result(nil, msgs(`{"version":"1.0","createSurface":{"surfaceId":"x","components":[{"id":"top","component":"Text","text":"a"}]}}`), ""); err == nil {
		t.Fatal("invalid UI accepted")
	}
	in, _ := json.Marshal(Input{Messages: msgs(`{"version":"1.0","deleteSurface":{"surfaceId":"order"}}`)})
	transcript := []schema.Message{
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "menu"}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1", ToolName: "menu", Content: res.Content}}},
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "show", Input: in}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c2", ToolName: "show"}}},
	}
	if got := Rendered(transcript); len(got) != 1 {
		t.Fatalf("rendered: %s", got)
	}
	if got := RenderedBy(transcript, "show"); len(got) != 2 || !strings.Contains(string(got[1]), "deleteSurface") {
		t.Fatalf("rendered by: %s", got)
	}
}

func TestActionRoundTrip(t *testing.T) {
	a := Action{Name: "place_order", SurfaceID: "order", SourceComponentID: "send", UserMessage: "Ordered", Context: json.RawMessage(`{"qty":2}`)}
	text := ActionText(a, json.RawMessage(`{"qty":2,"title":"Coffee"}`))
	if !strings.HasPrefix(text, "[UI action] Ordered (place_order)\n") {
		t.Fatalf("text: %s", text)
	}
	got, dm, ok := ParseAction(text)
	if !ok || got.Name != "place_order" || string(got.Context) != `{"qty":2}` || !strings.Contains(string(dm), "Coffee") || got.Timestamp == "" {
		t.Fatalf("%+v %s %v", got, dm, ok)
	}
	ev, _ := json.Marshal(map[string]any{"version": Version, "action": got})
	if err := ValidateEvent(ev); err != nil {
		t.Fatalf("event: %v", err)
	}
	if _, _, ok := ParseAction("hello"); ok {
		t.Fatal("plain text parsed as an action")
	}
}
