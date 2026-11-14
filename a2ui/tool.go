package a2ui

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Input is render_ui's argument.
type Input struct {
	Messages []json.RawMessage `json:"messages"`
}

func inputSchema(maxMessages int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"type":"object","properties":{"messages":{"type":"array","minItems":1,"maxItems":%d,
"description":"A2UI v1.0 messages, each an object with \"version\":\"1.0\" and exactly one of createSurface, updateComponents, updateDataModel, deleteSurface",
"items":{"type":"object"}}},"required":["messages"]}`, maxMessages))
}

// basicComponents is the Basic Catalog in brief.
const basicComponents = `Components (Basic Catalog): Text{text, variant caption|body}, Image{url, fit, variant icon|avatar|smallFeature|mediumFeature|largeFeature|header}, Icon{name}, Video{url}, AudioPlayer{url}, Row/Column{children, justify, align}, List{children, direction}, Card{child}, Tabs{tabs:[{title, child}]}, Divider{axis}, Modal{trigger, content}, Button{child (a Text id), variant default|primary|borderless, action:{"event":{"name":"submit_order","context":{"qty":{"@path":"/qty"}}}}}, TextField{label, value, placeholder, variant shortText|longText|number|obscured}, CheckBox{label, value}, ChoicePicker{label, options:[{label, value}], value (list), variant mutuallyExclusive|multipleSelection}, Slider{label, min, max, value}, DateTimeInput{label, value, enableDate, enableTime}.`

// DescriptionFor is render_ui's description over a catalog: the protocol
// in brief plus the catalog's component section.
func DescriptionFor(catalogID, components string) string {
	return `Show interactive UI to the user with A2UI v1.0 (rendered in the chat under your reply). Use it for forms, choices, cards, lists and dashboards — not for plain answers.
messages: [{"version":"1.0","createSurface":{"surfaceId":"order_form","catalogId":"` + catalogID + `","components":[...],"dataModel":{...}}}]
- Components are a flat list; one has "id":"root". Ids: letters, digits, _ (no hyphens). Containers reference children by id: "child":"id" or "children":["a","b"] or a template {"componentId":"row_tpl","path":"/items"}.
- Values are literals or bindings {"@path":"/json/pointer"} into the surface dataModel (relative paths inside templates). Inputs bind two-way to their value path.
- ` + components + `
- Later calls: updateComponents / updateDataModel {surfaceId, path, value} change a surface; deleteSurface removes it.
- A button press comes back as the user's next message: "[UI action] <name>" with the action JSON (its context and, with "sendDataModel":true on createSurface, the form data).`
}

// Description is render_ui's description over the Basic Catalog.
var Description = DescriptionFor(BasicCatalogID, basicComponents)

// Options configure NewTool.
type Options struct {
	// Name is the tool name (default ToolName). Channels find UI by tool
	// name: pass the same name to RenderedBy.
	Name string
	// Description replaces the generated description.
	Description string
	// Validator checks the messages (nil = Basic()).
	Validator *Validator
}

// Tool is render_ui over the Basic Catalog.
func Tool() tool.Tool {
	t, err := NewTool(Options{})
	if err != nil {
		panic(err) // the embedded schemas always compile (TestValidate)
	}
	return t
}

// NewTool builds a render_ui tool: it validates the messages and answers
// with what was rendered, or the problems to fix. The messages stay in the
// call's input (the transcript), where renderers and channels read them.
func NewTool(o Options) (tool.Tool, error) {
	v := o.Validator
	if v == nil {
		var err error
		if v, err = Basic(); err != nil {
			return nil, err
		}
	}
	name, desc := o.Name, o.Description
	if name == "" {
		name = ToolName
	}
	if desc == "" {
		desc = DescriptionFor(v.catalogID, v.prompt)
	}
	return tool.Func(tool.Spec{Name: name, Version: "1", Effect: tool.EffectReadOnly, Idempotent: true,
		Description: desc, InputSchema: inputSchema(v.limits.Messages)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			var in Input
			if err := json.Unmarshal(c.Input, &in); err != nil {
				return tool.TextResult("invalid arguments: "+err.Error(), true), nil
			}
			if err := v.Validate(in.Messages); err != nil {
				return tool.TextResult("The UI was not shown. Fix these problems and call "+name+" again:\n"+err.Error(), true), nil
			}
			ids := surfaceIDs(in.Messages)
			return tool.TextResult(fmt.Sprintf("UI shown to the user (surfaces: %s). Do not repeat its content in text; wait for the user's input or action.", strings.Join(ids, ", ")), false), nil
		}), nil
}

// BlockSource marks a tool-result text block carrying A2UI messages (a
// JSON list) that a tool rendered itself (see Result).
const BlockSource = "a2ui"

// Result is a tool result that shows UI built by the tool itself (a
// deterministic tool, a fixed template filled with data): note for the
// model plus the validated messages in a BlockSource block. v nil =
// Basic(). Channels pick it up with Rendered like render_ui calls.
func Result(v *Validator, msgs []json.RawMessage, note string) (tool.Result, error) {
	if v == nil {
		var err error
		if v, err = Basic(); err != nil {
			return tool.Result{}, err
		}
	}
	if err := v.Validate(msgs); err != nil {
		return tool.Result{}, err
	}
	raw, _ := json.Marshal(msgs)
	if note == "" {
		note = fmt.Sprintf("UI shown to the user (surfaces: %s).", strings.Join(surfaceIDs(msgs), ", "))
	}
	return tool.Result{Content: []schema.Block{
		{Type: schema.BlockText, Text: note},
		{Type: schema.BlockText, Source: BlockSource, Text: string(raw)},
	}}, nil
}

// ResultMessages returns the A2UI messages of a tool result's BlockSource
// blocks.
func ResultMessages(content []schema.Block) []json.RawMessage {
	var out []json.RawMessage
	for _, b := range content {
		var list []json.RawMessage
		if b.Type == schema.BlockText && b.Source == BlockSource && json.Unmarshal([]byte(b.Text), &list) == nil {
			out = append(out, list...)
		}
	}
	return out
}

func surfaceIDs(msgs []json.RawMessage) []string {
	var out []string
	for _, raw := range msgs {
		var env map[string]json.RawMessage
		if json.Unmarshal(raw, &env) != nil {
			continue
		}
		for k, v := range env {
			var body struct {
				SurfaceID string `json:"surfaceId"`
			}
			if k != "version" && json.Unmarshal(v, &body) == nil && body.SurfaceID != "" && !slices.Contains(out, body.SurfaceID) {
				out = append(out, body.SurfaceID)
			}
		}
	}
	slices.Sort(out)
	return out
}

// Rendered returns the A2UI messages a transcript showed, in order: the
// inputs of successful render_ui calls and the BlockSource blocks of
// successful tool results (a channel replays them to its renderer).
func Rendered(msgs []schema.Message) []json.RawMessage { return RenderedBy(msgs, ToolName) }

// RenderedBy is Rendered for render_ui tools registered under names
// (NewTool's Options.Name). Calls whose result is an error (invalid
// messages) are skipped.
func RenderedBy(msgs []schema.Message, names ...string) []json.RawMessage {
	failed := map[string]bool{}
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.IsError {
				failed[b.ToolCallID] = true
			}
		}
	}
	var out []json.RawMessage
	for _, m := range msgs {
		for _, b := range m.Content {
			switch {
			case b.Type == schema.BlockToolUse && slices.Contains(names, b.ToolName) && !failed[b.ToolCallID]:
				var in Input
				if json.Unmarshal(b.Input, &in) == nil {
					out = append(out, in.Messages...)
				}
			case b.Type == schema.BlockToolResult && !b.IsError:
				out = append(out, ResultMessages(b.Content)...)
			}
		}
	}
	return out
}

// Action is a renderer-to-agent action event.
type Action struct {
	Name              string          `json:"name"`
	SurfaceID         string          `json:"surfaceId"`
	SourceComponentID string          `json:"sourceComponentId"`
	Timestamp         string          `json:"timestamp"`
	UserMessage       string          `json:"userMessage,omitempty"`
	Context           json.RawMessage `json:"context"`
}

const (
	actionPrefix = "[UI action] "
	actionOpen   = "<a2ui_event>"
	actionClose  = "</a2ui_event>"
)

// ActionText is the user message a renderer action becomes: a readable
// line, then the event (and the surface's data model when the surface
// syncs it) as JSON — the same format every channel uses.
func ActionText(a Action, dataModel json.RawMessage) string {
	if a.Timestamp == "" {
		a.Timestamp = time.Now().UTC().Format(time.RFC3339)
	}
	if len(a.Context) == 0 {
		a.Context = json.RawMessage(`{}`)
	}
	ev := map[string]any{"version": Version, "action": a}
	if len(dataModel) > 0 {
		ev["dataModel"] = json.RawMessage(dataModel)
	}
	raw, _ := json.Marshal(ev)
	head := a.Name
	if a.UserMessage != "" {
		head = a.UserMessage + " (" + a.Name + ")"
	}
	return actionPrefix + head + "\n" + actionOpen + string(raw) + actionClose
}

// ParseAction reads the action back from a user message (ok = it is one).
func ParseAction(text string) (Action, json.RawMessage, bool) {
	i, j := strings.Index(text, actionOpen), strings.LastIndex(text, actionClose)
	if !strings.HasPrefix(text, actionPrefix) || i < 0 || j < i {
		return Action{}, nil, false
	}
	var ev struct {
		Action    Action          `json:"action"`
		DataModel json.RawMessage `json:"dataModel"`
	}
	if json.Unmarshal([]byte(text[i+len(actionOpen):j]), &ev) != nil || ev.Action.Name == "" {
		return Action{}, nil, false
	}
	return ev.Action, ev.DataModel, true
}

// ValidateEvent checks a renderer-to-agent message (action, error, …)
// against the v1.0 schema.
func ValidateEvent(raw json.RawMessage) error {
	_, schema, err := schemas()
	if err != nil {
		return err
	}
	doc, err := jsonschemaUnmarshal(raw)
	if err != nil {
		return err
	}
	if err := schema.Validate(doc); err != nil {
		return fmt.Errorf("%s", schemaError(err))
	}
	return nil
}
