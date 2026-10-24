package mcp

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// callToolResult is the modern/legacy tools/call result shape. A missing
// resultType means "complete" (legacy servers predate the field).
type callToolResult struct {
	Content           []contentItem    `json:"content"`
	StructuredContent *json.RawMessage `json:"structuredContent"`
	IsError           bool             `json:"isError"`
	ResultType        string           `json:"resultType"`
}

type contentItem struct {
	Type        string            `json:"type"`
	Text        string            `json:"text,omitempty"`
	Data        string            `json:"data,omitempty"` // base64
	MimeType    string            `json:"mimeType,omitempty"`
	URI         string            `json:"uri,omitempty"`
	Name        string            `json:"name,omitempty"`
	Title       string            `json:"title,omitempty"`
	Description string            `json:"description,omitempty"`
	Resource    *resourceContents `json:"resource,omitempty"`
	Annotations json.RawMessage   `json:"annotations,omitempty"`
}

type resourceContents struct {
	URI      string `json:"uri"`
	MimeType string `json:"mimeType,omitempty"`
	Text     string `json:"text,omitempty"`
	Blob     string `json:"blob,omitempty"`
}

// mapCallResult converts a tools/call result into a tool.Result:
// text → text blocks, image/audio → image blocks or placeholders,
// resource_link → a textual link description, embedded resources →
// text (or a placeholder), structuredContent → a JSON text block.
// isError is propagated; resultType input_required maps to an error
// since client-side elicitation is not implemented.
func mapCallResult(server, name string, raw json.RawMessage) (tool.Result, error) {
	var r callToolResult
	if err := json.Unmarshal(raw, &r); err != nil {
		return tool.Result{}, fmt.Errorf("mcp %s: malformed tools/call result: %w", server, err)
	}
	switch r.ResultType {
	case "", "complete":
		// "" is legacy/complete per backward compatibility.
	case "input_required":
		return tool.TextResult("MCP server requested additional input (not supported yet)", true), nil
	default:
		return tool.TextResult(fmt.Sprintf("MCP server returned unsupported resultType %q", r.ResultType), true), nil
	}
	var blocks []schema.Block
	for _, c := range r.Content {
		switch c.Type {
		case "text":
			blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: c.Text})
		case "image":
			data, err := base64.StdEncoding.DecodeString(c.Data)
			if err != nil {
				blocks = append(blocks, schema.Block{Type: schema.BlockText,
					Text: fmt.Sprintf("[image %s: undecodable data]", c.MimeType)})
				continue
			}
			blocks = append(blocks, schema.Block{
				Type: schema.BlockImage, MediaType: c.MimeType, Data: data})
		case "audio":
			// The message model has no audio block; keep a faithful
			// placeholder instead of dropping the content.
			blocks = append(blocks, schema.Block{Type: schema.BlockText,
				Text: fmt.Sprintf("[audio %s, %d bytes base64]", c.MimeType, len(c.Data))})
		case "resource_link":
			blocks = append(blocks, schema.Block{Type: schema.BlockText,
				Text: resourceLinkText(c)})
		case "resource":
			blocks = append(blocks, resourceBlock(c.Resource))
		default:
			blocks = append(blocks, schema.Block{Type: schema.BlockText,
				Text: fmt.Sprintf("[unsupported MCP content type %q]", c.Type)})
		}
	}
	if r.StructuredContent != nil {
		pretty, err := json.MarshalIndent(json.RawMessage(*r.StructuredContent), "", "  ")
		if err != nil {
			pretty = []byte(*r.StructuredContent)
		}
		blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: string(pretty)})
	}
	if len(blocks) == 0 {
		blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: ""})
	}
	return tool.Result{Content: blocks, IsError: r.IsError}, nil
}

func resourceLinkText(c contentItem) string {
	label := c.Title
	if label == "" {
		label = c.Name
	}
	if label == "" {
		label = c.URI
	}
	s := "[" + label + "](" + c.URI + ")"
	if c.Description != "" {
		s += " — " + c.Description
	}
	return s
}

func resourceBlock(rc *resourceContents) schema.Block {
	if rc == nil {
		return schema.Block{Type: schema.BlockText, Text: "[empty resource]"}
	}
	if rc.Text != "" {
		return schema.Block{Type: schema.BlockText,
			Text: fmt.Sprintf("[%s]\n%s", rc.URI, rc.Text)}
	}
	if rc.Blob != "" {
		return schema.Block{Type: schema.BlockText,
			Text: fmt.Sprintf("[resource %s (%s), %d bytes base64]", rc.URI, rc.MimeType, len(rc.Blob))}
	}
	return schema.Block{Type: schema.BlockText, Text: fmt.Sprintf("[resource %s]", rc.URI)}
}
