package middleware

import (
	"context"
	"fmt"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// UnsupportedContent is modeled on Deep Agents' UnsupportedContentMiddleware:
// when the active model cannot accept image blocks (e.g. the user switched
// a multimodal conversation to a text-only model), it replaces image blocks
// in the outgoing request with a text notice while keeping the stored
// conversation history intact.
type UnsupportedContent struct {
	Enabled bool `json:"enabled,omitempty"`
}

func (UnsupportedContent) Name() string { return "unsupported_content" }

const omittedImageNote = "[图片已省略：当前模型不支持视觉输入；切换回支持视觉的模型后可恢复查看]"

func (u UnsupportedContent) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	if c.Capabilities.Images {
		return nil
	}
	msgs := c.Request.Messages
	var out []schema.Message
	replaced := 0
	for i, m := range msgs {
		var blocks []schema.Block
		for j, bl := range m.Content {
			if bl.Type == schema.BlockImage {
				if blocks == nil {
					blocks = make([]schema.Block, len(m.Content))
					copy(blocks, m.Content)
				}
				blocks[j] = schema.Block{Type: schema.BlockText, Text: omittedImageNote}
				replaced++
			} else if bl.Type == schema.BlockToolResult {
				var subBlocks []schema.Block
				for k, sub := range bl.Content {
					if sub.Type == schema.BlockImage {
						if subBlocks == nil {
							subBlocks = make([]schema.Block, len(bl.Content))
							copy(subBlocks, bl.Content)
						}
						subBlocks[k] = schema.Block{Type: schema.BlockText, Text: omittedImageNote}
						replaced++
					}
				}
				if subBlocks != nil {
					if blocks == nil {
						blocks = make([]schema.Block, len(m.Content))
						copy(blocks, m.Content)
					}
					cp := bl
					cp.Content = subBlocks
					blocks[j] = cp
				}
			}
		}
		if blocks != nil {
			if out == nil {
				out = make([]schema.Message, len(msgs))
				copy(out, msgs)
			}
			out[i].Content = blocks
		}
	}
	if replaced > 0 {
		c.Request.Messages = out
		c.Note(u.Name(), fmt.Sprintf("replaced %d unsupported image block(s) with text notice", replaced))
	}
	return nil
}
