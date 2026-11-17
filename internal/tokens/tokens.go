// Package tokens provides a cheap deterministic token estimate for
// context-size accounting: ASCII bytes / 4, +1 per non-ASCII rune,
// +1500 per image. Tool-use input and tool-result content count too.
package tokens

import (
	"encoding/json"

	"github.com/threads3/framework/schema"
)

// Text estimates the token count of a UTF-8 string.
func Text(s string) int64 {
	var ascii, nonASCII int64
	for _, r := range s {
		if r < 128 {
			ascii++
		} else {
			nonASCII++
		}
	}
	return ascii/4 + nonASCII
}

// Bytes is Text over UTF-8 bytes (JSON inputs and schemas), without
// copying them into a string.
func Bytes(b []byte) int64 {
	var ascii, nonASCII int64
	for _, r := range string(b) { // no allocation: the compiler ranges over b
		if r < 128 {
			ascii++
		} else {
			nonASCII++
		}
	}
	return ascii/4 + nonASCII
}

// Blocks estimates the token count of a block list.
func Blocks(bs []schema.Block) int64 {
	var n int64
	for _, b := range bs {
		switch b.Type {
		case schema.BlockText, schema.BlockThinking, schema.BlockRedactedThinking:
			n += Text(b.Text) + Text(b.Thinking) + Text(b.Redacted)
		case schema.BlockImage:
			n += 1500
		case schema.BlockAudio, schema.BlockVideo:
			n += 1000 + int64(len(b.Data))/100 // providers bill by duration; bytes are a rough proxy
		case schema.BlockDocument:
			n += 1500 + int64(len(b.Data))/50 // PDFs: text + a page image each, roughly
		case schema.BlockToolUse:
			n += Text(b.ToolName) + Bytes(b.Input)
		case schema.BlockToolResult:
			n += Blocks(b.Content) + Text(b.Text)
		}
	}
	return n
}

// Message estimates one message.
func Message(m schema.Message) int64 { return Blocks(m.Content) }

// Messages estimates a whole message list.
func Messages(ms []schema.Message) int64 {
	var n int64
	for _, m := range ms {
		n += Message(m)
	}
	return n
}

// Tool estimates one tool definition as sent to a model.
func Tool(name, description string, inputSchema json.RawMessage) int64 {
	return Text(name) + Text(description) + Bytes(inputSchema) + 8
}
