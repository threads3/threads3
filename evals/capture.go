package evals

import (
	"errors"
	"strings"

	"github.com/threads3/threads3/schema"
)

// CaptureCase derives a regression case from a conversation: input is the
// latest user text, expected output is the latest assistant text after it,
// and expected tools are the assistant tool calls between those messages.
func CaptureCase(id string, msgs []schema.Message) (Case, error) {
	user := -1
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleUser && strings.TrimSpace(schema.Text(msgs[i].Content)) != "" {
			user = i
			break
		}
	}
	if user < 0 {
		return Case{}, errors.New("evals: no user text message to capture")
	}
	answer := -1
	for i := len(msgs) - 1; i > user; i-- {
		if msgs[i].Role == schema.RoleAssistant && strings.TrimSpace(schema.Text(msgs[i].Content)) != "" {
			answer = i
			break
		}
	}
	if answer < 0 {
		return Case{}, errors.New("evals: no assistant answer after the user input")
	}
	c := Case{ID: id, Input: strings.TrimSpace(schema.Text(msgs[user].Content))}
	c.Expected.Text = strings.TrimSpace(schema.Text(msgs[answer].Content))
	for _, msg := range msgs[user+1 : answer+1] {
		if msg.Role != schema.RoleAssistant {
			continue
		}
		for _, b := range msg.Content {
			if b.Type == schema.BlockToolUse {
				c.Expected.Tools = append(c.Expected.Tools, b.ToolName)
			}
		}
	}
	return c, c.Validate()
}
