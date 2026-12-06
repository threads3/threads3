package code

import "strings"

// QueueMode selects when a message typed during a running turn reaches the agent.
type QueueMode string

const (
	// QueueSteer injects guidance after the current model/tool step.
	QueueSteer QueueMode = "steer"
	// QueueFollowUp waits for the current turn to finish.
	QueueFollowUp QueueMode = "followup"
)

// QueuedMessage is one pending user message.
type QueuedMessage struct {
	Text string
	Mode QueueMode
}

// ParseQueuedInput parses the queue prefix of a message typed while the
// agent is running. A leading "!" steers the current turn; other messages
// are follow-ups.
func ParseQueuedInput(text string) QueuedMessage {
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "!") {
		return QueuedMessage{Text: strings.TrimSpace(strings.TrimPrefix(text, "!")), Mode: QueueSteer}
	}
	return QueuedMessage{Text: text, Mode: QueueFollowUp}
}
