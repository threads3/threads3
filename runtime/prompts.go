package runtime

// Prompts override the engine's model-facing instructions. "" keeps the
// built-in text; PromptOff turns a request-only note off (Repeated,
// TurnBudget, OutputReminder).
type Prompts struct {
	// Compaction is the system prompt of context compaction.
	Compaction string
	// SubAgent is the system prompt of the derived "general" sub-agent.
	SubAgent string
	// WrapUp is appended when a budget ends a run; %s = the limit reached.
	WrapUp string
	// Repeated is appended to a tool result identical to an earlier one.
	Repeated string
	// TurnBudget nudges near the turn budget: %d turns left of %d.
	TurnBudget string
	// OutputReminder asks for the structured answer: %s = its tool name.
	OutputReminder string
	// Consolidate / ConsolidateUser are the memory consolidator's system
	// prompts (all memories / one user's).
	Consolidate, ConsolidateUser string
	// SubagentsDone starts the notice that background sub-agents ended.
	SubagentsDone string
}

// PromptOff disables a request-only note in Prompts.
const PromptOff = "-"

const (
	repeatedNote       = "[threads3] This result is identical to an earlier tool result in this conversation; nothing has changed. If you are going in circles, stop and report what you found and what is blocking you."
	turnBudgetNote     = "[threads3] Turn budget: %d of %d turns left. If you cannot finish within them, stop calling tools and report what you did, what you found and what is blocking you."
	outputReminderNote = "[threads3] Call %s with your final answer."
	subagentsDoneNote  = "[threads3] The background sub-agents you were waiting for have finished:\n"
)

// prompt returns override when set, else def ("" when turned off).
func prompt(override, def string) string {
	switch override {
	case "":
		return def
	case PromptOff:
		return ""
	}
	return override
}
