package code

import "strings"

// Command is one interactive slash command.
type Command struct {
	Name string
	Args string
}

// ParseCommand parses input beginning with '/'. The boolean is false for a
// normal prompt. Unknown commands are still returned so the host can report
// them or dispatch extension commands by name.
func ParseCommand(text string) (Command, bool) {
	text = strings.TrimSpace(text)
	if !strings.HasPrefix(text, "/") || text == "/" {
		return Command{}, false
	}
	name, args, _ := strings.Cut(strings.TrimPrefix(text, "/"), " ")
	return Command{Name: strings.ToLower(name), Args: strings.TrimSpace(args)}, true
}
