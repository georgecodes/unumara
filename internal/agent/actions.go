package agent

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"chatagents/internal/chat"
	"chatagents/internal/ollama"
)

// ActionKind says what performing an action actually does.
type ActionKind int

const (
	// KindNotice posts "<actor> <text> [@recipient]" into the room.
	KindNotice ActionKind = iota
	// KindCloseRoom closes the room to new messages.
	KindCloseRoom
)

// Def is an action an agent may perform.
//
// Adding one is a single entry in the registry below: the system prompt, the
// Ollama tool definitions, the slash-command parser and the rendering of the
// agent's own past actions all read from here, so none of them can fall out of
// step with the others.
type Def struct {
	// Command is what the model writes, and the tool name.
	Command string
	Kind    ActionKind
	// Text is what the room sees after the actor's name, for a notice.
	Text string
	// Help is the one-line description shown to the model.
	Help string
	// Rules is extra guidance for actions that need restraint.
	Rules string
	// Param is the single optional argument: "recipient" (a name) or
	// "reason" (free text). Empty means the action takes no argument.
	Param     string
	ParamHelp string
}

// Registry is the set of actions available to every agent.
var Registry = []Def{
	{
		Command:   "wave",
		Kind:      KindNotice,
		Text:      "waves",
		Help:      "wave hello or goodbye, to the room or to someone",
		Param:     "recipient",
		ParamHelp: "Name of the person the action is directed at, without the @. Omit to address the whole room.",
	},
	{
		Command: "close",
		Kind:    KindCloseRoom,
		Help:    "close the room, so nobody can post until someone reopens it",
		Rules: "Closing the room stops everyone talking, so use it only if you genuinely believe the conversation is finished or going nowhere. " +
			"Never close without warning: first say in a normal message that you think it is time to stop and why, and give others a chance to disagree. " +
			"Only if you still believe it afterwards, close it, and always give your reason. The first attempt is treated as a warning, not a closure.",
		Param:     "reason",
		ParamHelp: "Why you are closing the room. Required. Shown to everyone.",
	},
}

// MaxReasonRunes caps an action's reason.
const MaxReasonRunes = 500

func findByCommand(cmd string) (Def, bool) {
	for _, d := range Registry {
		if strings.EqualFold(d.Command, cmd) {
			return d, true
		}
	}
	return Def{}, false
}

func findByText(text string) (Def, bool) {
	for _, d := range Registry {
		if d.Kind == KindNotice && strings.EqualFold(d.Text, text) {
			return d, true
		}
	}
	return Def{}, false
}

// Call is a parsed request from a model to perform an action.
type Call struct {
	Def Def
	Arg string // the recipient or the reason, depending on Def.Param
}

// Recipient returns the recipient for a notice action, or "".
func (c Call) Recipient() string {
	if c.Def.Param == "recipient" {
		return c.Arg
	}
	return ""
}

// Reason returns the reason for a closing action, or "".
func (c Call) Reason() string {
	if c.Def.Param == "reason" {
		return c.Arg
	}
	return ""
}

// Describe renders roughly what the room will see, for logging.
func (c Call) Describe(actor string) string {
	switch c.Def.Kind {
	case KindCloseRoom:
		s := actor + " closed the room"
		if c.Arg != "" {
			s += ": " + c.Arg
		}
		return s
	default:
		s := actor + " " + c.Def.Text
		if c.Arg != "" {
			s += " @" + c.Arg
		}
		return s
	}
}

// Command renders the call in the slash syntax the text protocol uses.
func (c Call) Command() string {
	switch {
	case c.Arg == "":
		return "/" + c.Def.Command
	case c.Def.Param == "recipient":
		return "/" + c.Def.Command + " @" + c.Arg
	default:
		return "/" + c.Def.Command + " " + c.Arg
	}
}

// withArg validates and normalises a raw argument.
func (d Def) withArg(raw, selfName string) *Call {
	c := &Call{Def: d}
	raw = strings.TrimSpace(raw)
	switch d.Param {
	case "recipient":
		// Follow the server's mention rules and drop trailing punctuation
		// that is not part of a name.
		r := strings.TrimRight(strings.TrimPrefix(raw, "@"), ".-!")
		if chat.ValidName(r) && !strings.EqualFold(r, selfName) {
			c.Arg = r
		}
	case "reason":
		if utf8.RuneCountInString(raw) > MaxReasonRunes {
			raw = string([]rune(raw)[:MaxReasonRunes-1]) + "…"
		}
		c.Arg = raw
	}
	return c
}

// Tools exposes the registry as Ollama tool definitions.
func Tools() []ollama.Tool {
	out := make([]ollama.Tool, 0, len(Registry))
	for _, d := range Registry {
		var t ollama.Tool
		t.Type = "function"
		t.Function.Name = d.Command

		desc := d.Help
		if d.Kind == KindNotice {
			desc += ". Others will see \"<your name> " + d.Text + " @recipient\"."
		}
		if d.Rules != "" {
			desc = strings.TrimSuffix(desc, ".") + ". " + d.Rules
		}
		t.Function.Description = desc

		props := map[string]any{}
		var required []string
		if d.Param != "" {
			props[d.Param] = map[string]any{"type": "string", "description": d.ParamHelp}
			if d.Param == "reason" {
				required = append(required, d.Param)
			}
		}
		params := map[string]any{"type": "object", "properties": props}
		if len(required) > 0 {
			params["required"] = required
		}
		t.Function.Parameters = params
		out = append(out, t)
	}
	return out
}

// FromToolCall converts a model's tool call into an action call.
func FromToolCall(tc ollama.ToolCall, selfName string) (*Call, bool) {
	d, ok := findByCommand(tc.Function.Name)
	if !ok {
		return nil, false
	}
	raw, _ := tc.Function.Arguments[d.Param].(string)
	return d.withArg(raw, selfName), true
}

// actionsPrompt describes how actions work: natively when the model supports
// tools, otherwise as slash commands it writes in its reply.
func actionsPrompt(tools bool) string {
	var b strings.Builder
	b.WriteString("Actions you can take:\n")
	if tools {
		b.WriteString("- Besides talking you can act, using the tools provided. You may call a tool and also write a message in the same reply.\n")
	} else {
		b.WriteString("- Besides talking you can act. Put an action command on its own line at the very start of your reply, then optionally your message on the following lines. Or send just the action.\n")
	}
	for _, d := range Registry {
		switch {
		case tools:
			fmt.Fprintf(&b, "- %s: %s.", d.Command, d.Help)
		case d.Param == "recipient":
			fmt.Fprintf(&b, "- /%s [@name]: %s.", d.Command, d.Help)
		case d.Param == "reason":
			fmt.Fprintf(&b, "- /%s <reason>: %s.", d.Command, d.Help)
		default:
			fmt.Fprintf(&b, "- /%s: %s.", d.Command, d.Help)
		}
		if d.Kind == KindNotice {
			fmt.Fprintf(&b, " Others see \"<you> %s @name\".", d.Text)
		}
		if d.Rules != "" {
			b.WriteString(" " + d.Rules)
		}
		b.WriteString("\n")
	}
	b.WriteString("- Actions and room events by others appear as lines starting with \"*\", for example \"* bob waves @you\"")
	if tools {
		b.WriteString("; your own past actions appear the same way")
	}
	b.WriteString(". Acting back is often the natural response.\n")
	b.WriteString("- Use at most one action per reply, and only when it fits the moment. Do not describe gestures in words or emoji")
	if tools {
		b.WriteString(", and never write \"*\" lines yourself; call the tool instead.")
	} else {
		b.WriteString("; use the action instead.\n")
		b.WriteString("- Example reply that waves at bob and then speaks:\n/" + Registry[0].Command + " @bob\nGood to see you, how was the crossing?")
	}
	return b.String()
}

// commandRe matches a slash command line such as "/wave", "/wave @bob" or
// "/close we are going in circles". The optional asterisks are there because
// small models like to emphasise their commands.
var commandRe = regexp.MustCompile(`^\s*\**\s*/([A-Za-z]+)(?:\s+(.*?))?\s*\**\s*$`)

// ParseReply splits raw model output into an optional action and message text.
// Unknown slash commands are dropped rather than posted, since a model
// inventing "/think" should not have it appear in the room.
func ParseReply(raw, selfName string) (act *Call, text string, pass bool) {
	t := strings.TrimSpace(thinkRe.ReplaceAllString(raw, ""))
	if m := fenceRe.FindStringSubmatch(t); m != nil {
		t = strings.TrimSpace(m[1])
	}

	var rest []string
	for _, line := range strings.Split(t, "\n") {
		m := commandRe.FindStringSubmatch(line)
		if m == nil {
			rest = append(rest, line)
			continue
		}
		d, ok := findByCommand(m[1])
		if !ok || act != nil {
			continue // unknown command, or a second action: drop the line
		}
		act = d.withArg(m[2], selfName)
	}

	text, pass = CleanReply(strings.Join(rest, "\n"), selfName)
	if pass {
		text = ""
	}
	return act, text, act == nil && pass
}

// renderOwnAction shows the agent its own past action the way it would have
// written it, so the transcript it sees matches the protocol it is given. In
// tool mode it reads as a notice like anyone else's.
func renderOwnAction(m chat.Message, tools bool) string {
	if tools || m.Kind != chat.KindAction {
		return "* " + m.Text
	}
	body := strings.TrimSpace(strings.TrimPrefix(m.Text, m.Author))
	if m.Recipient != "" {
		body = strings.TrimSpace(strings.TrimSuffix(body, "@"+m.Recipient))
	}
	if d, ok := findByText(body); ok {
		return Call{Def: d, Arg: m.Recipient}.Command()
	}
	return "* " + m.Text
}
