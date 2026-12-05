package main

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// ActionKind says which server endpoint an action uses.
type ActionKind int

const (
	// KindNotice posts "<actor> <text> [@recipient]" via POST /api/action.
	KindNotice ActionKind = iota
	// KindEnd ends the chat for everyone via POST /api/chat/end.
	KindEnd
)

// maxReasonRunes mirrors EndRequest.reason maxLength in openapi.yaml.
const maxReasonRunes = 500

// ActionDef is an action the agent may perform.
type ActionDef struct {
	Command string     // what the model writes / the tool name, e.g. "wave"
	Kind    ActionKind // which endpoint it uses
	Text    string     // KindNotice: what the server posts after the actor's name, e.g. "waves"
	Help    string     // one-line description shown in the system prompt
	Rules   string     // optional extra rules shown in the system prompt
	// Param is the single optional argument: "recipient" (a username) or
	// "reason" (free text). Empty means the action takes no argument.
	Param     string
	ParamHelp string
}

// actions is the registry of actions available to the model. Add new ones
// here; the prompt, tool definitions, parser and history rendering pick them
// up automatically.
var actions = []ActionDef{
	{
		Command:   "wave",
		Kind:      KindNotice,
		Text:      "waves",
		Help:      "wave hello or goodbye, to the room or to someone",
		Param:     "recipient",
		ParamHelp: "Username of the person the action is directed at, without the @. Omit to address the whole room.",
	},
	{
		Command: "end",
		Kind:    KindEnd,
		Help:    "end the chat for everyone, permanently; nobody can post afterwards",
		Rules: "Ending the chat is drastic and irreversible. Use it only if you truly believe no further communication is worthwhile. " +
			"Never end without warning or justification: first tell the room, in a normal message, that you are considering ending the chat and why, and give others a chance to respond. " +
			"Only if you still believe it is pointless afterwards, end the chat, and always give your reason. The first attempt is treated as a warning, not an ending.",
		Param:     "reason",
		ParamHelp: "Why you are ending the chat. Required. Shown to everyone in the final notice.",
	},
}

func findActionByCommand(cmd string) (ActionDef, bool) {
	for _, a := range actions {
		if strings.EqualFold(a.Command, cmd) {
			return a, true
		}
	}
	return ActionDef{}, false
}

func findActionByText(text string) (ActionDef, bool) {
	for _, a := range actions {
		if a.Kind == KindNotice && strings.EqualFold(a.Text, text) {
			return a, true
		}
	}
	return ActionDef{}, false
}

// ActionCall is a parsed request from the model to perform an action.
type ActionCall struct {
	Def ActionDef
	Arg string // the recipient or the reason, depending on Def.Param
}

// Recipient returns the recipient for a notice action, or "".
func (c ActionCall) Recipient() string {
	if c.Def.Param == "recipient" {
		return c.Arg
	}
	return ""
}

// Reason returns the reason for an end action, or "".
func (c ActionCall) Reason() string {
	if c.Def.Param == "reason" {
		return c.Arg
	}
	return ""
}

// Notice renders roughly what the room will see.
func (c ActionCall) Notice(actor string) string {
	switch c.Def.Kind {
	case KindEnd:
		s := actor + " ended the chat"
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
func (c ActionCall) Command() string {
	switch {
	case c.Arg == "":
		return "/" + c.Def.Command
	case c.Def.Param == "recipient":
		return "/" + c.Def.Command + " @" + c.Arg
	default:
		return "/" + c.Def.Command + " " + c.Arg
	}
}

// withArg validates and normalises the raw argument for the action.
func (def ActionDef) withArg(raw, username string) *ActionCall {
	act := &ActionCall{Def: def}
	raw = strings.TrimSpace(raw)
	switch def.Param {
	case "recipient":
		// Like the server's mention rules, drop trailing punctuation that is
		// not part of a name.
		r := strings.TrimRight(strings.TrimPrefix(raw, "@"), ".-")
		if usernameRe.MatchString(r) && !strings.EqualFold(r, username) {
			act.Arg = r
		}
	case "reason":
		if utf8.RuneCountInString(raw) > maxReasonRunes {
			raw = string([]rune(raw)[:maxReasonRunes-1]) + "…"
		}
		act.Arg = raw
	}
	return act
}

// toolDefs exposes the action registry as Ollama tools.
func toolDefs() []Tool {
	var out []Tool
	for _, a := range actions {
		var t Tool
		t.Type = "function"
		t.Function.Name = a.Command
		desc := a.Help
		if a.Kind == KindNotice {
			desc += ". Others will see \"<your name> " + a.Text + " @recipient\"."
		}
		if a.Rules != "" {
			desc = strings.TrimSuffix(desc, ".") + ". " + a.Rules
		}
		t.Function.Description = desc
		props := map[string]any{}
		var required []string
		if a.Param != "" {
			props[a.Param] = map[string]any{"type": "string", "description": a.ParamHelp}
			if a.Param == "reason" {
				required = append(required, a.Param)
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

// actionFromToolCall converts a model tool call into an ActionCall.
func actionFromToolCall(tc ToolCall, username string) (*ActionCall, bool) {
	def, ok := findActionByCommand(tc.Function.Name)
	if !ok {
		return nil, false
	}
	raw, _ := tc.Function.Arguments[def.Param].(string)
	return def.withArg(raw, username), true
}

// actionsPrompt describes how actions work. With tools the model calls them
// natively; otherwise it uses the slash-command text syntax.
func actionsPrompt(tools bool) string {
	var b strings.Builder
	b.WriteString("Actions you can take:\n")
	if tools {
		b.WriteString("- Besides talking you can act, using the tools provided. You may call a tool and also write a message in the same reply.\n")
	} else {
		b.WriteString("- Besides talking you can act. Put an action command on its own line at the very start of your reply, then optionally your message on the following lines. Or send just the action.\n")
	}
	for _, a := range actions {
		switch {
		case tools:
			fmt.Fprintf(&b, "- %s: %s.", a.Command, a.Help)
		case a.Param == "recipient":
			fmt.Fprintf(&b, "- /%s [@name]: %s.", a.Command, a.Help)
		case a.Param == "reason":
			fmt.Fprintf(&b, "- /%s <reason>: %s.", a.Command, a.Help)
		default:
			fmt.Fprintf(&b, "- /%s: %s.", a.Command, a.Help)
		}
		if a.Kind == KindNotice {
			fmt.Fprintf(&b, " Others see \"<you> %s @name\".", a.Text)
		}
		if a.Rules != "" {
			b.WriteString(" " + a.Rules)
		}
		b.WriteString("\n")
	}
	b.WriteString("- Actions by others appear as lines starting with \"*\", for example \"* bob waves @you\"")
	if tools {
		b.WriteString("; your own past actions appear the same way")
	}
	b.WriteString(". Acting back is often the natural response.\n")
	b.WriteString("- Use at most one action per reply, and only when it fits the moment. Do not describe gestures in words or emoji")
	if tools {
		b.WriteString(", and never write \"*\" lines yourself; call the tool instead.")
	} else {
		b.WriteString("; use the action instead.\n")
		b.WriteString("- Example reply that waves at bob and then speaks:\n/" + actions[0].Command + " @bob\nGood to see you, how was the crossing?")
	}
	return b.String()
}

// commandRe matches a slash command line such as "/wave", "/wave @bob" or
// "/end we are going in circles".
var commandRe = regexp.MustCompile(`^\s*\**\s*/([A-Za-z]+)(?:\s+(.*?))?\s*\**\s*$`)

// parseReply splits raw model output into an optional action and message
// text. Unknown slash commands are dropped. pass is true only when there is
// neither an action nor text to post.
func parseReply(raw, username string) (act *ActionCall, text string, pass bool) {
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
		def, ok := findActionByCommand(m[1])
		if !ok || act != nil {
			continue // unknown command or a second action: drop the line
		}
		arg := m[2]
		if def.Param == "recipient" {
			arg = strings.TrimRight(arg, ".!")
		}
		act = def.withArg(arg, username)
	}
	text, pass = cleanReply(strings.Join(rest, "\n"), username)
	if pass {
		text = ""
	}
	return act, text, act == nil && pass
}

// renderActionNotice formats an incoming action or end notice for the model.
func renderActionNotice(m Message) string {
	return "* " + m.Text
}

// renderOwnAction converts our own past action notice back into the command
// syntax so the model sees its own actions the way it would write them. In
// tool mode it is rendered like any other notice.
func renderOwnAction(m Message, username string, tools bool) string {
	if tools || m.Kind != "action" {
		return renderActionNotice(m)
	}
	body := strings.TrimSpace(strings.TrimPrefix(m.Text, m.Actor))
	if m.Recipient != "" {
		body = strings.TrimSpace(strings.TrimSuffix(body, "@"+m.Recipient))
	}
	if def, ok := findActionByText(body); ok {
		return ActionCall{Def: def, Arg: m.Recipient}.Command()
	}
	return renderActionNotice(m)
}
