// Command chatagent joins a chatroom (see openapi.yaml) and takes part in the
// conversation using an LLM served by Ollama.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		model           = flag.String("model", "", "Ollama model to use, e.g. qwen3.5:4b (required)")
		endpoint        = flag.String("endpoint", "http://localhost:8080", "chat server base URL")
		ollamaURL       = flag.String("ollama", "http://localhost:11434", "Ollama base URL")
		personality     = flag.String("personality", "", "extra system-prompt text shaping the agent's personality")
		personalityFile = flag.String("personality-file", "", "read the personality text from this file instead")
		username        = flag.String("username", "", "username to join with (omit to let the model invent one)")
		poll            = flag.Duration("poll", 2*time.Second, "how often to poll for new messages")
		cooldown        = flag.Duration("cooldown", 3*time.Second, "minimum time between the agent's own messages")
		historyN        = flag.Int("history", 40, "number of recent messages kept as context for the model")
		greet           = flag.Bool("greet", true, "say hello when joining the room")
		modeFlag        = flag.String("mode", "passive", "passive: let conversations end; assertive: pursue points and follow up when others go quiet")
		silence         = flag.Duration("silence", 30*time.Second, "assertive mode: how long the room must be quiet before following up")
		maxFollowups    = flag.Int("max-followups", 3, "assertive mode: consecutive unprompted follow-ups before waiting for someone else to speak")
		debug           = flag.Bool("debug", false, "log the prompts sent to the model and its raw replies")
		actionsFlag     = flag.String("actions", "auto", "how the model performs actions: auto (tools if the model supports them), tools, or text (/command lines)")
	)
	flag.Parse()

	log.SetFlags(log.Ltime)
	if *model == "" {
		fmt.Fprintln(os.Stderr, "error: -model is required")
		flag.Usage()
		os.Exit(2)
	}
	mode, err := ParseMode(*modeFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
	if *personalityFile != "" {
		b, err := os.ReadFile(*personalityFile)
		if err != nil {
			log.Fatalf("personality file: %v", err)
		}
		*personality = string(b)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	llm := NewOllama(*ollamaURL, *model)
	if err := llm.Probe(ctx); err != nil {
		log.Fatal(err)
	}

	var useTools bool
	switch *actionsFlag {
	case "auto":
		useTools = llm.SupportsTools
	case "tools":
		if !llm.SupportsTools {
			log.Fatalf("model %q does not advertise tool support; use -actions text", *model)
		}
		useTools = true
	case "text":
	default:
		fmt.Fprintf(os.Stderr, "error: invalid -actions %q: want auto, tools or text\n", *actionsFlag)
		os.Exit(2)
	}

	room := NewChatroom(*endpoint)
	state, err := join(ctx, room, llm, *username, *personality)
	if err != nil {
		log.Fatal(err)
	}
	if state.Ended {
		log.Printf("note: the chat has already been ended by %q: %s", state.EndedBy, state.Reason)
	}
	actionsVia := "text commands"
	if useTools {
		actionsVia = "tool calls"
	}
	log.Printf("joined %s as %q using %s (%s, actions via %s)", *endpoint, room.Username, *model, mode, actionsVia)

	a := &agent{
		room:         room,
		llm:          llm,
		personality:  *personality,
		poll:         *poll,
		cooldown:     *cooldown,
		historyN:     *historyN,
		greet:        *greet,
		mode:         mode,
		silence:      *silence,
		maxFollowups: *maxFollowups,
		debug:        *debug,
		useTools:     useTools,
	}
	err = a.run(ctx)

	// Leave politely regardless of how the loop ended.
	byeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if berr := room.Bye(byeCtx); berr != nil {
		log.Printf("bye: %v", berr)
	} else {
		log.Printf("left the room")
	}
	if errors.Is(err, errChatEnded) {
		log.Printf("the chat was ended by %q: %s", a.state.EndedBy, a.state.Reason)
		return
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

// join claims a username, inventing one via the model when none was given and
// retrying on collisions. It returns the room state reported by the server.
func join(ctx context.Context, room *Chatroom, llm *Ollama, username, personality string) (Room, error) {
	if username != "" {
		if !usernameRe.MatchString(username) {
			return Room{}, fmt.Errorf("invalid username %q: 1-32 chars of letters, digits, '_', '.', '-'", username)
		}
		return room.Hello(ctx, username)
	}
	var taken []string
	for attempt := 0; attempt < 6; attempt++ {
		name := inventUsername(ctx, llm, personality, taken)
		for _, t := range taken {
			if strings.EqualFold(t, name) {
				name = randomUsername()
			}
		}
		state, err := room.Hello(ctx, name)
		if err == nil {
			return state, nil
		}
		if !errors.Is(err, ErrNameTaken) {
			return Room{}, err
		}
		log.Printf("username %q is taken, trying another", name)
		taken = append(taken, name)
	}
	return room.Hello(ctx, randomUsername())
}

type agent struct {
	room        *Chatroom
	llm         *Ollama
	personality string
	poll        time.Duration
	cooldown    time.Duration
	historyN    int
	greet       bool

	mode         Mode
	silence      time.Duration
	maxFollowups int
	debug        bool
	useTools     bool

	since    int64
	history  []Message
	users    []string
	lastPost time.Time
	// pendingFromOthers is true when someone else has spoken since we last
	// posted (or passed). It gates generation so the agent never talks to
	// itself in an empty room.
	pendingFromOthers bool
	// loading suppresses per-message logging during the initial history load.
	loading bool
	// lastActivity is when any message (ours included) last arrived.
	lastActivity time.Time
	// followups counts consecutive unprompted turns taken since someone
	// else last spoke; assertive mode stops following up at maxFollowups.
	followups int
	// state is the room state from the latest server response.
	state Room
	// endWarned records that the agent has warned the room it may end the
	// chat. The end action is only honoured once this is true.
	endWarned bool
}

// errChatEnded is returned by run when the chat has been ended by anyone.
var errChatEnded = errors.New("chat ended")

func (a *agent) run(ctx context.Context) error {
	// Load existing history as context without replying to it.
	a.loading = true
	if err := a.sync(ctx, a.chatPoster("")); err != nil {
		return err
	}
	a.loading = false
	a.pendingFromOthers = false
	a.lastActivity = time.Now()
	log.Printf("loaded %d earlier message(s); online: %s", len(a.history), strings.Join(a.users, ", "))
	if a.state.Ended {
		return errChatEnded
	}

	if a.greet {
		if err := a.respond(ctx, "You have just joined the room. Say a brief hello in character. "+
			"If you prefer to lurk, reply "+passToken+"."); err != nil {
			return err
		}
	}

	ticker := time.NewTicker(a.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		if err := a.sync(ctx, a.chatPoster("")); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("poll: %v", err)
			continue
		}
		if a.state.Ended {
			return errChatEnded
		}
		if time.Until(a.lastPost.Add(a.cooldown)) > 0 {
			continue
		}
		var err error
		switch {
		case a.pendingFromOthers:
			err = a.respond(ctx, "")
		case a.shouldFollowUp():
			a.followups++
			log.Printf(".. room quiet for %s, follow-up %d/%d", a.silence.Round(time.Second), a.followups, a.maxFollowups)
			err = a.respond(ctx, fmt.Sprintf("Nobody has said anything for %s. If you still have a point to pursue, "+
				"follow up now without repeating yourself; otherwise reply %s.", a.silence.Round(time.Second), passToken))
		default:
			continue
		}
		if errors.Is(err, errChatEnded) || a.state.Ended {
			return errChatEnded
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("respond: %v", err)
		}
	}
}

// shouldFollowUp reports whether an assertive agent may speak unprompted: the
// room has been quiet long enough, someone else is online to hear it, and the
// follow-up budget since the last outside message is not spent.
func (a *agent) shouldFollowUp() bool {
	if a.mode != ModeAssertive || a.followups >= a.maxFollowups {
		return false
	}
	if time.Since(a.lastActivity) < a.silence || time.Since(a.lastPost) < a.silence {
		return false
	}
	for _, u := range a.users {
		if !strings.EqualFold(u, a.room.Username) {
			return true
		}
	}
	return false
}

// poster sends something (or nothing) to the room and returns updates.
type poster func(ctx context.Context, since int64) (*ChatResponse, error)

func (a *agent) chatPoster(text string) poster {
	return func(ctx context.Context, since int64) (*ChatResponse, error) {
		return a.room.Chat(ctx, text, since)
	}
}

func (a *agent) actionPoster(call ActionCall) poster {
	return func(ctx context.Context, since int64) (*ChatResponse, error) {
		if call.Def.Kind == KindEnd {
			return a.room.End(ctx, call.Reason(), since)
		}
		return a.room.Action(ctx, call.Def.Text, call.Recipient(), since)
	}
}

// sync posts via post and folds every new message into history, paging until
// the server has nothing newer. On 401 it rejoins once.
func (a *agent) sync(ctx context.Context, post poster) error {
	for {
		res, err := post(ctx, a.since)
		if errors.Is(err, ErrUnauthorized) {
			log.Printf("session expired, rejoining as %q", a.room.Username)
			if _, herr := a.room.Hello(ctx, a.room.Username); herr != nil {
				return herr
			}
			res, err = post(ctx, a.since)
		}
		if errors.Is(err, ErrEnded) {
			// Posting was refused because the chat is over; poll instead so
			// the end notice and final room state are picked up.
			log.Printf("post refused: %v", err)
			res, err = a.room.Chat(ctx, "", a.since)
		}
		if err != nil {
			return err
		}
		post = a.chatPoster("") // never re-post while paging
		a.users = res.Users
		a.state = res.Room
		for _, m := range res.Messages {
			if m.ID > a.since {
				a.since = m.ID
			}
			a.history = append(a.history, m)
			a.lastActivity = time.Now()
			if strings.EqualFold(m.From(), a.room.Username) {
				a.pendingFromOthers = false
				continue
			}
			a.pendingFromOthers = true
			a.followups = 0
			if !a.loading {
				if m.IsAction() {
					log.Printf("<* %s", m.Text)
				} else {
					log.Printf("<- %s: %s", m.Username, m.Text)
				}
			}
		}
		if len(a.history) > a.historyN {
			a.history = a.history[len(a.history)-a.historyN:]
		}
		if len(res.Messages) < 200 {
			return nil
		}
	}
}

// respond asks the model for a message given the current history and posts it
// unless the model passes. nudge is an optional extra instruction appended as
// the final user turn (used for the greeting).
func (a *agent) respond(ctx context.Context, nudge string) error {
	msgs := a.buildMessages(nudge)
	if a.debug {
		for _, m := range msgs {
			log.Printf("[debug] >> %s: %s", m.Role, m.Content)
		}
	}
	act, text, err := a.think(ctx, msgs)
	if err != nil {
		return err
	}
	pass := act == nil && text == ""
	a.pendingFromOthers = false
	a.lastPost = time.Now()
	if pass {
		log.Printf(".. %s stays quiet", a.room.Username)
		return nil
	}
	if act != nil && act.Def.Kind == KindEnd {
		// Say the final words first, then end: nothing can be posted afterwards.
		if text != "" {
			log.Printf("-> %s: %s", a.room.Username, text)
			if err := a.sync(ctx, a.chatPoster(text)); err != nil {
				return err
			}
		}
		log.Printf("*> %s", act.Notice(a.room.Username))
		if err := a.sync(ctx, a.actionPoster(*act)); err != nil {
			return err
		}
		return errChatEnded
	}
	if act != nil {
		log.Printf("*> %s", act.Notice(a.room.Username))
		if err := a.sync(ctx, a.actionPoster(*act)); err != nil {
			return err
		}
	}
	if text == "" {
		return nil
	}
	log.Printf("-> %s: %s", a.room.Username, text)
	return a.sync(ctx, a.chatPoster(text))
}

// think asks the model for a turn and interprets it as an optional action
// plus optional message text. In tool mode a tool call with no accompanying
// text gets one follow-up round so the model can add words to its gesture.
func (a *agent) think(ctx context.Context, msgs []OllamaMessage) (*ActionCall, string, error) {
	var tools []Tool
	if a.useTools {
		tools = toolDefs()
	}
	res, err := a.llm.Chat(ctx, msgs, tools)
	if err != nil {
		return nil, "", err
	}
	if a.debug {
		log.Printf("[debug] << raw: %q tool_calls=%d", res.Content, len(res.ToolCalls))
	}
	var act *ActionCall
	var text string
	for _, tc := range res.ToolCalls {
		if a.debug {
			log.Printf("[debug] << tool call: %s(%v)", tc.Function.Name, tc.Function.Arguments)
		}
		if act == nil {
			act, _ = actionFromToolCall(tc, a.room.Username)
		}
	}
	if act != nil {
		text, _ = cleanReply(res.Content, a.room.Username)
	} else {
		// Slash commands are the fallback protocol; parsing them in tool
		// mode too is harmless.
		act, text, _ = parseReply(res.Content, a.room.Username)
	}
	if act == nil {
		return nil, text, nil
	}
	if act.Def.Kind == KindEnd {
		if note := a.refuseEnd(act); note != "" {
			// Not honoured: turn it into the warning the rules require.
			log.Printf(".. end refused: %s", note)
			if text == "" {
				text = a.followUp(ctx, msgs, res, act, note)
			}
			if text != "" {
				a.endWarned = true
			}
			return nil, text, nil
		}
	}
	if text == "" {
		text = a.followUp(ctx, msgs, res, act, "done: "+act.Notice(a.room.Username)+
			". Now write your message text, or "+passToken+" to say nothing.")
	}
	return act, text, nil
}

// refuseEnd returns why an end action cannot be honoured yet, or "" if it can.
func (a *agent) refuseEnd(act *ActionCall) string {
	switch {
	case !a.endWarned:
		return "Not ended. You must warn the room first: write a normal message telling everyone you are considering ending the chat and why, and give them a chance to respond. If you still believe it is pointless in a later turn, call end again with your reason."
	case strings.TrimSpace(act.Reason()) == "":
		return "Not ended: a reason is required. Explain to the room why you believe no further communication is worthwhile, and call end again with that reason."
	}
	return ""
}

// followUp gives the model the outcome of its action (or refusal) and asks
// for message text. In tool mode this is a tool result; in text mode a
// bracketed note. Any further action in the reply is ignored.
func (a *agent) followUp(ctx context.Context, msgs []OllamaMessage, res *ChatResult, act *ActionCall, note string) string {
	if a.useTools && len(res.ToolCalls) > 0 {
		msgs = append(msgs,
			OllamaMessage{Role: "assistant", Content: res.Content, ToolCalls: res.ToolCalls},
			OllamaMessage{Role: "tool", ToolName: act.Def.Command, Content: note},
		)
	} else {
		msgs = append(msgs,
			OllamaMessage{Role: "assistant", Content: res.Content},
			OllamaMessage{Role: "user", Content: "[" + note + "]"},
		)
	}
	res2, err := a.llm.Chat(ctx, msgs, nil)
	if err != nil {
		log.Printf("follow-up after action: %v", err)
		return ""
	}
	if a.debug {
		log.Printf("[debug] << raw after action: %q", res2.Content)
	}
	_, text, _ := parseReply(res2.Content, a.room.Username)
	return text
}

// buildMessages converts the room history into an Ollama conversation: our
// own messages become assistant turns, everyone else's are grouped into user
// turns as "name: text".
func (a *agent) buildMessages(nudge string) []OllamaMessage {
	msgs := []OllamaMessage{{
		Role:    "system",
		Content: buildSystemPrompt(a.room.Username, a.users, a.personality, a.mode, a.useTools),
	}}
	var buf []string
	flush := func() {
		if len(buf) > 0 {
			msgs = append(msgs, OllamaMessage{Role: "user", Content: strings.Join(buf, "\n")})
			buf = nil
		}
	}
	for _, m := range a.history {
		mine := strings.EqualFold(m.From(), a.room.Username)
		switch {
		case mine && m.IsAction():
			flush()
			msgs = append(msgs, OllamaMessage{Role: "assistant", Content: renderOwnAction(m, a.room.Username, a.useTools)})
		case mine:
			flush()
			msgs = append(msgs, OllamaMessage{Role: "assistant", Content: m.Text})
		case m.IsAction():
			buf = append(buf, renderActionNotice(m))
		default:
			buf = append(buf, m.Username+": "+m.Text)
		}
	}
	flush()
	if nudge != "" {
		msgs = append(msgs, OllamaMessage{Role: "user", Content: "[" + nudge + "]"})
	} else if len(msgs) == 1 || msgs[len(msgs)-1].Role != "user" {
		// Ollama wants the last turn to be from the user.
		msgs = append(msgs, OllamaMessage{Role: "user", Content: "[No new messages.]"})
	}
	return msgs
}
