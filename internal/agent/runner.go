package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/ollama"
	"unumara/internal/room"
)

// tick is how often the runner reconsiders whether to speak. The decision is
// cheap and time-based — has the cooldown passed, has the room been quiet long
// enough — so polling a clock beats trying to schedule each case exactly.
const tick = time.Second

// draftEvery bounds how often a composing agent's partial text is published.
// A model emits a token at a time, and every draft event is a frame on each
// browser's stream, so without a bound a fast model would send more frames
// than anyone could read. The last fragment may be withheld by it; that is
// fine, because the finished message supersedes the draft anyway.
const draftEvery = 100 * time.Millisecond

// Runner runs one agent.
//
// Two goroutines, deliberately: a pump that folds room events into state, and
// a loop that decides and generates. Generation can take minutes on a large
// model, and if it ran in the same goroutine as the subscription the room's
// events would back up behind it until the subscriber was cut off for lagging.
type Runner struct {
	svc  *room.Service
	llm  *ollama.Client
	gate chan struct{} // the node's generation slots
	log  *slog.Logger
	// debug logs the exact conversation handed to the model and what came
	// back. Off by default: a prompt is the system prompt plus the room's
	// recent history, so this is both bulky and a copy of the transcript in
	// the log.
	debug bool

	cfg   chat.Agent
	caps  ollama.Capabilities
	floor Floor

	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// --- conversation state ---
	history []chat.Message
	here    []chat.Participant
	// others is everyone the model is being shown this turn, by name, for
	// the cleaner to recognise an invented line of theirs. Fixed at the start
	// of the turn, since that is what the prompt was built from.
	others []string
	// cursor is how far through the room we have read.
	cursor int64
	// pendingFromOthers is set when somebody else has spoken since our last
	// turn. It is what stops an agent talking to itself in an empty room.
	pendingFromOthers bool
	// handled is the stamp of the newest thing somebody else said that this
	// agent has acted on, by answering or by passing. Anything from others
	// stamped after it is unanswered, however it arrived; anything stamped
	// before it that arrives now is late history. The agent's own stamps are
	// never used for this: a message that was being written on another node
	// while we composed is stamped before our post and arrives after it, and
	// measuring from our own post would make it look already dealt with.
	handled hlc.Stamp
	// triggerSeen is when this node observed the room's latest message. The
	// floor's delays are measured from it rather than from the message stamp,
	// so a peer's clock being out does not make this agent either eager or
	// catatonic.
	triggerSeen  time.Time
	lastPost     time.Time
	lastActivity time.Time
	// followups counts consecutive unprompted turns since anyone else spoke.
	followups int
	// warnedClose records that the agent has told the room it may close it.
	// The first attempt is converted into that warning instead.
	warnedClose bool
	// draftAt is when partial text was last published this turn, and
	// draftShown whether any was: a draft that was shown must be retracted
	// when the turn ends however it ends, or an abandoned one would sit on
	// every screen forever.
	draftAt    time.Time
	draftShown bool

	// promptMissing is set when the agent names a saved prompt this node
	// cannot read — deleted, or not replicated here yet — and so ran its last
	// turn on the built-in text instead. Reported rather than only logged: the
	// operator who deleted the prompt is probably looking at the panel, not
	// at this machine's log.
	promptMissing string

	// --- reported status ---
	state     chat.AgentRunState
	lastErr   string
	lastSpoke *time.Time
	turns     int
	// waiting is why the agent is holding back, when it is. Reported so a
	// deliberate silence reads differently from a stuck agent.
	waiting string
}

// NewRunner prepares a runner. Call Start to set it going.
func NewRunner(svc *room.Service, llm *ollama.Client, gate chan struct{}, cfg chat.Agent, floor Floor, debug bool, log *slog.Logger) *Runner {
	return &Runner{
		svc: svc, llm: llm, gate: gate, cfg: cfg, floor: floor, debug: debug,
		log:   log.With("agent", cfg.ID, "name", cfg.Name),
		done:  make(chan struct{}),
		state: chat.RunStopped,
	}
}

// logPrompt writes out the exact conversation the model is given.
//
// At info rather than debug on purpose: this is switched on by its own flag,
// and routing it through the debug level would mean also turning on every HTTP
// request on the node to see it. Each turn is a line of its own so the output
// can be grepped by agent, by phase or by role.
func (r *Runner) logPrompt(phase string, req ollama.Request) {
	if !r.debug {
		return
	}
	msgs := req.Messages
	r.log.Info("prompt", "phase", phase, "turns", len(msgs), "model", req.Model, "context_size", req.ContextSize)
	for i, m := range msgs {
		r.log.Info("prompt turn", "phase", phase, "n", i, "role", m.Role, "content", m.Content)
	}
}

// logReply writes out what the model answered, before any tidying, so a reply
// that was stripped or refused can be told apart from one never made.
func (r *Runner) logReply(phase string, res *ollama.Result) {
	if !r.debug || res == nil {
		return
	}
	r.log.Info("model reply", "phase", phase, "raw", res.Content, "tool_calls", len(res.ToolCalls))
	for _, tc := range res.ToolCalls {
		r.log.Info("model tool call", "phase", phase,
			"tool", tc.Function.Name, "args", fmt.Sprint(tc.Function.Arguments))
	}
}

// Config returns the configuration this runner was started with.
func (r *Runner) Config() chat.Agent { return r.cfg }

// Status reports what the agent is doing.
func (r *Runner) Status() chat.AgentStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	lastErr := r.lastErr
	if lastErr == "" && r.promptMissing != "" {
		lastErr = "saved prompt " + r.promptMissing + " is not available on this node; using the built-in prompt"
	}
	return chat.AgentStatus{
		Agent: r.cfg, State: r.state, LastError: lastErr,
		LastSpoke: r.lastSpoke, Turns: r.turns, Waiting: r.waiting,
	}
}

func (r *Runner) setState(state chat.AgentRunState, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state = state
	if err != nil {
		r.lastErr = err.Error()
	} else if state != chat.RunError {
		r.lastErr = ""
	}
}

// Start begins participating. It returns once the agent has joined the room.
func (r *Runner) Start(ctx context.Context) {
	ctx, r.cancel = context.WithCancel(ctx)
	go r.run(ctx)
}

// Stop ends the agent and waits for it to finish.
func (r *Runner) Stop() {
	if r.cancel != nil {
		r.cancel()
	}
	<-r.done
}

func (r *Runner) run(ctx context.Context) {
	defer close(r.done)
	defer r.setState(chat.RunStopped, nil)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// A model that does not exist, or an Ollama that is not running, should
	// show up as the agent's status rather than as silence.
	caps, err := r.llm.Capabilities(ctx, r.cfg.Model)
	if err != nil {
		r.log.Error("model unavailable", "model", r.cfg.Model, "err", err)
		r.setState(chat.RunError, err)
		// Keep the runner alive so the operator sees the error and can fix
		// the configuration, which restarts us.
		<-ctx.Done()
		return
	}
	r.caps = caps

	sub := r.svc.SubscribeBuffered(r.cfg.Room, 256)
	defer sub.Close()

	if err := r.loadHistory(ctx); err != nil {
		r.log.Error("loading room history", "err", err)
		r.setState(chat.RunError, err)
	}
	if err := r.join(ctx); err != nil {
		r.log.Error("joining room", "err", err)
		r.setState(chat.RunError, err)
	}
	r.log.Info("agent started", "model", r.cfg.Model, "room", r.cfg.Room,
		"mode", r.cfg.Mode, "tools", caps.Tools)

	// The pump keeps state current while the loop may be busy generating.
	pumped := make(chan struct{}, 1)
	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		r.pump(ctx, sub, pumped)
	}()
	defer func() {
		// Stop presence refreshes before leaving, or a final refresh could
		// put the agent back after its departure.
		cancel()
		<-pumpDone
		r.leave()
	}()

	if r.cfg.Params.Greet {
		r.takeTurn(ctx, "You have just joined the room. Say a brief hello in character. "+
			"If you would rather lurk, reply "+PassToken+".")
	}

	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.Done():
			// Cut off for lagging, which for an agent means its view of the
			// room is incomplete. Reload rather than carry on half-informed.
			r.log.Warn("fell behind the room; reloading history")
			if err := r.loadHistory(ctx); err != nil {
				r.setState(chat.RunError, err)
			}
			return
		case <-pumped:
		case <-ticker.C:
		}

		nudge, speak := r.decide()
		if !speak {
			continue
		}
		r.takeTurn(ctx, nudge)
	}
}

// pump folds room events into the runner's state. It never generates, so the
// subscription is drained promptly however long a reply takes.
func (r *Runner) pump(ctx context.Context, sub *room.Subscriber, woke chan<- struct{}) {
	// Generation and waiting for the GPU can outlast the presence TTL.
	// Refresh from the pump, which stays active throughout both.
	ticker := time.NewTicker(max(time.Millisecond, min(30*time.Second, r.svc.TTL()/3)))
	defer ticker.Stop()
	// The last refresh failure, so a room that has gone away is reported
	// once rather than every tick for as long as this runner lives. Touched
	// only from this goroutine. A refresh also repairs a join that failed,
	// since it writes the same presence row, which is why it keeps trying.
	var lastRefreshErr string
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.Done():
			return
		case <-ticker.C:
			if err := r.svc.Touch(ctx, r.cfg.Room, room.Author{
				Name: r.cfg.Name, Kind: chat.AuthorAgent, AgentID: r.cfg.ID,
			}); err != nil {
				if ctx.Err() == nil && err.Error() != lastRefreshErr {
					lastRefreshErr = err.Error()
					r.log.Warn("refreshing presence", "err", err)
				}
				continue
			}
			lastRefreshErr = ""
			if people, err := r.svc.Participants(ctx, r.cfg.Room); err == nil {
				r.mu.Lock()
				r.here = people
				r.mu.Unlock()
			}
		case ev := <-sub.Events():
			switch {
			case ev.Kind == room.EventMessage && ev.Message != nil:
				r.absorb(*ev.Message)
			case ev.Kind == room.EventPresence:
				r.mu.Lock()
				r.here = ev.Participants
				r.mu.Unlock()
			default:
				continue
			}
			// Nudge the loop awake, without blocking if it is already busy.
			select {
			case woke <- struct{}{}:
			default:
			}
		}
	}
}

// absorb folds one message into the conversation state.
func (r *Runner) absorb(m chat.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m.Arrived <= r.cursor {
		return
	}
	r.cursor = m.Arrived
	previous, hadTrigger := lastSpoken(r.history)
	r.history = appendBounded(r.history, m, r.cfg.Params.History)
	if spoken(m) && (!hadTrigger || previous.Stamp.Before(m.Stamp)) {
		// The room's latest word has changed; the floor's delays run from
		// when this node saw it. A message slotting in further back does
		// not move it, or late history would restart every agent's wait.
		r.triggerSeen = time.Now()
	}
	if !r.handled.Before(m.Stamp) {
		// Said before the last thing this agent dealt with, and only now
		// arriving: context, not a new conversational turn. In particular it
		// must not restart the followups.
		return
	}
	r.lastActivity = time.Now()
	if r.isMine(m) {
		// Our own words, arriving back through the room. Not something to
		// answer, and not somebody else speaking; takeTurn has already
		// settled what this turn answered.
		return
	}
	if m.Kind == chat.KindNotice {
		// Joins and departures are context, not an invitation to speak.
		return
	}
	r.pendingFromOthers = true
	r.followups = 0
}

// settleLocked records that the agent has acted on everything others had said
// in history, whether it answered or passed, and works out whether anything
// else has arrived meanwhile that still wants an answer. Called with the lock
// held.
func (r *Runner) settleLocked(history []chat.Message) {
	for i := len(history) - 1; i >= 0; i-- {
		if m := history[i]; spoken(m) && !r.isMine(m) {
			if r.handled.Before(m.Stamp) {
				r.handled = m.Stamp
			}
			break
		}
	}
	_, r.pendingFromOthers = lastUnanswered(r.history, r.cfg.ID, r.handled)
}

func (r *Runner) isMine(m chat.Message) bool {
	return m.AuthorKind == chat.AuthorAgent && m.AgentID == r.cfg.ID
}

// decide reports whether to take a turn, and any extra instruction to give the
// model.
//
// Two questions, in order. The floor answers the shared one — of the agents in
// this room, is it my turn? — from state every node agrees on, so agents on
// different machines reach the same answer without coordinating. What is left
// is this agent's own eagerness: whether, with nothing pending, it is the kind
// of agent that speaks into a silence.
func (r *Runner) decide() (nudge string, speak bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.state == chat.RunThinking {
		return "", false
	}
	if time.Since(r.lastPost) < r.cfg.Params.Cooldown() {
		return "", false
	}

	if r.pendingFromOthers {
		v := r.floor.Next(Turn{
			SelfID:      r.cfg.ID,
			Recent:      r.history,
			Present:     r.here,
			TriggerSeen: r.triggerSeen,
			Now:         time.Now(),
			Handled:     r.handled,
		})
		if !v.Speak {
			r.noteWaiting(v.Why)
			return "", false
		}
		r.log.Debug("taking the floor", "why", v.Why)
		return "", true
	}

	if !r.shouldFollowUpLocked() {
		return "", false
	}
	// An unprompted turn is still an agent message in this room, so the same
	// limits apply. Without this an assertive agent would be the one thing
	// able to talk all night.
	if r.floor.Quieted(r.history) {
		r.noteWaiting("an agent-only exchange has gone on long enough; waiting for a person")
		return "", false
	}
	if over, _ := r.floor.RateExceeded(r.history, time.Now()); over {
		r.noteWaiting("the room is at its agent message limit")
		return "", false
	}

	r.followups++
	silence := r.cfg.Params.Silence().Round(time.Second)
	r.log.Info("room quiet; following up", "after", silence,
		"followup", r.followups, "of", r.cfg.Params.MaxFollowups)
	return fmt.Sprintf("Nobody has said anything for %s. If you still have a point to pursue, "+
		"follow up now without repeating yourself; otherwise reply %s.", silence, PassToken), true
}

// noteWaiting records why the agent is deliberately silent, so an operator can
// tell a well-behaved agent from a broken one. Called with the lock held.
func (r *Runner) noteWaiting(why string) {
	if r.waiting == why {
		return
	}
	r.waiting = why
	r.log.Debug("holding back", "why", why)
}

// shouldFollowUpLocked reports whether an assertive agent may speak unprompted:
// the room has been quiet long enough, its follow-up budget is not spent, and
// somebody else is actually here to hear it.
func (r *Runner) shouldFollowUpLocked() bool {
	if r.cfg.Mode != chat.ModeAssertive || r.followups >= r.cfg.Params.MaxFollowups {
		return false
	}
	quiet := r.cfg.Params.Silence()
	if time.Since(r.lastActivity) < quiet || time.Since(r.lastPost) < quiet {
		return false
	}
	for _, p := range r.here {
		if !strings.EqualFold(p.Name, r.cfg.Name) {
			return true
		}
	}
	return false
}

// takeTurn asks the model for a turn and acts on it.
func (r *Runner) takeTurn(ctx context.Context, nudge string) {
	// One generation at a time per node by default: two models on one machine
	// otherwise thrash the same GPU and both run slower than either alone.
	select {
	case r.gate <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-r.gate }()

	r.mu.Lock()
	history := append([]chat.Message(nil), r.history...)
	here := append([]chat.Participant(nil), r.here...)
	r.others = otherSpeakers(history, here, r.cfg.Name)
	r.draftShown = false
	r.mu.Unlock()
	// However the turn ends — spoken, passed, acted, failed or cancelled —
	// take down whatever was shown of it. After a post this is redundant,
	// since the message itself retires the draft, and harmless.
	defer r.retractDraft()

	r.setState(chat.RunThinking, nil)
	act, text, err := r.think(ctx, ConversationWith(r.promptText(ctx), r.cfg, history, here, r.caps.Tools, nudge))

	// Whether it spoke or passed, this was its turn: the cooldown starts and
	// what it was shown counts as dealt with, or a model that keeps passing
	// would be asked again on every tick. What arrived while it was thinking
	// is not settled by this, and stays pending.
	r.mu.Lock()
	r.settleLocked(history)
	r.lastPost = time.Now()
	r.waiting = ""
	r.mu.Unlock()

	if err != nil {
		if ctx.Err() != nil {
			return
		}
		r.log.Error("generating a reply", "err", err)
		r.setState(chat.RunError, err)
		return
	}
	if act == nil && text == "" {
		r.log.Debug("stayed quiet")
		r.setState(chat.RunIdle, nil)
		return
	}

	if err := r.perform(ctx, act, text); err != nil && ctx.Err() == nil {
		r.log.Error("posting", "err", err)
		r.setState(chat.RunError, err)
		return
	}
	r.setState(chat.RunIdle, nil)
}

// perform posts the agent's turn: any words first, then the action.
//
// Each post is folded into the runner's own state here, before the pump
// delivers it back through the room. The loop can decide again the moment
// this returns, and until the post is in history the floor still sees
// somebody else as the last speaker: with something pending from while the
// model was thinking, that put the agent at the front of the queue for a
// message it had just answered, and it spoke twice in a row. absorb is
// idempotent on the arrival number, so the pump's copy is a no-op.
func (r *Runner) perform(ctx context.Context, act *Call, text string) error {
	author := room.Author{Name: r.cfg.Name, Kind: chat.AuthorAgent, AgentID: r.cfg.ID}

	if text != "" {
		r.log.Info("speaking", "text", text)
		m, err := r.svc.Post(ctx, r.cfg.Room, author, text)
		if err != nil {
			return err
		}
		r.absorb(m)
		r.noteSpoke()
	}
	if act == nil {
		return nil
	}

	switch act.Def.Kind {
	case KindCloseRoom:
		r.log.Info("closing the room", "reason", act.Reason())
		if _, err := r.svc.Notice(ctx, r.cfg.Room,
			fmt.Sprintf("%s closed the room: %s", r.cfg.Name, act.Reason())); err != nil {
			return err
		}
		_, err := r.svc.SetRoomMeta(ctx, r.cfg.Room, "", "", chat.RoomClosed)
		return err
	default:
		r.log.Info("acting", "action", act.Describe(r.cfg.Name))
		m, err := r.svc.PostAction(ctx, r.cfg.Room, author, act.Def.Text, act.Recipient())
		if err != nil {
			return err
		}
		r.absorb(m)
		r.noteSpoke()
		return nil
	}
}

func (r *Runner) noteSpoke() {
	now := time.Now()
	r.mu.Lock()
	r.turns++
	r.lastSpoke = &now
	r.mu.Unlock()
}

// promptText fetches the saved prompt the agent names, afresh for every turn
// so an edit made anywhere takes effect at the next one. A prompt that cannot
// be read here is reported in the status and the built-in text used instead:
// a deleted prompt should not silence twenty agents, and the operator can see
// which ones need repointing.
func (r *Runner) promptText(ctx context.Context) string {
	text, err := r.svc.PromptText(ctx, r.cfg.Prompt)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		if r.promptMissing != r.cfg.Prompt {
			r.log.Warn("saved prompt unavailable; using the built-in", "prompt", r.cfg.Prompt, "err", err)
		}
		r.promptMissing = r.cfg.Prompt
		return ""
	}
	r.promptMissing = ""
	return text
}

// request is the completion every round of a turn starts from: the agent's
// own settings, and the node's. The context size is read from the node's
// record here, at each round, for the same reason the saved prompt is: an
// operator tuning the machine should see the effect at the next turn, and
// nothing about an agent needs restarting for a change that is the node's.
func (r *Runner) request(ctx context.Context, msgs []ollama.Message) ollama.Request {
	size, err := r.svc.ContextSize(ctx)
	if err != nil {
		// Leave the size to Ollama rather than skip the turn: the record is
		// the one thing that can be read again next time.
		r.log.Warn("reading the node's context size", "err", err)
	}
	return ollama.Request{
		Model:       r.cfg.Model,
		Messages:    msgs,
		Temperature: r.cfg.Params.Temperature,
		ContextSize: size,
		NoThinking:  r.caps.Thinking,
		OnProgress:  r.showDraft,
	}
}

// think asks the model for a turn and interprets it as an optional action plus
// optional text. A tool call with no words gets one follow-up round so the
// model can add something to the gesture, or decline.
func (r *Runner) think(ctx context.Context, msgs []ollama.Message) (*Call, string, error) {
	req := r.request(ctx, msgs)
	if r.caps.Tools {
		req.Tools = Tools()
	}
	r.logPrompt("turn", req)
	res, err := r.llm.Chat(ctx, req)
	if err != nil {
		return nil, "", err
	}
	r.logReply("turn", res)

	var act *Call
	var text string
	for _, tc := range res.ToolCalls {
		if act == nil {
			act, _ = FromToolCall(tc, r.cfg.Name)
		}
	}
	if act != nil {
		text, _ = CleanReply(res.Content, r.cfg.Name, r.speakers()...)
	} else {
		// Slash commands are the fallback protocol; parsing them even in tool
		// mode is harmless and catches a model that ignores its tools.
		act, text, _ = ParseReply(res.Content, r.cfg.Name, r.speakers()...)
	}
	if act == nil {
		return nil, text, nil
	}

	if act.Def.Kind == KindCloseRoom {
		if note := r.refuseClose(act); note != "" {
			r.log.Info("refused to close the room", "why", note)
			if text == "" {
				text = r.followUp(ctx, msgs, res, act, note)
			}
			if text != "" {
				r.mu.Lock()
				r.warnedClose = true
				r.mu.Unlock()
			}
			return nil, text, nil
		}
	}
	if text == "" {
		text = r.followUp(ctx, msgs, res, act,
			"done: "+act.Describe(r.cfg.Name)+". Now write your message text, or "+PassToken+" to say nothing.")
	}
	return act, text, nil
}

// refuseClose returns why a closure cannot be honoured yet, or "".
//
// Two of the rules the prompt states are enforced here rather than trusted to
// the model, because a small model will cheerfully ignore them: it must warn
// the room first, and it must give a reason.
func (r *Runner) refuseClose(act *Call) string {
	r.mu.Lock()
	warned := r.warnedClose
	r.mu.Unlock()

	switch {
	case !warned:
		return "Not closed. You must warn the room first: write a normal message saying you think it is time to stop and why, and give everyone a chance to respond. If you still believe it afterwards, close it again with your reason."
	case strings.TrimSpace(act.Reason()) == "":
		return "Not closed: a reason is required. Explain to the room why you believe the conversation is finished, and close it again with that reason."
	}
	return ""
}

// followUp gives the model the outcome of its action, or the refusal, and asks
// for message text. Any further action in that reply is ignored.
func (r *Runner) followUp(ctx context.Context, msgs []ollama.Message, res *ollama.Result, act *Call, note string) string {
	if r.caps.Tools && len(res.ToolCalls) > 0 {
		msgs = append(msgs,
			ollama.Message{Role: "assistant", Content: res.Content, ToolCalls: res.ToolCalls},
			ollama.Message{Role: "tool", ToolName: act.Def.Command, Content: note},
		)
	} else {
		msgs = append(msgs,
			ollama.Message{Role: "assistant", Content: res.Content},
			ollama.Message{Role: "user", Content: "[" + note + "]"},
		)
	}
	req := r.request(ctx, msgs)
	r.logPrompt("follow-up", req)
	again, err := r.llm.Chat(ctx, req)
	if err != nil {
		r.log.Warn("follow-up after an action", "err", err)
		return ""
	}
	r.logReply("follow-up", again)
	_, text, _ := ParseReply(again.Content, r.cfg.Name, r.speakers()...)
	return text
}

// speakers is the names the cleaner should treat as other participants this
// turn.
func (r *Runner) speakers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.others
}

// showDraft publishes what the model has written so far, as it is being
// generated. It is called from the HTTP read loop, so it must be quick:
// publish never blocks, and the rate limit means most calls do nothing.
//
// The text is cleaned the same way the finished reply will be, so the draft
// does not show the scaffolding the message will not — a name prefix, a
// command line, a reasoning block — and so that a model working up to PASS
// shows nothing rather than a word that then vanishes.
func (r *Runner) showDraft(raw string) {
	text := draftText(raw, r.cfg.Name, r.speakers()...)
	if text == "" {
		return
	}
	r.mu.Lock()
	if time.Since(r.draftAt) < draftEvery {
		r.mu.Unlock()
		return
	}
	r.draftAt = time.Now()
	r.draftShown = true
	r.mu.Unlock()
	r.svc.PublishDraft(chat.Draft{Room: r.cfg.Room, AgentID: r.cfg.ID, Author: r.cfg.Name, Text: text})
}

// retractDraft takes down a shown draft, if there was one this turn.
func (r *Runner) retractDraft() {
	r.mu.Lock()
	shown := r.draftShown
	r.draftShown = false
	r.draftAt = time.Time{}
	r.mu.Unlock()
	if shown {
		r.svc.PublishDraft(chat.Draft{Room: r.cfg.Room, AgentID: r.cfg.ID, Author: r.cfg.Name})
	}
}

// draftText is what a partial reply would read as if it were posted now.
//
// A reasoning block still open is cut off entirely by the cleaner, since
// showing a model's deliberation as its draft would be worse than showing
// nothing. That holds only when the opening tag is in the reply: a template
// that puts it in the prompt, as DeepSeek's does, streams its reasoning as
// the draft until the closing tag arrives and the finished message is cleaned.
// A partial reply that could still become the pass token is held back for the
// same reason.
func draftText(raw, name string, others ...string) string {
	_, text, _ := ParseReply(raw, name, others...)
	if strings.HasPrefix(PassToken, strings.ToUpper(strings.TrimSpace(text))) {
		return ""
	}
	return text
}

// loadHistory reads the room's recent messages as context without replying to
// any of them, so an agent joining a conversation in progress knows what has
// been said.
func (r *Runner) loadHistory(ctx context.Context) error {
	// The newest page: read from the beginning, a long room would hand the
	// agent its opening lines as "recent" and nothing of what was just said.
	msgs, err := r.svc.MessagesBefore(ctx, r.cfg.Room, hlc.Stamp{}, chat.PageSize)
	if err != nil {
		return err
	}
	here, err := r.svc.Participants(ctx, r.cfg.Room)
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if len(msgs) > r.cfg.Params.History {
		msgs = msgs[len(msgs)-r.cfg.Params.History:]
	}
	r.history = msgs
	r.here = here
	for _, m := range msgs {
		r.cursor = max(r.cursor, m.Arrived)
	}
	// Existing history is context, not a prompt: an agent that answered every
	// message it found on joining would restart a finished conversation.
	r.settleLocked(msgs)
	r.lastActivity = time.Now()
	r.state = chat.RunIdle
	return nil
}

func (r *Runner) join(ctx context.Context) error {
	return r.svc.Join(ctx, r.cfg.Room, room.Author{
		Name: r.cfg.Name, Kind: chat.AuthorAgent, AgentID: r.cfg.ID,
	})
}

// leave takes the agent out of the room on a clean stop, with a fresh context
// because the one it was running under has just been cancelled.
func (r *Runner) leave() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := r.svc.Leave(ctx, r.cfg.Room, room.Author{
		Name: r.cfg.Name, Kind: chat.AuthorAgent, AgentID: r.cfg.ID,
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		r.log.Warn("leaving the room", "err", err)
	}
	r.log.Info("agent stopped")
}

// appendBounded inserts by transcript stamp and keeps the newest limit entries.
// Arrival order differs after a netsplit; prompts and floor arbitration must
// still see the same order as a freshly loaded replica.
func appendBounded(history []chat.Message, m chat.Message, limit int) []chat.Message {
	if limit < 1 {
		limit = 1
	}
	i, _ := slices.BinarySearchFunc(history, m, func(a, b chat.Message) int {
		return a.Stamp.Compare(b.Stamp)
	})
	history = slices.Insert(history, i, m)
	if len(history) > limit {
		history = history[len(history)-limit:]
	}
	return history
}
