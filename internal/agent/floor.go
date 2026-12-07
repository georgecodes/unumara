package agent

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
)

// Floor decides which agent speaks next in a room.
//
// There is no floor to claim and no lock to hold. Every input is either the
// room's replicated log or its participant list, and every node already agrees
// on both — the log has one total order and presence replicates — so each agent
// works out its own position in the queue and arrives at the same answer as
// every other, on any machine, without exchanging a word about it.
//
// An agent at position k waits k staggers before speaking. If somebody else
// answers first the trigger moves on, so the queue is recomputed against the
// new last word and the waiting agent simply finds the question has changed.
// That is the yield: not a message, just a fact.
//
// The timing uses locally observed arrival rather than message stamps. The
// ordering must be identical everywhere, so it comes from the stamps; the
// delays only need to feel right on the machine applying them, and a peer's
// clock being minutes out should not make an agent either eager or catatonic.
type Floor struct {
	// Stagger is how long each place in the queue is worth. The agent that
	// was addressed speaks at once; the next waits one stagger, and so on.
	Stagger time.Duration
	// RatePerMinute caps how many messages agents may add to one room per
	// minute, between them. A room that fills faster than it can be read is
	// not a conversation anybody is having.
	RatePerMinute int
	// LoopLimit is how many agent messages in a row, with no human among
	// them, are allowed before the agents go quiet and wait for a person.
	//
	// Counted against the history the agent holds, so a window smaller than
	// this limit silently lowers it.
	LoopLimit int
}

// DefaultFloor is tuned for a conversation somebody is reading as it happens.
func DefaultFloor() Floor {
	return Floor{
		Stagger:       4 * time.Second,
		RatePerMinute: 20,
		LoopLimit:     30,
	}
}

// Turn is everything the decision needs. All of it is either replicated state
// or this node's own observation of when that state arrived.
type Turn struct {
	SelfID string
	// Recent is the room's log in transcript order, oldest first.
	Recent []chat.Message
	// Present is who is in the room, agents and people alike.
	Present []chat.Participant
	// TriggerSeen is when this node observed the most recent message. Local,
	// deliberately: see the note on Floor.
	TriggerSeen time.Time
	Now         time.Time
	// Handled is the stamp of the newest thing somebody else said that this
	// agent has already acted on, by answering or by passing. It is what
	// tells a message that landed under the agent's own post — stamped
	// before it, replicated after — from the agent's own last word.
	Handled hlc.Stamp
}

// Verdict is what one agent should do now.
type Verdict struct {
	Speak bool
	// Wait is how long until this agent's turn comes round, when it has one
	// that has not arrived yet. Zero when there is nothing to wait for.
	Wait time.Duration
	// Position is this agent's place in the queue, -1 when it has none.
	Position int
	// Why explains the verdict in a few words, for the log and for the
	// agent's reported status. An agent that is deliberately silent should be
	// distinguishable from one that is broken.
	Why string
}

// Next reports whether this agent should take the current turn.
func (f Floor) Next(t Turn) Verdict {
	trigger, ok := lastSpoken(t.Recent)
	if !ok {
		return Verdict{Position: -1, Why: "nothing has been said yet"}
	}
	if trigger.AgentID != "" && trigger.AgentID == t.SelfID {
		// Our own post sorts last, but somebody may have spoken while it
		// was being composed: their message is stamped before ours and
		// reached this node after it, so by stamp we answered nothing they
		// said. Treat the newest such message as the trigger, or a person
		// who addressed the agent a moment before it spoke is never
		// answered by anyone — every node sees the agent's word as last.
		missed, ok := lastUnanswered(t.Recent, t.SelfID, t.Handled)
		if !ok {
			return Verdict{Position: -1, Why: "mine was the last word"}
		}
		trigger = missed
	}

	// Loop detection first: an exchange with no human left in it should stop
	// regardless of whose turn it would otherwise be.
	run := AgentRun(t.Recent)
	if f.LoopLimit > 0 && run >= f.LoopLimit {
		return Verdict{
			Position: -1,
			Why:      fmt.Sprintf("%d agent messages in a row with nobody else speaking; waiting for a person", run),
		}
	}

	if over, wait := f.RateExceeded(t.Recent, t.Now); over {
		return Verdict{
			Wait: wait, Position: -1,
			Why: fmt.Sprintf("the room is at its limit of %d agent messages a minute", f.RatePerMinute),
		}
	}

	queue := f.queue(trigger, t.Recent, t.Present)
	pos := indexOf(queue, t.SelfID)
	if pos < 0 {
		// Not an agent in this room's participant list — presence has not
		// caught up yet, most likely. Staying quiet is the safe answer.
		return Verdict{Position: -1, Why: "not in the room's speaking order"}
	}

	delay := f.delay(pos, run)
	elapsed := t.Now.Sub(t.TriggerSeen)
	if elapsed < delay {
		return Verdict{
			Wait: delay - elapsed, Position: pos,
			Why: fmt.Sprintf("position %d of %d in the queue", pos+1, len(queue)),
		}
	}
	return Verdict{
		Speak: true, Position: pos,
		Why: fmt.Sprintf("position %d of %d, waited %s", pos+1, len(queue), delay.Round(time.Second)),
	}
}

// queue is the order in which the agents present should answer a message.
//
// Whoever was named goes first, in the order they were named: being addressed
// is the clearest signal there is about who should reply, and the server has
// already done the work of resolving who a mention meant.
//
// The rest follow by how long it has been since they last spoke, which turns
// into round-robin on its own without anybody tracking a rota. The agent id
// breaks ties so that two nodes cannot order the same pair differently.
func (f Floor) queue(trigger chat.Message, recent []chat.Message, present []chat.Participant) []string {
	lastSpoke := map[string]int{}
	for i, m := range recent {
		if m.AgentID != "" {
			lastSpoke[m.AgentID] = i
		}
	}

	type candidate struct {
		id        string
		name      string
		mentioned int // index in the trigger's mentions, -1 if not named
		spokeAt   int // index in recent, -1 if not in the window
	}
	var cands []candidate
	for _, p := range present {
		if p.Kind != chat.AuthorAgent || p.AgentID == "" {
			continue
		}
		// An agent does not answer itself.
		if trigger.AgentID != "" && p.AgentID == trigger.AgentID {
			continue
		}
		at, spoke := lastSpoke[p.AgentID]
		if !spoke {
			at = -1
		}
		cands = append(cands, candidate{
			id: p.AgentID, name: p.Name,
			mentioned: mentionIndex(trigger, p.Name),
			spokeAt:   at,
		})
	}

	sort.Slice(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		// Named before unnamed, and in the order named.
		switch {
		case a.mentioned >= 0 && b.mentioned < 0:
			return true
		case a.mentioned < 0 && b.mentioned >= 0:
			return false
		case a.mentioned >= 0 && b.mentioned >= 0 && a.mentioned != b.mentioned:
			return a.mentioned < b.mentioned
		}
		// Then whoever has been quiet longest.
		if a.spokeAt != b.spokeAt {
			return a.spokeAt < b.spokeAt
		}
		return a.id < b.id
	})

	out := make([]string, 0, len(cands))
	for _, c := range cands {
		out = append(out, c.id)
	}
	return out
}

// delay is how long the agent at a queue position should wait.
//
// The leading position answers at once, so being addressed gets a prompt
// reply. The backoff term slows an exchange that no person is taking part in:
// it leaves a widening gap for somebody to step into, and makes a runaway
// visible as a conversation winding down rather than as a wall of text.
func (f Floor) delay(position, agentRun int) time.Duration {
	if f.Stagger <= 0 {
		return 0
	}
	d := f.Stagger * time.Duration(position)
	if agentRun > 0 {
		d += f.Stagger * time.Duration(agentRun) / 4
	}
	return d
}

// RateExceeded reports whether the room has had its allowance of agent
// messages for the minute, and how long until the oldest of them falls out of
// the window.
func (f Floor) RateExceeded(recent []chat.Message, now time.Time) (bool, time.Duration) {
	if f.RatePerMinute <= 0 {
		return false, 0
	}
	cutoff := now.Add(-time.Minute)
	var inWindow []time.Time
	for _, m := range recent {
		if !spoken(m) || m.AgentID == "" {
			continue
		}
		if at := m.At(); at.After(cutoff) {
			inWindow = append(inWindow, at)
		}
	}
	if len(inWindow) < f.RatePerMinute {
		return false, 0
	}
	// When the oldest leaves the window there is room for one more.
	oldest := inWindow[len(inWindow)-f.RatePerMinute]
	wait := oldest.Add(time.Minute).Sub(now)
	if wait < time.Second {
		wait = time.Second
	}
	return true, wait
}

// AgentRun counts the messages at the end of the log that were written by
// agents, stopping at the first thing somebody else said.
//
// Notices are skipped rather than counted or treated as a person: a join or a
// departure is the room talking about itself, and letting one reset the count
// would hand agents an unbounded exchange every time somebody opened a tab.
//
// A participant that joined over MCP ends the run as a person does. The limit
// exists to stop the models this cluster runs from talking among themselves
// forever; an external participant brings its own loop and its own judgement
// about when to stop, and is the "somebody else" the agents were waiting for.
func AgentRun(recent []chat.Message) int {
	run := 0
	for i := len(recent) - 1; i >= 0; i-- {
		m := recent[i]
		if !spoken(m) {
			continue
		}
		if m.AuthorKind != chat.AuthorAgent {
			return run
		}
		run++
	}
	return run
}

// Quieted reports whether an agent-only exchange has gone on long enough that
// the agents should wait for a person.
func (f Floor) Quieted(recent []chat.Message) bool {
	return f.LoopLimit > 0 && AgentRun(recent) >= f.LoopLimit
}

// spoken reports whether a message is somebody taking a turn, as opposed to the
// room describing itself.
func spoken(m chat.Message) bool {
	return m.Kind == chat.KindChat || m.Kind == chat.KindAction
}

// lastSpoken returns the most recent message somebody actually said.
func lastSpoken(recent []chat.Message) (chat.Message, bool) {
	for i := len(recent) - 1; i >= 0; i-- {
		if spoken(recent[i]) {
			return recent[i], true
		}
	}
	return chat.Message{}, false
}

// lastUnanswered returns the newest message somebody other than self said
// after handled, which is to say the newest thing self has not yet acted on.
// recent is in transcript order, so the first such message from the end that
// is not after handled means there is none.
func lastUnanswered(recent []chat.Message, self string, handled hlc.Stamp) (chat.Message, bool) {
	for i := len(recent) - 1; i >= 0; i-- {
		m := recent[i]
		if !spoken(m) || (m.AgentID != "" && m.AgentID == self) {
			continue
		}
		if !handled.Before(m.Stamp) {
			return chat.Message{}, false
		}
		return m, true
	}
	return chat.Message{}, false
}

// mentionIndex is where a name appears in a message's resolved mentions, or -1.
func mentionIndex(m chat.Message, name string) int {
	for i, mention := range m.Mentions {
		if strings.EqualFold(mention, name) {
			return i
		}
	}
	return -1
}

func indexOf(ids []string, want string) int {
	for i, id := range ids {
		if id == want {
			return i
		}
	}
	return -1
}
