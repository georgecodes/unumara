package agent

import (
	"testing"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
)

var floorEpoch = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

// said builds a message somebody spoke, at an offset from the epoch.
func said(author, agentID string, secs int, text string, mentions ...string) chat.Message {
	kind := chat.AuthorHuman
	if agentID != "" {
		kind = chat.AuthorAgent
	}
	if mentions == nil {
		mentions = []string{}
	}
	return chat.Message{
		Node: "n1", Seq: int64(secs + 1), Room: "r",
		Stamp:      hlc.Stamp{Wall: floorEpoch.Add(time.Duration(secs) * time.Second).UnixMilli(), Node: "n1"},
		Kind:       chat.KindChat,
		Author:     author,
		AuthorKind: kind,
		AgentID:    agentID,
		Text:       text,
		Mentions:   mentions,
	}
}

func notice(secs int, text string) chat.Message {
	m := said("system", "", secs, text)
	m.Kind = chat.KindNotice
	m.AuthorKind = chat.AuthorSystem
	return m
}

// external is something said by a participant that joined over MCP: not a
// person, not one of our agents.
func external(author string, secs int, text string) chat.Message {
	m := said(author, "", secs, text)
	m.AuthorKind = chat.AuthorExternal
	return m
}

func agentHere(name, id string) chat.Participant {
	return chat.Participant{Node: "n1", Name: name, Kind: chat.AuthorAgent, AgentID: id}
}

func humanHere(name string) chat.Participant {
	return chat.Participant{Node: "n1", Name: name, Kind: chat.AuthorHuman}
}

// threeAgents is a room with a person and three agents in it.
func threeAgents() []chat.Participant {
	return []chat.Participant{
		humanHere("george"),
		agentHere("ada", "a1"),
		agentHere("bruno", "a2"),
		agentHere("cleo", "a3"),
	}
}

func turn(self string, recent []chat.Message, present []chat.Participant, afterTrigger time.Duration) Turn {
	seen := floorEpoch
	if len(recent) > 0 {
		seen = recent[len(recent)-1].At()
	}
	return Turn{
		SelfID: self, Recent: recent, Present: present,
		TriggerSeen: seen, Now: seen.Add(afterTrigger),
		Handled: answeredBy(self, recent),
	}
}

// answeredBy assumes an agent had seen everything before each of its own posts,
// which is what a runner records when nothing arrives out of order.
func answeredBy(self string, recent []chat.Message) hlc.Stamp {
	var handled, latest hlc.Stamp
	for _, m := range recent {
		switch {
		case !spoken(m):
		case m.AgentID == self:
			handled = latest
		default:
			latest = m.Stamp
		}
	}
	return handled
}

// A person speaks a moment before an agent posts: their message is stamped
// before the agent's and arrives after it. By stamp the agent had the last
// word, but it has not acted on what they said, so it is still a trigger — and
// an agent that has acted on it is not asked again.
func TestAnAgentAnswersWhatLandedUnderItsOwnPost(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{
		said("george", "", 0, "evening all"),
		said("george", "", 5, "@ada still with us?", "ada"),
		said("ada", "a1", 6, "evening"), // composed before george's second line was seen
	}
	t.Run("unanswered", func(t *testing.T) {
		tn := turn("a1", log, threeAgents(), 0)
		tn.Handled = log[0].Stamp
		v := f.Next(tn)
		if v.Position != 0 {
			t.Fatalf("the agent ignored a mention that landed under its own post: %+v", v)
		}
		// The usual backoff after an agent's message still applies.
		tn.Now = tn.Now.Add(time.Minute)
		if v := f.Next(tn); !v.Speak {
			t.Fatalf("the addressed agent never got the floor: %+v", v)
		}
	})
	t.Run("answered", func(t *testing.T) {
		tn := turn("a1", log, threeAgents(), time.Minute)
		tn.Handled = log[1].Stamp
		if v := f.Next(tn); v.Speak || v.Why != "mine was the last word" {
			t.Fatalf("the agent was asked about a message it had already dealt with: %+v", v)
		}
	})
	t.Run("another agent queues behind the reply as usual", func(t *testing.T) {
		if v := f.Next(turn("a2", log, threeAgents(), 0)); v.Speak {
			t.Fatalf("an agent answered another agent with no pause at all: %+v", v)
		}
	})
}

// --- mention priority -------------------------------------------------------

// The point of the whole exercise: an addressed agent answers at once, and the
// others do not pile on.
func TestAnAddressedAgentSpeaksFirst(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{said("george", "", 0, "@bruno what do you think?", "bruno")}

	bruno := f.Next(turn("a2", log, threeAgents(), 0))
	if !bruno.Speak {
		t.Fatalf("the addressed agent did not get the floor: %+v", bruno)
	}
	if bruno.Position != 0 {
		t.Errorf("addressed agent is at position %d, want 0", bruno.Position)
	}

	// The others are behind it, and must wait rather than answer together.
	for _, id := range []string{"a1", "a3"} {
		v := f.Next(turn(id, log, threeAgents(), 0))
		if v.Speak {
			t.Errorf("agent %s spoke over the one who was addressed: %+v", id, v)
		}
		if v.Wait <= 0 {
			t.Errorf("agent %s has no wait, so nothing stops it: %+v", id, v)
		}
	}
}

func TestSeveralNamedAgentsAnswerInTheOrderNamed(t *testing.T) {
	f := DefaultFloor()
	// The server resolves mentions in order of appearance, so cleo is named
	// before ada here.
	log := []chat.Message{said("george", "", 0, "@cleo and @ada, thoughts?", "cleo", "ada")}

	cleo := f.Next(turn("a3", log, threeAgents(), 0))
	if !cleo.Speak || cleo.Position != 0 {
		t.Errorf("first-named agent: %+v", cleo)
	}
	ada := f.Next(turn("a1", log, threeAgents(), 0))
	if ada.Speak {
		t.Error("second-named agent spoke immediately")
	}
	if ada.Position != 1 {
		t.Errorf("second-named agent is at position %d, want 1", ada.Position)
	}
	// It does get a turn, one stagger later, if nobody has answered.
	ada = f.Next(turn("a1", log, threeAgents(), f.Stagger))
	if !ada.Speak {
		t.Errorf("second-named agent never got a turn: %+v", ada)
	}
	// And an unnamed one is behind both.
	bruno := f.Next(turn("a2", log, threeAgents(), f.Stagger))
	if bruno.Speak {
		t.Error("an unnamed agent spoke ahead of a named one")
	}
	if bruno.Position != 2 {
		t.Errorf("unnamed agent is at position %d, want 2", bruno.Position)
	}
}

// With nobody named, exactly one agent should answer promptly rather than all
// three — that was the complaint.
func TestNobodyNamedGivesOneAgentTheFloor(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{said("george", "", 0, "what does everyone reckon?")}

	var immediate []string
	for _, id := range []string{"a1", "a2", "a3"} {
		if f.Next(turn(id, log, threeAgents(), 0)).Speak {
			immediate = append(immediate, id)
		}
	}
	if len(immediate) != 1 {
		t.Errorf("%d agents answered an unaddressed message at once: %v", len(immediate), immediate)
	}
}

// Whoever has been quiet longest goes first, which is round-robin without
// anybody keeping a rota.
func TestTheQuietestAgentGoesFirst(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{
		said("ada", "a1", 0, "I spoke most recently of the three"),
		said("george", "", 1, "anyone else?"),
	}
	// bruno and cleo have never spoken; ada just did, so it should be last.
	ada := f.Next(turn("a1", log, threeAgents(), 0))
	if ada.Position != 2 {
		t.Errorf("the agent that just spoke is at position %d, want last", ada.Position)
	}

	// Having bruno speak then moves it behind cleo.
	log = append(log, said("bruno", "a2", 2, "me"))
	log = append(log, said("george", "", 3, "and now?"))
	cleo := f.Next(turn("a3", log, threeAgents(), 0))
	if !cleo.Speak {
		t.Errorf("the longest-silent agent did not get the floor: %+v", cleo)
	}
	bruno := f.Next(turn("a2", log, threeAgents(), 0))
	if bruno.Position <= cleo.Position {
		t.Errorf("the agent that just spoke (%d) is not behind the quiet one (%d)",
			bruno.Position, cleo.Position)
	}
}

// Two nodes must order the same room identically, or they would both let their
// own agent answer first.
func TestTheOrderDoesNotDependOnParticipantOrder(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{said("george", "", 0, "well?")}

	forward := threeAgents()
	backward := []chat.Participant{
		agentHere("cleo", "a3"), agentHere("bruno", "a2"),
		agentHere("ada", "a1"), humanHere("george"),
	}
	for _, id := range []string{"a1", "a2", "a3"} {
		a := f.Next(turn(id, log, forward, 0))
		b := f.Next(turn(id, log, backward, 0))
		if a.Position != b.Position {
			t.Errorf("agent %s is at position %d in one ordering and %d in the other",
				id, a.Position, b.Position)
		}
	}
}

// --- not answering yourself -------------------------------------------------

func TestAnAgentDoesNotAnswerItself(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{
		said("george", "", 0, "hello"),
		said("ada", "a1", 1, "evening"),
	}
	ada := f.Next(turn("a1", log, threeAgents(), time.Minute))
	if ada.Speak {
		t.Errorf("an agent answered its own message: %+v", ada)
	}
	if ada.Why != "mine was the last word" {
		t.Errorf("why = %q", ada.Why)
	}
	// Another agent may answer it, though not instantly: a reply to an agent
	// carries the backoff that a reply to a person does not.
	if v := f.Next(turn("a2", log, threeAgents(), 0)); v.Speak {
		t.Errorf("an agent answered another agent with no pause at all: %+v", v)
	}
	bruno := f.Next(turn("a2", log, threeAgents(), f.Stagger))
	if !bruno.Speak {
		t.Errorf("another agent could not answer: %+v", bruno)
	}
	if bruno.Position != 0 {
		t.Errorf("the agent that spoke is still in the queue; bruno is at %d", bruno.Position)
	}
}

// Answering a person is prompt; answering an agent is not. That difference is
// what keeps a room with people in it feeling responsive while an exchange
// between agents stays watchable.
func TestAnsweringAPersonIsPromptAndAnsweringAnAgentIsNot(t *testing.T) {
	f := DefaultFloor()

	toPerson := []chat.Message{said("george", "", 0, "@ada hello", "ada")}
	if v := f.Next(turn("a1", toPerson, threeAgents(), 0)); !v.Speak {
		t.Errorf("answering a person was delayed: %+v", v)
	}

	toAgent := []chat.Message{
		said("george", "", 0, "off you go"),
		said("bruno", "a2", 1, "@ada what about you?", "ada"),
	}
	if v := f.Next(turn("a1", toAgent, threeAgents(), 0)); v.Speak {
		t.Errorf("answering an agent was immediate: %+v", v)
	}
}

func TestNothingSaidYetMeansNothingToAnswer(t *testing.T) {
	f := DefaultFloor()
	v := f.Next(turn("a1", nil, threeAgents(), 0))
	if v.Speak {
		t.Error("an agent spoke into an empty room")
	}
	// A room with only joins in it has still had nothing said.
	v = f.Next(turn("a1", []chat.Message{notice(0, "george joined")}, threeAgents(), 0))
	if v.Speak {
		t.Errorf("an agent treated a join notice as something to answer: %+v", v)
	}
}

// --- loop detection ---------------------------------------------------------

func TestAgentRunCounting(t *testing.T) {
	for _, tc := range []struct {
		name string
		log  []chat.Message
		want int
	}{
		{"empty", nil, 0},
		{"human last", []chat.Message{said("ada", "a1", 0, "x"), said("george", "", 1, "y")}, 0},
		{"one agent", []chat.Message{said("george", "", 0, "y"), said("ada", "a1", 1, "x")}, 1},
		{"three agents", []chat.Message{
			said("george", "", 0, "y"),
			said("ada", "a1", 1, "a"), said("bruno", "a2", 2, "b"), said("ada", "a1", 3, "c"),
		}, 3},
		{"all agents", []chat.Message{
			said("ada", "a1", 0, "a"), said("bruno", "a2", 1, "b"),
		}, 2},
		// A join must not reset the run, or opening a browser tab would hand
		// the agents a fresh unbounded exchange.
		{"notice does not reset", []chat.Message{
			said("george", "", 0, "y"),
			said("ada", "a1", 1, "a"), notice(2, "bob joined"), said("bruno", "a2", 3, "b"),
		}, 2},
		// An external participant brings its own loop and judgement; it is
		// the somebody else the agents were waiting for, as a person is.
		{"external participant ends the run", []chat.Message{
			said("ada", "a1", 0, "a"), said("bruno", "a2", 1, "b"),
			external("coder", 2, "carry on"), said("ada", "a1", 3, "c"),
		}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := AgentRun(tc.log); got != tc.want {
				t.Errorf("AgentRun = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestAgentsGoQuietAfterTalkingAmongThemselves(t *testing.T) {
	f := Floor{Stagger: time.Second, RatePerMinute: 0, LoopLimit: 6}

	log := []chat.Message{said("george", "", 0, "off you go")}
	// Five exchanges is under the limit, so somebody may still speak.
	for i := 1; i <= 5; i++ {
		log = append(log, said("ada", "a1", i, "still going"))
	}
	if f.Quieted(log) {
		t.Fatal("agents went quiet before the limit")
	}
	if v := f.Next(turn("a2", log, threeAgents(), time.Minute)); !v.Speak {
		t.Errorf("an agent was silenced early: %+v", v)
	}

	log = append(log, said("bruno", "a2", 6, "one too many"))
	if !f.Quieted(log) {
		t.Fatal("agents did not go quiet at the limit")
	}
	for _, id := range []string{"a1", "a2", "a3"} {
		v := f.Next(turn(id, log, threeAgents(), time.Hour))
		if v.Speak {
			t.Errorf("agent %s kept going past the limit: %+v", id, v)
		}
	}

	// A person speaking lets them go again, which is the point of waiting.
	log = append(log, said("george", "", 7, "carry on"))
	if f.Quieted(log) {
		t.Error("agents stayed quiet after a person spoke")
	}
	var spoke bool
	for _, id := range []string{"a1", "a2", "a3"} {
		if f.Next(turn(id, log, threeAgents(), 0)).Speak {
			spoke = true
		}
	}
	if !spoke {
		t.Error("nobody answered the person who broke the silence")
	}
}

// An exchange with no person in it should visibly slow down, so there is room
// to step into and a runaway reads as winding down rather than as a wall.
func TestAnAgentOnlyExchangeSlowsDown(t *testing.T) {
	f := Floor{Stagger: 2 * time.Second, LoopLimit: 100}

	fresh := f.delay(0, 0)
	if fresh != 0 {
		t.Errorf("the leading position after a person spoke waits %s, want none", fresh)
	}
	short := f.delay(0, 4)
	long := f.delay(0, 40)
	if !(short > fresh && long > short) {
		t.Errorf("delays do not grow with the run: %s then %s then %s", fresh, short, long)
	}
}

func TestLoopDetectionOffWhenLimitIsZero(t *testing.T) {
	f := Floor{Stagger: time.Second, LoopLimit: 0}
	log := []chat.Message{said("george", "", 0, "go")}
	for i := 1; i <= 50; i++ {
		log = append(log, said("ada", "a1", i, "and on"))
	}
	if f.Quieted(log) {
		t.Error("a zero limit still silenced the agents")
	}
}

// --- rate limiting ----------------------------------------------------------

func TestRoomRateLimit(t *testing.T) {
	f := Floor{Stagger: time.Second, RatePerMinute: 3, LoopLimit: 0}
	now := floorEpoch.Add(time.Minute)

	// Two in the last minute is under budget.
	log := []chat.Message{
		said("ada", "a1", 50, "one"),
		said("bruno", "a2", 55, "two"),
	}
	if over, _ := f.RateExceeded(log, now); over {
		t.Error("two messages exceeded a budget of three")
	}

	log = append(log, said("cleo", "a3", 58, "three"))
	over, wait := f.RateExceeded(log, now)
	if !over {
		t.Fatal("three messages did not reach a budget of three")
	}
	if wait <= 0 {
		t.Error("no wait was suggested")
	}

	// Messages older than the window do not count.
	old := []chat.Message{
		said("ada", "a1", 0, "ages ago"),
		said("bruno", "a2", 1, "also ages ago"),
		said("cleo", "a3", 2, "likewise"),
	}
	if over, _ := f.RateExceeded(old, now); over {
		t.Error("messages from outside the window counted against the budget")
	}

	// A person talking a lot does not use up the agents' allowance.
	human := []chat.Message{
		said("george", "", 50, "one"),
		said("george", "", 55, "two"),
		said("george", "", 58, "three"),
	}
	if over, _ := f.RateExceeded(human, now); over {
		t.Error("a person's messages counted against the agents' budget")
	}
}

func TestRateLimitStopsAnAgentSpeaking(t *testing.T) {
	f := Floor{Stagger: 0, RatePerMinute: 2, LoopLimit: 0}
	log := []chat.Message{
		said("ada", "a1", 50, "one"),
		said("bruno", "a2", 55, "two"),
		said("george", "", 56, "@cleo your turn", "cleo"),
	}
	seen := log[len(log)-1].At()
	v := f.Next(Turn{
		SelfID: "a3", Recent: log, Present: threeAgents(),
		TriggerSeen: seen, Now: seen,
	})
	if v.Speak {
		t.Errorf("an agent spoke while the room was at its rate limit: %+v", v)
	}
	if v.Wait <= 0 {
		t.Error("no wait was given, so the agent would spin")
	}

	// Once the window has moved on, it may answer.
	later := seen.Add(70 * time.Second)
	v = f.Next(Turn{
		SelfID: "a3", Recent: log, Present: threeAgents(),
		TriggerSeen: seen, Now: later,
	})
	if !v.Speak {
		t.Errorf("an agent stayed silent after the window passed: %+v", v)
	}
}

func TestRateLimitOffWhenZero(t *testing.T) {
	f := Floor{RatePerMinute: 0}
	var log []chat.Message
	for i := range 100 {
		log = append(log, said("ada", "a1", i, "chatter"))
	}
	if over, _ := f.RateExceeded(log, floorEpoch.Add(time.Minute)); over {
		t.Error("a zero rate still limited the room")
	}
}

// --- membership -------------------------------------------------------------

func TestAnAgentNotInTheRoomStaysQuiet(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{said("george", "", 0, "hello")}
	// Presence has not caught up with this agent yet.
	v := f.Next(turn("a9", log, threeAgents(), time.Minute))
	if v.Speak {
		t.Errorf("an agent absent from the room spoke: %+v", v)
	}
}

func TestHumansAreNotInTheQueue(t *testing.T) {
	f := DefaultFloor()
	log := []chat.Message{said("ada", "a1", 0, "@george what about you?", "george")}
	// george is named, but a person is not an agent and must not take a place
	// in the queue — otherwise naming a human would delay every agent.
	q := f.queue(log[0], log, threeAgents())
	if len(q) != 2 {
		t.Fatalf("queue = %v, want the two agents that did not speak", q)
	}
	for _, id := range q {
		if id == "a1" {
			t.Error("the agent that spoke is in the queue to answer itself")
		}
	}
}
