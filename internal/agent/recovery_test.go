package agent

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/ollama"
	"unumara/internal/room"
)

func TestAgentRefreshesPresenceWhileGenerating(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	const ttl = 300 * time.Millisecond
	svc, err := room.New(svc.Store(), svc.Identity(), ttl, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	thinking := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		if req.URL.Path == "/api/show" {
			w.Write([]byte(`{"capabilities":[]}`))
			return
		}
		close(thinking)
		<-req.Context().Done()
	}))
	defer server.Close()
	cfg := testAgent(rm, func(a *chat.Agent) { a.Params.Greet = true })
	r := NewRunner(svc, ollama.New(server.URL), make(chan struct{}, 1), cfg, testFloor(), false, quietLog())
	r.Start(context.Background())
	defer r.Stop()
	select {
	case <-thinking:
	case <-time.After(5 * time.Second):
		t.Fatal("agent did not start generation")
	}
	time.Sleep(3 * ttl)
	people, err := svc.Participants(context.Background(), rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 1 || people[0].AgentID != cfg.ID {
		t.Fatalf("thinking agent lost presence: %v", people)
	}
	r.Stop()
	time.Sleep(ttl / 2)
	people, err = svc.Participants(context.Background(), rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 0 {
		t.Fatalf("stopped agent was refreshed back into the room: %v", people)
	}
}

// Two nodes, one race: a person on the other node addresses the agent a moment
// before the agent posts. Their message is stamped before the agent's and
// reaches this node after it, so by stamp the agent had the last word. It must
// still answer, or the mention is lost on every node in the cluster.
func TestAMentionLandingUnderOurOwnPostIsAnswered(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	cfg := testAgent(rm, nil)
	r := NewRunner(svc, nil, nil, cfg, testFloor(), false, quietLog())
	r.here = []chat.Participant{
		{Node: "node1", Name: cfg.Name, Kind: chat.AuthorAgent, AgentID: cfg.ID},
		{Node: "peer", Name: "alice", Kind: chat.AuthorHuman},
	}
	fromPeer := func(wall, arrived int64, text string, mentions ...string) chat.Message {
		if mentions == nil {
			mentions = []string{}
		}
		return chat.Message{Node: "peer", Seq: wall, Arrived: arrived, Kind: chat.KindChat, Author: "alice",
			AuthorKind: chat.AuthorHuman, Stamp: hlc.Stamp{Wall: wall, Node: "peer"}, Text: text, Mentions: mentions}
	}
	r.absorb(fromPeer(990, 1, "evening all"))
	r.settleLocked(r.history) // the agent took its turn on that
	r.absorb(chat.Message{Node: "node1", Seq: 1, Arrived: 2, Kind: chat.KindChat, Author: cfg.Name,
		AuthorKind: chat.AuthorAgent, AgentID: cfg.ID, Stamp: hlc.Stamp{Wall: 1000, Node: "node1"},
		Text: "evening", Mentions: []string{}})
	if r.pendingFromOthers {
		t.Fatal("our own post left something pending")
	}
	r.absorb(fromPeer(999, 3, "@marina are you there?", cfg.Name))
	if !r.pendingFromOthers {
		t.Fatal("a message stamped before our post but new to us was taken for late history")
	}
	if _, speak := r.decide(); !speak {
		t.Fatalf("the agent will not answer a mention that landed under its own post: %s", r.waiting)
	}

	// The same message already answered is not answered twice.
	r.settleLocked(r.history)
	if r.pendingFromOthers {
		t.Fatal("settling left the answered mention pending")
	}
}

func TestLateHistoryKeepsTranscriptOrderAndCurrentTrigger(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	r := NewRunner(svc, nil, nil, testAgent(rm, func(a *chat.Agent) { a.Params.History = 2 }), testFloor(), false, quietLog())
	message := func(wall, arrived int64, text string) chat.Message {
		return chat.Message{Node: "peer", Seq: wall, Arrived: arrived, Kind: chat.KindChat,
			AuthorKind: chat.AuthorHuman, Stamp: hlc.Stamp{Wall: wall, Node: "peer"}, Text: text}
	}
	r.absorb(message(20, 1, "newest"))
	seen := r.triggerSeen
	r.settleLocked(r.history) // the latest turn has already been handled
	r.followups = 2
	r.absorb(message(10, 2, "older"))
	r.absorb(message(5, 3, "too old for the window"))
	if len(r.history) != 2 || r.history[0].Text != "older" || r.history[1].Text != "newest" {
		t.Fatalf("history is not the newest messages in stamp order: %v", r.history)
	}
	trigger, _ := lastSpoken(r.history)
	if trigger.Text != "newest" || r.triggerSeen != seen || r.pendingFromOthers || r.followups != 2 {
		t.Fatal("late history changed the current turn or restarted followups")
	}
	r.absorb(message(30, 4, "fresh"))
	if !r.pendingFromOthers || r.history[1].Text != "fresh" {
		t.Fatal("fresh messages no longer trigger a turn")
	}
}

// The loop may decide again the instant a turn is posted, before the pump has
// delivered the post back through the room. Until the post is in history the
// floor still sees somebody else as the last speaker, so with a message
// pending from while the model was thinking the agent would be at the front
// of the queue for a turn it had just taken, and speak twice in a row. The
// post must therefore be in the runner's own state when perform returns, and
// the pump's later copy of it must not be counted twice.
func TestAPostIsInHistoryBeforeTheNextDecision(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "quite so."})
	cfg := testAgent(rm, nil)
	// Not started: no pump runs, so nothing reaches history but what the
	// runner puts there itself.
	r := NewRunner(svc, llm, make(chan struct{}, 1), cfg, testFloor(), false, quietLog())
	r.here = []chat.Participant{
		{Node: "node1", Name: cfg.Name, Kind: chat.AuthorAgent, AgentID: cfg.ID},
		{Node: "node1", Name: "bruno", Kind: chat.AuthorAgent, AgentID: "agent2"},
	}
	asked, err := svc.Post(ctx, rm.ID, room.Author{Name: "bruno", Kind: chat.AuthorAgent, AgentID: "agent2"}, "well?")
	if err != nil {
		t.Fatal(err)
	}
	r.absorb(asked)
	if _, speak := r.decide(); !speak {
		t.Fatalf("the agent will not answer a question put to the room: %s", r.waiting)
	}

	r.takeTurn(ctx, "")

	last, ok := lastSpoken(r.history)
	if !ok || !r.isMine(last) {
		t.Fatalf("the agent's own post is not in its history when its turn ends: %v", r.history)
	}
	if r.pendingFromOthers {
		t.Fatal("the agent's own post left something pending")
	}

	// The pump delivers the same post a moment later.
	msgs, err := svc.Messages(ctx, rm.ID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		r.absorb(m)
	}
	var mine int
	for _, m := range r.history {
		if r.isMine(m) {
			mine++
		}
	}
	if mine != 1 {
		t.Fatalf("the agent's post appears %d times in its history", mine)
	}
}
