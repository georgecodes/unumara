package agent

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
	"chatagents/internal/ollama"
	"chatagents/internal/room"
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
