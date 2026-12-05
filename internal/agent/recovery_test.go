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

func TestLateHistoryKeepsTranscriptOrderAndCurrentTrigger(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	r := NewRunner(svc, nil, nil, testAgent(rm, func(a *chat.Agent) { a.Params.History = 2 }), testFloor(), false, quietLog())
	message := func(wall, arrived int64, text string) chat.Message {
		return chat.Message{Node: "peer", Seq: wall, Arrived: arrived, Kind: chat.KindChat,
			AuthorKind: chat.AuthorHuman, Stamp: hlc.Stamp{Wall: wall, Node: "peer"}, Text: text}
	}
	r.absorb(message(20, 1, "newest"))
	seen := r.triggerSeen
	r.pendingFromOthers = false // the latest turn has already been handled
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
