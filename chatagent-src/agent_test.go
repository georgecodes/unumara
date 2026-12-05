package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeRoom is a minimal in-memory implementation of openapi.yaml.
type fakeRoom struct {
	mu    sync.Mutex
	msgs  []Message
	users []string
	room  Room
	// lastRunErr is what agent.run returned in the most recent runAgentWith.
	lastRunErr error
}

func (f *fakeRoom) refuseIfEnded(w http.ResponseWriter) bool {
	if f.room.Ended {
		w.WriteHeader(409)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "the chat has ended"})
		return true
	}
	return false
}

func (f *fakeRoom) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/chat/hello", func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Username string }
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		defer f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"username": req.Username, "token": strings.Repeat("a", 32), "room": f.room})
	})
	mux.HandleFunc("/api/chat", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Username string
			Text     string
			Since    int64
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.TrimSpace(req.Text) != "" {
			if f.refuseIfEnded(w) {
				return
			}
			f.msgs = append(f.msgs, Message{ID: int64(len(f.msgs) + 1), Kind: "chat", Username: req.Username, Text: req.Text, Mentions: []string{}, CreatedAt: time.Now()})
		}
		_ = json.NewEncoder(w).Encode(f.sinceLocked(req.Since))
	})
	mux.HandleFunc("/api/action", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Username  string
			Text      string
			Recipient string
			Since     int64
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.TrimSpace(req.Text) == "" {
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "action text is required"})
			return
		}
		if f.refuseIfEnded(w) {
			return
		}
		m := Message{ID: int64(len(f.msgs) + 1), Kind: "action", Username: "system", Actor: req.Username,
			Text: req.Username + " " + req.Text, Mentions: []string{}, CreatedAt: time.Now()}
		if req.Recipient != "" {
			m.Recipient = req.Recipient
			m.Text += " @" + req.Recipient
			m.Mentions = []string{req.Recipient}
		}
		f.msgs = append(f.msgs, m)
		_ = json.NewEncoder(w).Encode(f.sinceLocked(req.Since))
	})
	mux.HandleFunc("/api/chat/end", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Username string
			Reason   string
			Since    int64
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.refuseIfEnded(w) {
			return
		}
		f.endLocked(req.Username, req.Reason)
		_ = json.NewEncoder(w).Encode(f.sinceLocked(req.Since))
	})
	mux.HandleFunc("/api/chat/bye", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	return mux
}

func (f *fakeRoom) sinceLocked(since int64) ChatResponse {
	out := []Message{}
	for _, m := range f.msgs {
		if m.ID > since {
			out = append(out, m)
		}
	}
	return ChatResponse{Messages: out, Users: f.users, Room: f.room}
}

func (f *fakeRoom) endLocked(by, reason string) {
	now := time.Now()
	text := by + " ended the chat"
	if reason != "" {
		text += ": " + reason
	}
	f.msgs = append(f.msgs, Message{ID: int64(len(f.msgs) + 1), Kind: "end", Username: "system", Actor: by, Text: text, Mentions: []string{}, CreatedAt: now})
	f.room = Room{Ended: true, EndedAt: &now, EndedBy: by, Reason: reason}
}

// endedByOther simulates another participant ending the chat.
func (f *fakeRoom) endedByOther(by, reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.endLocked(by, reason)
}

func (f *fakeRoom) posted() []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Message(nil), f.msgs...)
}

// llmReq is what the fake Ollama sees on each /api/chat call.
type llmReq struct {
	Messages []OllamaMessage `json:"messages"`
	Tools    []Tool          `json:"tools"`
}

// responder decides the fake model's answer: text and/or tool calls.
type responder func(req llmReq) (string, []ToolCall)

func fixedReply(s string) responder {
	return func(llmReq) (string, []ToolCall) { return s, nil }
}

// fakeOllama serves /api/show (advertising tools when asked) and /api/chat.
func fakeOllama(t *testing.T, tools bool, respond responder) (*httptest.Server, *[]llmReq) {
	var mu sync.Mutex
	var seen []llmReq
	caps := []string{"completion"}
	if tools {
		caps = append(caps, "tools")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/show" {
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": caps})
			return
		}
		var req llmReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		seen = append(seen, req)
		mu.Unlock()
		content, calls := respond(req)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": map[string]any{
			"role": "assistant", "content": content, "tool_calls": calls,
		}})
	}))
	t.Cleanup(srv.Close)
	return srv, &seen
}

// lastUserContents returns the final message content of each model call.
func lastUserContents(reqs []llmReq) []string {
	var out []string
	for _, r := range reqs {
		out = append(out, r.Messages[len(r.Messages)-1].Content)
	}
	return out
}

func runAgent(t *testing.T, mode Mode, room *fakeRoom, reply string, d time.Duration) (*fakeRoom, []string) {
	room, reqs := runAgentWith(t, mode, room, false, fixedReply(reply), d)
	return room, lastUserContents(reqs)
}

func runAgentWith(t *testing.T, mode Mode, room *fakeRoom, tools bool, respond responder, d time.Duration) (*fakeRoom, []llmReq) {
	roomSrv := httptest.NewServer(room.handler())
	t.Cleanup(roomSrv.Close)
	llmSrv, reqs := fakeOllama(t, tools, respond)
	llm := NewOllama(llmSrv.URL, "fake")
	if err := llm.Probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	if llm.SupportsTools != tools {
		t.Fatalf("Probe: SupportsTools=%v, want %v", llm.SupportsTools, tools)
	}
	rc := NewChatroom(roomSrv.URL)
	if _, err := rc.Hello(context.Background(), "bot"); err != nil {
		t.Fatal(err)
	}
	a := &agent{
		room: rc, llm: llm, poll: 10 * time.Millisecond, cooldown: 0, historyN: 40,
		greet: false, mode: mode, silence: 60 * time.Millisecond, maxFollowups: 2, useTools: tools,
	}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	err := a.run(ctx)
	room.mu.Lock()
	room.lastRunErr = err
	room.mu.Unlock()
	return room, *reqs
}

func TestPassiveNeverSpeaksUnprompted(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	room, _ = runAgent(t, ModePassive, room, "I insist!", 400*time.Millisecond)
	if n := len(room.posted()); n != 0 {
		t.Fatalf("passive agent posted %d message(s) into silence", n)
	}
}

func TestAssertiveFollowsUpThenStops(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	room, prompts := runAgent(t, ModeAssertive, room, "I insist!", 600*time.Millisecond)
	got := room.posted()
	if len(got) != 2 {
		t.Fatalf("assertive agent posted %d message(s), want exactly maxFollowups=2: %+v", len(got), got)
	}
	for _, p := range prompts {
		if !strings.Contains(p, "Nobody has said anything") {
			t.Errorf("follow-up prompt missing nudge: %q", p)
		}
	}
}

func TestAssertiveStaysQuietWhenAlone(t *testing.T) {
	room := &fakeRoom{users: []string{"bot"}}
	room, _ = runAgent(t, ModeAssertive, room, "I insist!", 300*time.Millisecond)
	if n := len(room.posted()); n != 0 {
		t.Fatalf("assertive agent posted %d message(s) to an empty room", n)
	}
}

func TestAssertivePassIsRespected(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	room, prompts := runAgent(t, ModeAssertive, room, passToken, 400*time.Millisecond)
	if n := len(room.posted()); n != 0 {
		t.Fatalf("PASS reply still posted %d message(s)", n)
	}
	if len(prompts) != 2 {
		t.Fatalf("expected 2 follow-up attempts then silence, got %d", len(prompts))
	}
}

func TestActionThenMessageIsPosted(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	room, _ = runAgent(t, ModeAssertive, room, "/wave @human\nHello there!", 200*time.Millisecond)
	got := room.posted()
	if len(got) < 2 {
		t.Fatalf("want an action then a message, got %+v", got)
	}
	if got[0].Kind != "action" || got[0].Actor != "bot" || got[0].Recipient != "human" || got[0].Text != "bot waves @human" {
		t.Errorf("first post should be the wave: %+v", got[0])
	}
	if got[1].Kind != "chat" || got[1].Text != "Hello there!" {
		t.Errorf("second post should be the greeting: %+v", got[1])
	}
}

func waveCall(recipient string) ToolCall {
	var tc ToolCall
	tc.Function.Name = "wave"
	tc.Function.Arguments = map[string]any{"recipient": recipient}
	return tc
}

func TestToolCallWaveThenSpeaks(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	// Round 1: tool call with no text. Round 2 (role tool result present): text.
	respond := func(req llmReq) (string, []ToolCall) {
		last := req.Messages[len(req.Messages)-1]
		if last.Role == "tool" {
			if len(req.Tools) != 0 {
				t.Error("follow-up round should not offer tools")
			}
			return "Hello there!", nil
		}
		offered := map[string]bool{}
		for _, tl := range req.Tools {
			offered[tl.Function.Name] = true
		}
		if !offered["wave"] || !offered["end"] {
			t.Errorf("expected wave and end tools to be offered, got %v", offered)
		}
		return "", []ToolCall{waveCall("@human")}
	}
	room, reqs := runAgentWith(t, ModeAssertive, room, true, respond, 200*time.Millisecond)
	got := room.posted()
	if len(got) < 2 {
		t.Fatalf("want an action then a message, got %+v", got)
	}
	if got[0].Kind != "action" || got[0].Text != "bot waves @human" {
		t.Errorf("first post should be the wave: %+v", got[0])
	}
	if got[1].Kind != "chat" || got[1].Text != "Hello there!" {
		t.Errorf("second post should be the greeting: %+v", got[1])
	}
	if len(reqs) < 2 {
		t.Fatalf("expected a two-round exchange, got %d calls", len(reqs))
	}
	if !strings.Contains(reqs[0].Messages[0].Content, "using the tools provided") {
		t.Error("tool-mode system prompt should describe tools")
	}
}

func TestToolCallWaveOnlyThenPass(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	respond := func(req llmReq) (string, []ToolCall) {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return passToken, nil
		}
		return "", []ToolCall{waveCall("")}
	}
	room, _ = runAgentWith(t, ModeAssertive, room, true, respond, 200*time.Millisecond)
	got := room.posted()
	if len(got) == 0 || got[0].Kind != "action" || got[0].Text != "bot waves" || got[0].Recipient != "" {
		t.Fatalf("want a plain wave, got %+v", got)
	}
	for _, m := range got {
		if m.Kind == "chat" {
			t.Errorf("PASS after the action should post no text, got %+v", m)
		}
	}
}

func TestToolCallWithTextInOneRound(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	respond := func(req llmReq) (string, []ToolCall) {
		return "Welcome aboard!", []ToolCall{waveCall("human")}
	}
	room, reqs := runAgentWith(t, ModeAssertive, room, true, respond, 150*time.Millisecond)
	got := room.posted()
	if len(got) < 2 || got[0].Text != "bot waves @human" || got[1].Text != "Welcome aboard!" {
		t.Fatalf("want wave then text from one round, got %+v", got)
	}
	for _, r := range reqs {
		if r.Messages[len(r.Messages)-1].Role == "tool" {
			t.Error("no follow-up round expected when text came with the tool call")
		}
	}
}

func endCall(reason string) ToolCall {
	var tc ToolCall
	tc.Function.Name = "end"
	tc.Function.Arguments = map[string]any{"reason": reason}
	return tc
}

func kinds(msgs []Message) []string {
	var out []string
	for _, m := range msgs {
		out = append(out, m.Kind+":"+m.Text)
	}
	return out
}

// The model tries to end immediately. First attempt becomes a warning (its
// text is posted, nothing ends); the second attempt ends the chat and the
// agent's run loop returns errChatEnded.
func TestEndRequiresWarningFirst(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	calls := 0
	respond := func(req llmReq) (string, []ToolCall) {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return "I'm thinking of ending this chat; we are getting nowhere. Objections?", nil
		}
		calls++
		if calls == 1 {
			return "", []ToolCall{endCall("we are going in circles")}
		}
		return "Goodbye then.", []ToolCall{endCall("we are going in circles")}
	}
	room, reqs := runAgentWith(t, ModeAssertive, room, true, respond, 600*time.Millisecond)
	got := room.posted()
	want := []string{
		"chat:I'm thinking of ending this chat; we are getting nowhere. Objections?",
		"chat:Goodbye then.",
		"end:bot ended the chat: we are going in circles",
	}
	if strings.Join(kinds(got), "|") != strings.Join(want, "|") {
		t.Fatalf("posted:\n%s\nwant:\n%s", strings.Join(kinds(got), "\n"), strings.Join(want, "\n"))
	}
	if !errors.Is(room.lastRunErr, errChatEnded) {
		t.Errorf("run should return errChatEnded, got %v", room.lastRunErr)
	}
	// The refusal must have been explained to the model as a tool result.
	found := false
	for _, r := range reqs {
		last := r.Messages[len(r.Messages)-1]
		if last.Role == "tool" && strings.Contains(last.Content, "warn the room first") {
			found = true
		}
	}
	if !found {
		t.Error("model was not told why the end was refused")
	}
}

func TestEndWithoutReasonIsRefused(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	respond := func(req llmReq) (string, []ToolCall) {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return "Fair warning: I may end this.", nil
		}
		return "", []ToolCall{endCall("")}
	}
	room, _ = runAgentWith(t, ModeAssertive, room, true, respond, 500*time.Millisecond)
	for _, m := range room.posted() {
		if m.Kind == "end" {
			t.Fatalf("chat was ended without a reason: %+v", m)
		}
	}
	if errors.Is(room.lastRunErr, errChatEnded) {
		t.Error("run should not report the chat as ended")
	}
}

func TestEndViaTextCommand(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	calls := 0
	respond := func(req llmReq) (string, []ToolCall) {
		last := req.Messages[len(req.Messages)-1]
		if strings.HasPrefix(last.Content, "[Not ended") {
			return "Heads up: I think we should wrap this up, nothing new is being said.", nil
		}
		calls++
		if calls == 1 {
			return "/end nothing new is being said", nil
		}
		return "/end nothing new is being said\nBye all.", nil
	}
	room, _ = runAgentWith(t, ModeAssertive, room, false, respond, 600*time.Millisecond)
	got := kinds(room.posted())
	if len(got) != 3 || !strings.HasPrefix(got[0], "chat:Heads up") || got[1] != "chat:Bye all." || got[2] != "end:bot ended the chat: nothing new is being said" {
		t.Fatalf("posted:\n%s", strings.Join(got, "\n"))
	}
}

func TestAgentStopsWhenSomeoneElseEnds(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	go func() {
		time.Sleep(50 * time.Millisecond)
		room.endedByOther("human", "bored")
	}()
	start := time.Now()
	room, _ = runAgentWith(t, ModeAssertive, room, false, fixedReply("I insist!"), 2*time.Second)
	if !errors.Is(room.lastRunErr, errChatEnded) {
		t.Fatalf("run should return errChatEnded, got %v", room.lastRunErr)
	}
	if time.Since(start) > time.Second {
		t.Error("agent did not stop promptly after the chat ended")
	}
	for _, m := range room.posted() {
		if m.Kind == "chat" {
			t.Errorf("agent posted after the chat ended: %+v", m)
		}
	}
}

func TestAgentExitsIfRoomAlreadyEnded(t *testing.T) {
	room := &fakeRoom{users: []string{"bot", "human"}}
	room.endedByOther("human", "done")
	room, reqs := runAgentWith(t, ModeAssertive, room, false, fixedReply("I insist!"), 500*time.Millisecond)
	if !errors.Is(room.lastRunErr, errChatEnded) {
		t.Fatalf("run should return errChatEnded, got %v", room.lastRunErr)
	}
	if len(reqs) != 0 {
		t.Errorf("model should not be consulted in an ended room, got %d calls", len(reqs))
	}
}
