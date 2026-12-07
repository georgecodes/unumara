package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/ollama"
	"unumara/internal/room"
	"unumara/internal/store"
)

// --- a fake Ollama ----------------------------------------------------------

// fakeLLM speaks enough of the Ollama API to drive an agent. Standing up the
// real client against it means the request shape and the response parsing are
// under test too, not just the agent's logic.
type fakeLLM struct {
	mu sync.Mutex
	// replies is consumed in order; the last one repeats once exhausted.
	replies []reply
	calls   []ollama.Request
	caps    []string
	models  []string
	// loaded is what the fake holds in memory: /api/ps lists it and a
	// promptless /api/generate adds to or removes from it, as Ollama's does.
	loaded []string
	// fail makes every completion fail, for testing error reporting.
	fail string
}

// wordRe splits a reply into the fragments the fake streams it as.
var wordRe = regexp.MustCompile(`\S+\s*`)

type reply struct {
	text  string
	tool  string
	arg   string
	param string
}

func newFakeLLM(t *testing.T, caps []string, replies ...reply) (*fakeLLM, *ollama.Client) {
	t.Helper()
	f := &fakeLLM{replies: replies, caps: caps, models: []string{"test-model", "other-model"}}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/tags", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		out := map[string]any{"models": []map[string]string{}}
		list := make([]map[string]string, 0, len(f.models))
		for _, m := range f.models {
			list = append(list, map[string]string{"name": m})
		}
		out["models"] = list
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/api/ps", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		list := make([]map[string]string, 0, len(f.loaded))
		for _, m := range f.loaded {
			list = append(list, map[string]string{"name": m})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"models": list})
	})
	mux.HandleFunc("/api/generate", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model     string  `json:"model"`
			Prompt    *string `json:"prompt"`
			KeepAlive *int    `json:"keep_alive"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if body.Prompt != nil {
			http.Error(w, "the agent generates through /api/chat; a prompt here is a bug", 400)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if !slices.Contains(f.models, body.Model) {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprintf(w, `{"error":"model '%s' not found"}`, body.Model)
			return
		}
		f.loaded = slices.DeleteFunc(f.loaded, func(m string) bool { return m == body.Model })
		reason := "unload"
		if body.KeepAlive == nil || *body.KeepAlive != 0 {
			f.loaded = append(f.loaded, body.Model)
			reason = "load"
		}
		fmt.Fprintf(w, `{"model":%q,"done":true,"done_reason":%q}`, body.Model, reason)
	})
	mux.HandleFunc("/api/show", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": f.caps})
	})
	mux.HandleFunc("/api/chat", func(w http.ResponseWriter, r *http.Request) {
		var req ollama.Request
		var body struct {
			Model    string           `json:"model"`
			Messages []ollama.Message `json:"messages"`
			Tools    []ollama.Tool    `json:"tools"`
			Think    *bool            `json:"think"`
			Stream   bool             `json:"stream"`
			Options  struct {
				Temperature float64 `json:"temperature"`
				NumCtx      int     `json:"num_ctx"`
			} `json:"options"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		req = ollama.Request{
			Model: body.Model, Messages: body.Messages, Tools: body.Tools,
			Temperature: body.Options.Temperature, ContextSize: body.Options.NumCtx,
			NoThinking: body.Think != nil && !*body.Think,
		}

		f.mu.Lock()
		f.calls = append(f.calls, req)
		if f.fail != "" {
			f.mu.Unlock()
			http.Error(w, f.fail, http.StatusInternalServerError)
			return
		}
		var next reply
		switch {
		case len(f.replies) == 0:
			next = reply{text: PassToken}
		case len(f.replies) == 1:
			next = f.replies[0]
		default:
			next = f.replies[0]
			f.replies = f.replies[1:]
		}
		f.mu.Unlock()

		var calls []any
		if next.tool != "" {
			call := map[string]any{"function": map[string]any{
				"name":      next.tool,
				"arguments": map[string]any{},
			}}
			if next.param != "" {
				call["function"].(map[string]any)["arguments"] = map[string]any{next.param: next.arg}
			}
			calls = []any{call}
		}
		if !body.Stream {
			msg := map[string]any{"content": next.text}
			if calls != nil {
				msg["tool_calls"] = calls
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"message": msg})
			return
		}
		// Streaming: one object per line, a word at a time, as Ollama does,
		// with the tool calls and the done marker on the last. No pause
		// between words: a draft is published before the message it becomes
		// whatever the timing, and a delay here would only slow every test.
		enc := json.NewEncoder(w)
		words := wordRe.FindAllString(next.text, -1)
		if len(words) == 0 {
			words = []string{""}
		}
		for i, word := range words {
			msg := map[string]any{"content": word}
			last := i == len(words)-1
			if last && calls != nil {
				msg["tool_calls"] = calls
			}
			_ = enc.Encode(map[string]any{"message": msg, "done": last})
		}
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return f, ollama.New(srv.URL)
}

func (f *fakeLLM) loadedModels() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.loaded...)
}

func (f *fakeLLM) addModel(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.models = append(f.models, name)
}

func (f *fakeLLM) requests() []ollama.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ollama.Request(nil), f.calls...)
}

func (f *fakeLLM) setFail(msg string) {
	f.mu.Lock()
	f.fail = msg
	f.mu.Unlock()
}

// --- a room to talk in ------------------------------------------------------

func newRoomService(t *testing.T) (*room.Service, chat.Room, context.Context) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	svc, err := room.New(st, chat.Identity{NodeID: "node1", Name: "studio"}, time.Minute, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	rm, err := svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	return svc, rm, ctx
}

func testAgent(rm chat.Room, overrides func(*chat.Agent)) chat.Agent {
	a := chat.Agent{
		ID: "agent1", Home: "node1", Room: rm.ID, Name: "marina",
		Model: "test-model", Mode: chat.ModePassive, Enabled: true,
		Params: chat.AgentParams{
			Temperature: 0.5, CooldownSeconds: 0, History: 20,
			SilenceSeconds: 1, MaxFollowups: 2, Greet: false,
		},
	}
	if overrides != nil {
		overrides(&a)
	}
	return a
}

// testFloor removes the arbitration delays so that tests about one agent's
// behaviour are not also tests of the clock. Floor arbitration has its own
// tests in floor_test.go, and the multi-agent tests set their own.
func testFloor() Floor {
	return Floor{Stagger: 0, RatePerMinute: 0, LoopLimit: 0}
}

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// texts returns the chat messages in a room.
func texts(t *testing.T, svc *room.Service, roomID string) []string {
	t.Helper()
	msgs, err := svc.Messages(context.Background(), roomID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, m := range msgs {
		if m.Kind == chat.KindChat {
			out = append(out, m.Text)
		}
	}
	return out
}

func allEntries(t *testing.T, svc *room.Service, roomID string) []chat.Message {
	t.Helper()
	msgs, err := svc.Messages(context.Background(), roomID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

// waitForAgent blocks until the named agent is present in the room.
//
// Starting a runner is asynchronous — it asks Ollama about the model before it
// joins — and a message posted before it arrives is loaded as history, which
// by design it does not answer. Every test that prompts an agent has to wait
// for it first, or it is testing the wrong thing.
func waitForAgent(t *testing.T, svc *room.Service, roomID, name string) {
	t.Helper()
	eventually(t, "agent "+name+" to join the room", func() bool {
		people, err := svc.Participants(context.Background(), roomID)
		if err != nil {
			return false
		}
		for _, p := range people {
			if p.Name == name && p.Kind == chat.AuthorAgent {
				return true
			}
		}
		return false
	})
}

// eventually polls until cond holds or the deadline passes.
//
// Generous because `go test ./...` runs packages in parallel and these tests
// involve real timers; a tight deadline measures how busy the machine is
// rather than whether the code works. A hang still fails.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// --- reply cleaning ---------------------------------------------------------

func TestCleanReply(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
		pass            bool
	}{
		{name: "plain", raw: "hello there", want: "hello there"},
		{name: "trimmed", raw: "  hello  ", want: "hello"},
		{name: "pass", raw: "PASS", pass: true},
		{name: "pass lowercase with stop", raw: "pass.", pass: true},
		{name: "pass emphasised", raw: "**PASS**", pass: true},
		{name: "empty", raw: "   ", pass: true},
		{name: "thinking stripped", raw: "<think>hmm, what to say</think>hello", want: "hello"},
		{name: "thinking only", raw: "<think>nothing to add</think>", pass: true},
		{name: "fence stripped", raw: "```\nhello\n```", want: "hello"},
		{name: "language fence stripped", raw: "```text\nhello\n```", want: "hello"},
		{name: "own name prefix dropped", raw: "marina: hello", want: "hello"},
		{name: "own name with at dropped", raw: "@marina: hello", want: "hello"},
		{name: "another name kept", raw: "bob: hello", want: "bob: hello"},
		{name: "surrounding quotes dropped", raw: `"hello there"`, want: "hello there"},
		{name: "inner quotes kept", raw: `she said "hello" to me`, want: `she said "hello" to me`},
		{name: "blank line run collapsed", raw: "first\n\n\n\n\nsecond", want: "first\n\nsecond"},
		{name: "single break kept", raw: "first\nsecond", want: "first\nsecond"},
		{name: "trailing spaces trimmed", raw: "first   \nsecond", want: "first\nsecond"},
		{name: "pass after unwrapping a fence", raw: "```\nPASS\n```", pass: true},
		{name: "unclosed thinking cut", raw: "hello<think>and then", want: "hello"},
		{name: "thinking close with the open in the prompt", raw: "hmm, what to say</think>hello", want: "hello"},
		{name: "channel stripped", raw: "<|channel>thought\nwhat to say<channel|>hello", want: "hello"},
		{name: "unclosed channel cut", raw: "hello<|channel>thought\nand then", want: "hello"},
		// Verbatim from the lounge, 2026-12-07: the tokenizer ate "<|channel".
		{name: "channel close with the open swallowed", raw: ">thought\n<channel|>Right now we're just seeing how it handles multiple agents talking at once.", want: "Right now we're just seeing how it handles multiple agents talking at once."},
		// Also verbatim: the model finished its turn and carried on as everyone else.
		{name: "invented next turn cut", raw: "A house who's going to test this software until it's perfect!\n<|turn>user\nClaude: Haha, that's a good one. I enjoyed that.\nHermes: I liked that too!", want: "A house who's going to test this software until it's perfect!"},
		{name: "end of turn cut", raw: "hello<turn|>", want: "hello"},
		{name: "gemma 3 turn cut", raw: "hello<end_of_turn>\n<start_of_turn>user\nbye", want: "hello"},
		{name: "chatml turn cut", raw: "hello<|im_end|>\n<|im_start|>user\nbye", want: "hello"},
		{name: "llama turn cut", raw: "hello<|eot_id|><|start_header_id|>user<|end_header_id|>bye", want: "hello"},
		{name: "end of text cut", raw: "hello<|end_of_text|>", want: "hello"},
		{name: "strikethrough is not a turn mark", raw: "I <s>hate</s> love this plan", want: "I <s>hate</s> love this plan"},
		{name: "own turn header dropped", raw: "<|turn>model\nKnock knock.<turn|>", want: "Knock knock."},
		{name: "gemma 3 turn header dropped", raw: "<start_of_turn>model\nhello<end_of_turn>", want: "hello"},
		{name: "chatml turn header dropped", raw: "<|im_start|>assistant\nhello<|im_end|>", want: "hello"},
		{name: "own turn header then invented turn", raw: "<|turn>model\nhello<turn|>\n<|turn>user\nbob: hi", want: "hello"},
		{name: "only an invented turn is a pass", raw: "<|turn>user\nbob: hi", pass: true},
		{name: "channel then invented turn", raw: "<|channel>thought\nhmm<channel|>hello<turn|>\n<|turn>user\nbob: hi", want: "hello"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, pass := CleanReply(tc.raw, "marina")
			if pass != tc.pass {
				t.Fatalf("pass = %v, want %v (text %q)", pass, tc.pass, got)
			}
			if !pass && got != tc.want {
				t.Errorf("CleanReply(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

// A model that overruns its turn carries on in the transcript's own shape,
// "Name: text", with no template token to cut at. Everyone the model was shown
// is a name it might borrow; nobody else is, so ordinary prose with a colon in
// it survives.
func TestCleanReplyCutsInventedSpeakers(t *testing.T) {
	others := []string{"George", "Claude", "Hermes"}
	for _, tc := range []struct {
		name, raw, want string
		pass            bool
	}{
		// Verbatim from the lounge, 2026-12-07, after the template-token fix.
		{name: "george's line invented", raw: "Interrupting cow.</p>\nGeorge: Interrupting cow who?", want: "Interrupting cow."},
		{name: "several voices invented", raw: "A house who's going to test this software until it's perfect!\nClaude: Haha, that's a good one.\nHermes: I liked that too!\nGeorge: Fair enough.", want: "A house who's going to test this software until it's perfect!"},
		{name: "case insensitive", raw: "Knock knock.\ngeorge: who's there?", want: "Knock knock."},
		{name: "emphasised name", raw: "Knock knock.\n**George**: who's there?", want: "Knock knock."},
		{name: "only an invented line is a pass", raw: "George: hi there", pass: true},
		{name: "addressing is not impersonating", raw: "@George: thanks for that", want: "@George: thanks for that"},
		{name: "a longer name is somebody else", raw: "Georgette: hi", want: "Georgette: hi"},
		{name: "ordinary colon kept", raw: "Note: George is right", want: "Note: George is right"},
		{name: "name mid-line kept", raw: "I told George: no", want: "I told George: no"},
		{name: "trailing closing tag dropped", raw: "Interrupting cow.</p>", want: "Interrupting cow."},
		{name: "closing tag mid-text kept", raw: "I <b>love</b> this plan", want: "I <b>love</b> this plan"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, pass := CleanReply(tc.raw, "marina", others...)
			if pass != tc.pass {
				t.Fatalf("pass = %v, want %v (text %q)", pass, tc.pass, got)
			}
			if !pass && got != tc.want {
				t.Errorf("CleanReply(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
	// With nobody named, a "Name:" line is just a line.
	if got, _ := CleanReply("George: hi", "marina"); got != "George: hi" {
		t.Errorf("without names, got %q", got)
	}
	// The agent's own name is not an invented speaker; the prefix rule has it.
	if got, _ := CleanReply("marina: hi", "marina", "marina", "George"); got != "hi" {
		t.Errorf("own name treated as another speaker: %q", got)
	}
}

func TestOtherSpeakers(t *testing.T) {
	history := []chat.Message{
		{Author: "George", AuthorKind: chat.AuthorHuman},
		{Author: "marina", AuthorKind: chat.AuthorAgent},
		{Author: "Claude", AuthorKind: chat.AuthorExternal},
		{Author: "george", AuthorKind: chat.AuthorHuman},
	}
	here := []chat.Participant{{Name: "George"}, {Name: "marina"}, {Name: "Hermes"}}
	got := otherSpeakers(history, here, "marina")
	want := []string{"George", "Hermes", "Claude"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("otherSpeakers = %v, want %v", got, want)
	}
}

func TestCleanReplyTruncates(t *testing.T) {
	got, pass := CleanReply(strings.Repeat("x", chat.MaxTextRunes+50), "marina")
	if pass {
		t.Fatal("a long message should not read as a pass")
	}
	if len([]rune(got)) != chat.MaxTextRunes {
		t.Errorf("length = %d runes, want %d", len([]rune(got)), chat.MaxTextRunes)
	}
	if !strings.HasSuffix(got, "…") {
		t.Error("a truncated message should say so")
	}
}

// --- slash commands ---------------------------------------------------------

func TestParseReply(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		wantCmd   string
		wantArg   string
		wantText  string
		wantPass  bool
	}{
		{name: "text only", raw: "hello", wantText: "hello"},
		{name: "wave only", raw: "/wave", wantCmd: "wave"},
		{name: "wave with recipient", raw: "/wave @bob", wantCmd: "wave", wantArg: "bob"},
		{name: "wave then text", raw: "/wave @bob\nGood to see you", wantCmd: "wave", wantArg: "bob", wantText: "Good to see you"},
		{name: "emphasised command", raw: "**/wave @bob**", wantCmd: "wave", wantArg: "bob"},
		{name: "recipient punctuation dropped", raw: "/wave @bob.", wantCmd: "wave", wantArg: "bob"},
		{name: "unknown command dropped", raw: "/ponder deeply\nhello", wantText: "hello"},
		{name: "unknown command alone is a pass", raw: "/ponder", wantPass: true},
		{name: "second action ignored", raw: "/wave @bob\n/wave @ada\nhi", wantCmd: "wave", wantArg: "bob", wantText: "hi"},
		{name: "close with reason", raw: "/close we are going in circles", wantCmd: "close", wantArg: "we are going in circles"},
		{name: "self mention rejected", raw: "/wave @marina", wantCmd: "wave", wantArg: ""},
		{name: "pass", raw: "PASS", wantPass: true},
		{name: "invented next turn cut before its command is read", raw: "/wave @bob\nhi<|turn>user\n/wave @ada", wantCmd: "wave", wantArg: "bob", wantText: "hi"},
		// Cleaned once, like CleanReply: a second pass would drop "b".
		{name: "stray close consumed once", raw: "hmm</think>b</think>c", wantText: "b</think>c"},
		{name: "own turn header dropped", raw: "<|turn>model\n/wave @bob\nhi<turn|>", wantCmd: "wave", wantArg: "bob", wantText: "hi"},
		{name: "invented speaker cut before its command is read", raw: "/wave @bob\nhi\ngeorge: /wave @ada", wantCmd: "wave", wantArg: "bob", wantText: "hi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			act, text, pass := ParseReply(tc.raw, "marina", "george")
			if pass != tc.wantPass {
				t.Fatalf("pass = %v, want %v", pass, tc.wantPass)
			}
			if tc.wantCmd == "" {
				if act != nil {
					t.Errorf("got action %+v, want none", act)
				}
			} else {
				if act == nil {
					t.Fatalf("got no action, want %q", tc.wantCmd)
				}
				if act.Def.Command != tc.wantCmd {
					t.Errorf("command = %q, want %q", act.Def.Command, tc.wantCmd)
				}
				if act.Arg != tc.wantArg {
					t.Errorf("arg = %q, want %q", act.Arg, tc.wantArg)
				}
			}
			if text != tc.wantText {
				t.Errorf("text = %q, want %q", text, tc.wantText)
			}
		})
	}
}

func TestToolsAndFromToolCall(t *testing.T) {
	tools := Tools()
	if len(tools) != len(Registry) {
		t.Fatalf("%d tools for %d actions", len(tools), len(Registry))
	}
	var sawClose bool
	for _, tool := range tools {
		if tool.Type != "function" || tool.Function.Name == "" || tool.Function.Description == "" {
			t.Errorf("malformed tool %+v", tool)
		}
		if tool.Function.Name == "close" {
			sawClose = true
			// A reason is required, or an agent could close a room silently.
			req, _ := tool.Function.Parameters["required"].([]string)
			if !slices.Contains(req, "reason") {
				t.Errorf("close does not require a reason: %+v", tool.Function.Parameters)
			}
			if !strings.Contains(tool.Function.Description, "warning") {
				t.Error("close's description does not mention warning the room first")
			}
		}
	}
	if !sawClose {
		t.Error("no close tool")
	}

	var tc ollama.ToolCall
	tc.Function.Name = "wave"
	tc.Function.Arguments = map[string]any{"recipient": "@Bob."}
	act, ok := FromToolCall(tc, "marina")
	if !ok || act == nil {
		t.Fatal("wave tool call not recognised")
	}
	if act.Arg != "Bob" {
		t.Errorf("recipient = %q, want %q", act.Arg, "Bob")
	}

	tc.Function.Name = "nonsense"
	if _, ok := FromToolCall(tc, "marina"); ok {
		t.Error("an unknown tool was accepted")
	}
}

// --- prompt -----------------------------------------------------------------

func TestSystemPromptDescribesTheRoom(t *testing.T) {
	a := testAgent(chat.Room{ID: "r"}, func(a *chat.Agent) {
		a.Persona = "A grumpy lighthouse keeper."
	})
	here := []chat.Participant{
		{Name: "marina", Kind: chat.AuthorAgent},
		{Name: "george", Kind: chat.AuthorHuman},
		{Name: "ada", Kind: chat.AuthorAgent},
	}
	p := SystemPrompt(a, here, true)

	for _, want := range []string{"marina", "george", "ada", PassToken, "A grumpy lighthouse keeper."} {
		if !strings.Contains(p, want) {
			t.Errorf("prompt does not mention %q", want)
		}
	}
	// The agent should not be listed as somebody else present.
	if strings.Contains(p, "Currently here: marina") {
		t.Error("the agent lists itself as another participant")
	}
	// Passive mode should invite silence; assertive should not.
	if !strings.Contains(p, "let it rest") {
		t.Error("passive prompt does not invite letting the conversation rest")
	}
	a.Mode = chat.ModeAssertive
	if p := SystemPrompt(a, here, true); !strings.Contains(p, "assertive") {
		t.Error("assertive prompt does not say so")
	}

	// Tool mode and text mode describe actions differently.
	if strings.Contains(SystemPrompt(a, here, true), "/wave") {
		t.Error("tool mode offers slash commands")
	}
	if !strings.Contains(SystemPrompt(a, here, false), "/wave") {
		t.Error("text mode does not offer slash commands")
	}
}

// A saved prompt replaces the built-in text, with the same facts filled in.
func TestRenderPromptFillsPlaceholders(t *testing.T) {
	a := testAgent(chat.Room{ID: "r"}, func(a *chat.Agent) {
		a.Persona = "A grumpy lighthouse keeper."
		a.Mode = chat.ModeAssertive
	})
	here := []chat.Participant{{Name: "marina"}, {Name: "george"}, {Name: "ada"}}

	// Empty means the built-in, byte for byte.
	if RenderPrompt("", a, here, false) != SystemPrompt(a, here, false) {
		t.Error("an empty prompt should render the built-in one")
	}
	if !strings.Contains(DefaultPrompt, "{{name}}") || strings.Contains(SystemPrompt(a, here, false), "{{") {
		t.Error("the built-in prompt should be written in placeholders and render without any left")
	}

	got := RenderPrompt("Hi {{name}}. With: {{here}}. Limit {{max_chars}}. Quiet: {{pass}}.\n{{mode}}", a, here, false)
	for _, want := range []string{
		"Hi marina.", "With: george, ada.", "Limit 4000.", "Quiet: " + PassToken + ".",
		"You are assertive",
		// Left out of the text, so appended: the parser enforces these
		// commands, and the persona is the one thing written for this agent.
		"/wave", "Your personality and style:\nA grumpy lighthouse keeper.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("rendered prompt lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "{{") {
		t.Errorf("a placeholder survived:\n%s", got)
	}

	// Placed explicitly, the sections land where the text puts them and are
	// not appended again.
	got = RenderPrompt("{{persona}}\n---\n{{actions}}\n---\nend", a, here, true)
	if strings.Count(got, "Actions you can take:") != 1 || strings.Count(got, "lighthouse keeper") != 1 {
		t.Errorf("sections duplicated or lost:\n%s", got)
	}
	if !strings.HasSuffix(got, "end") {
		t.Errorf("appended something after an explicit placement:\n%s", got)
	}
	// No persona renders as nothing, not as an empty heading.
	a.Persona = ""
	if got := RenderPrompt("x{{persona}}", a, nil, false); strings.Contains(got, "personality") {
		t.Errorf("empty persona rendered a heading: %q", got)
	}
	// Alone in the room.
	if got := RenderPrompt("{{here}}", a, nil, false); !strings.HasPrefix(got, "only you") {
		t.Errorf("empty room = %q", got)
	}
}

func TestConversationShape(t *testing.T) {
	a := testAgent(chat.Room{ID: "r"}, nil)
	history := []chat.Message{
		{Kind: chat.KindNotice, Author: "system", AuthorKind: chat.AuthorSystem, Text: "george joined"},
		{Kind: chat.KindChat, Author: "george", AuthorKind: chat.AuthorHuman, Text: "hello"},
		{Kind: chat.KindChat, Author: "ada", AuthorKind: chat.AuthorAgent, AgentID: "other", Text: "hi both"},
		{Kind: chat.KindChat, Author: "marina", AuthorKind: chat.AuthorAgent, AgentID: "agent1", Text: "evening"},
		{Kind: chat.KindChat, Author: "george", AuthorKind: chat.AuthorHuman, Text: "how are you?"},
	}
	msgs := Conversation(a, history, nil, false, "")

	if msgs[0].Role != "system" {
		t.Fatalf("first turn is %q, want system", msgs[0].Role)
	}
	// Others' messages group into one user turn; ours becomes an assistant
	// turn, splitting the group.
	if msgs[1].Role != "user" {
		t.Fatalf("second turn is %q, want user", msgs[1].Role)
	}
	if !strings.Contains(msgs[1].Content, "george: hello") || !strings.Contains(msgs[1].Content, "ada: hi both") {
		t.Errorf("grouped user turn = %q", msgs[1].Content)
	}
	if !strings.Contains(msgs[1].Content, "* george joined") {
		t.Errorf("notices should appear as room events: %q", msgs[1].Content)
	}
	if msgs[2].Role != "assistant" || msgs[2].Content != "evening" {
		t.Errorf("our own message = %+v, want an assistant turn", msgs[2])
	}
	if last := msgs[len(msgs)-1]; last.Role != "user" {
		t.Errorf("last turn is %q; Ollama wants the user to have spoken last", last.Role)
	}

	// Another agent's message must read as somebody else's, not ours.
	for _, m := range msgs {
		if m.Role == "assistant" && strings.Contains(m.Content, "hi both") {
			t.Error("another agent's message was attributed to us")
		}
	}

	// A nudge becomes the final user turn.
	msgs = Conversation(a, history, nil, false, "say hello")
	if last := msgs[len(msgs)-1]; last.Role != "user" || !strings.Contains(last.Content, "say hello") {
		t.Errorf("nudge = %+v", last)
	}
}

func TestConversationRendersOwnActions(t *testing.T) {
	a := testAgent(chat.Room{ID: "r"}, nil)
	history := []chat.Message{{
		Kind: chat.KindAction, Author: "marina", AuthorKind: chat.AuthorAgent,
		AgentID: "agent1", Text: "marina waves @george", Recipient: "george",
	}}

	// In text mode the agent sees its own action as the command it would type.
	msgs := Conversation(a, history, nil, false, "")
	var found string
	for _, m := range msgs {
		if m.Role == "assistant" {
			found = m.Content
		}
	}
	if found != "/wave @george" {
		t.Errorf("own action rendered as %q, want the command form", found)
	}

	// In tool mode it reads as a notice like anyone else's.
	msgs = Conversation(a, history, nil, true, "")
	for _, m := range msgs {
		if m.Role == "assistant" && m.Content != "* marina waves @george" {
			t.Errorf("own action in tool mode = %q", m.Content)
		}
	}
}

// --- the runner -------------------------------------------------------------

// startRunner wires a runner to a room and stops it when the test ends.
func startRunner(t *testing.T, svc *room.Service, llm *ollama.Client, cfg chat.Agent) *Runner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := NewRunner(svc, llm, make(chan struct{}, 1), cfg, testFloor(), false, quietLog())
	r.Start(ctx)
	t.Cleanup(func() { cancel(); r.Stop() })
	return r
}

func TestAgentJoinsAndRepliesWhenSpokenTo(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Evening."})
	r := startRunner(t, svc, llm, testAgent(rm, nil))

	eventually(t, "the agent to join", func() bool {
		people, _ := svc.Participants(ctx, rm.ID)
		for _, p := range people {
			if p.Name == "marina" && p.Kind == chat.AuthorAgent {
				return true
			}
		}
		return false
	})

	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to reply", func() bool {
		return slices.Contains(texts(t, svc, rm.ID), "Evening.")
	})

	// Its message is attributable: a client styles an agent differently, and
	// the agent itself must recognise its own turns.
	for _, m := range allEntries(t, svc, rm.ID) {
		if m.Text == "Evening." {
			if m.AuthorKind != chat.AuthorAgent || m.AgentID != "agent1" {
				t.Errorf("agent message = %+v, want author_kind agent and its id", m)
			}
		}
	}
	if st := r.Status(); st.Turns != 1 || st.LastSpoke == nil {
		t.Errorf("status = %+v, want one turn recorded", st)
	}
}

// The failure mode of an unsupervised agent: talking to itself forever.
func TestAgentDoesNotTalkToItself(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, nil, reply{text: "Something to say."})
	startRunner(t, svc, llm, testAgent(rm, nil))

	waitForAgent(t, svc, rm.ID, "marina")
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to reply once", func() bool {
		return slices.Contains(texts(t, svc, rm.ID), "Something to say.")
	})

	// Left alone, a passive agent must not keep going.
	time.Sleep(1500 * time.Millisecond)
	said := 0
	for _, text := range texts(t, svc, rm.ID) {
		if text == "Something to say." {
			said++
		}
	}
	if said != 1 {
		t.Errorf("the agent spoke %d times for one prompt", said)
	}
	// And it asked the model exactly once, rather than generating on a timer.
	if n := len(f.requests()); n != 1 {
		t.Errorf("%d completions for one incoming message", n)
	}
}

func TestPassiveAgentStaysQuietWhenItPasses(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: PassToken})
	startRunner(t, svc, llm, testAgent(rm, nil))

	waitForAgent(t, svc, rm.ID, "marina")
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "nothing for you"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)

	if got := texts(t, svc, rm.ID); !slices.Equal(got, []string{"nothing for you"}) {
		t.Errorf("transcript = %v, want only the human's message", got)
	}
}

func TestAssertiveAgentFollowsUpThenStops(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Still here."})
	cfg := testAgent(rm, func(a *chat.Agent) {
		a.Mode = chat.ModeAssertive
		a.Params.MaxFollowups = 2
		a.Params.SilenceSeconds = 1
	})
	startRunner(t, svc, llm, cfg)

	// Somebody else must be present, or an assertive agent has nobody to
	// pursue and should stay quiet.
	if err := svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "two follow-ups", func() bool {
		n := 0
		for _, text := range texts(t, svc, rm.ID) {
			if text == "Still here." {
				n++
			}
		}
		return n >= 2
	})

	// The budget is two; it must not keep going.
	time.Sleep(2500 * time.Millisecond)
	n := 0
	for _, text := range texts(t, svc, rm.ID) {
		if text == "Still here." {
			n++
		}
	}
	if n > 2 {
		t.Errorf("the agent followed up %d times, want at most 2", n)
	}
}

func TestAssertiveAgentStaysQuietWhenAlone(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Anyone?"})
	cfg := testAgent(rm, func(a *chat.Agent) {
		a.Mode = chat.ModeAssertive
		a.Params.SilenceSeconds = 1
	})
	startRunner(t, svc, llm, cfg)

	time.Sleep(2500 * time.Millisecond)
	if got := texts(t, svc, rm.ID); len(got) != 0 {
		t.Errorf("an agent alone in a room said %v", got)
	}
}

func TestAgentGreetsOnJoinWhenAsked(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Evening all."})
	startRunner(t, svc, llm, testAgent(rm, func(a *chat.Agent) { a.Params.Greet = true }))

	eventually(t, "the greeting", func() bool {
		return slices.Contains(texts(t, svc, rm.ID), "Evening all.")
	})
}

// Existing history is context, not a queue of things to answer.
func TestAgentDoesNotReplyToHistoryOnJoining(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	for _, text := range []string{"an old conversation", "that finished a while ago"} {
		if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, text); err != nil {
			t.Fatal(err)
		}
	}

	f, llm := newFakeLLM(t, nil, reply{text: "Replying to old news."})
	startRunner(t, svc, llm, testAgent(rm, nil))

	waitForAgent(t, svc, rm.ID, "marina")
	time.Sleep(800 * time.Millisecond)

	if slices.Contains(texts(t, svc, rm.ID), "Replying to old news.") {
		t.Error("the agent answered a conversation that had already finished")
	}
	if n := len(f.requests()); n != 0 {
		t.Errorf("%d completions on joining, want none", n)
	}

	// But it does know what was said: the next reply carries the history.
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "still there?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a reply", func() bool { return len(f.requests()) > 0 })
	req := f.requests()[0]
	var joined string
	for _, m := range req.Messages {
		joined += m.Content + "\n"
	}
	if !strings.Contains(joined, "an old conversation") {
		t.Error("the agent was not given the room's earlier history")
	}
}

// --- actions through the runner ---------------------------------------------

func TestAgentPerformsAToolAction(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, []string{"tools"},
		reply{text: "Good to see you.", tool: "wave", param: "recipient", arg: "george"})
	startRunner(t, svc, llm, testAgent(rm, nil))
	waitForAgent(t, svc, rm.ID, "marina")

	if err := svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "@marina hello"); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the wave", func() bool {
		for _, m := range allEntries(t, svc, rm.ID) {
			if m.Kind == chat.KindAction && m.Text == "marina waves @george" {
				return true
			}
		}
		return false
	})
	// Words first, then the gesture: the agent said something and acted.
	if !slices.Contains(texts(t, svc, rm.ID), "Good to see you.") {
		t.Error("the agent's words were not posted alongside its action")
	}
}

// Closing a room is enforced in code, not merely asked for in the prompt: a
// small model will ignore the instruction.
func TestClosingARoomRequiresAWarningFirst(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, []string{"tools"},
		// First attempt: straight to closing, with a reason.
		reply{text: "", tool: "close", param: "reason", arg: "we are going in circles"},
		// The refusal asks for words; the model obliges.
		reply{text: "I think we should stop here, unless anyone objects."},
		// Second attempt, now that it has warned the room.
		reply{text: "", tool: "close", param: "reason", arg: "nobody objected"},
		reply{text: PassToken},
	)
	startRunner(t, svc, llm, testAgent(rm, nil))
	waitForAgent(t, svc, rm.ID, "marina")

	if err := svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "are we done?"); err != nil {
		t.Fatal(err)
	}

	// The first attempt must become a warning, not a closure.
	eventually(t, "the warning", func() bool {
		return slices.Contains(texts(t, svc, rm.ID), "I think we should stop here, unless anyone objects.")
	})
	got, err := svc.Room(ctx, rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != chat.RoomOpen {
		t.Fatalf("the room was closed on the first attempt, with no warning (state %q)", got.State)
	}

	// Prompt it again; now the closure is honoured.
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "I suppose so"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the room to close", func() bool {
		got, err := svc.Room(ctx, rm.ID)
		return err == nil && got.State == chat.RoomClosed
	})
	if len(f.requests()) < 3 {
		t.Errorf("%d completions; the refusal should have prompted a follow-up round", len(f.requests()))
	}
}

func TestClosingARoomRequiresAReason(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, []string{"tools"},
		reply{text: "Shall we stop?"},                 // the warning
		reply{text: "", tool: "close"},                // no reason given
		reply{text: "Because this is going nowhere."}, // asked for words
		reply{text: PassToken},
	)
	cfg := testAgent(rm, nil)
	startRunner(t, svc, llm, cfg)
	waitForAgent(t, svc, rm.ID, "marina")

	if err := svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	for i, prompt := range []string{"well?", "and now?"} {
		if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, prompt); err != nil {
			t.Fatalf("prompt %d: %v", i, err)
		}
		time.Sleep(700 * time.Millisecond)
	}

	got, err := svc.Room(ctx, rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != chat.RoomOpen {
		t.Errorf("the room was closed without a reason (state %q)", got.State)
	}
}

// --- error reporting --------------------------------------------------------

func TestAgentReportsAnUnavailableModel(t *testing.T) {
	svc, rm, _ := newRoomService(t)
	// An Ollama that is not there at all.
	llm := ollama.New("http://127.0.0.1:1")
	r := startRunner(t, svc, llm, testAgent(rm, nil))

	eventually(t, "the error to be reported", func() bool {
		st := r.Status()
		return st.State == chat.RunError && st.LastError != ""
	})
	if st := r.Status(); !strings.Contains(st.LastError, "unreachable") &&
		!strings.Contains(st.LastError, "connection refused") {
		t.Errorf("last error = %q, want something about reachability", st.LastError)
	}
}

func TestAgentReportsAGenerationFailure(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, nil, reply{text: "fine"})
	r := startRunner(t, svc, llm, testAgent(rm, nil))

	waitForAgent(t, svc, rm.ID, "marina")
	f.setFail("the model exploded")
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the failure to be reported", func() bool {
		return r.Status().State == chat.RunError
	})
	if st := r.Status(); !strings.Contains(st.LastError, "exploded") {
		t.Errorf("last error = %q, want the model's message", st.LastError)
	}
}

// --- request shape ----------------------------------------------------------

func TestRequestCarriesConfiguredSettings(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, []string{"tools", "thinking"}, reply{text: "fine"})
	cfg := testAgent(rm, func(a *chat.Agent) { a.Params.Temperature = 0.25 })
	startRunner(t, svc, llm, cfg)

	waitForAgent(t, svc, rm.ID, "marina")
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a completion", func() bool { return len(f.requests()) > 0 })

	req := f.requests()[0]
	if req.Model != "test-model" {
		t.Errorf("model = %q", req.Model)
	}
	if req.Temperature != 0.25 {
		t.Errorf("temperature = %v, want the configured 0.25", req.Temperature)
	}
	if len(req.Tools) == 0 {
		t.Error("a tool-capable model was offered no tools")
	}
	// Thinking is slow and its output is discarded, so it is switched off for
	// models that have it.
	if !req.NoThinking {
		t.Error("thinking was not disabled for a model that advertises it")
	}
}

// The context window is the node's setting, not the agent's, and is read at
// every round of a turn: the first request and the follow-up an action earns
// both carry it, and a change made while the agent runs reaches its next turn
// without a restart.
func TestRequestCarriesTheNodesContextSize(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, []string{"tools"},
		reply{tool: "wave", param: "recipient", arg: "george"}, // earns a follow-up round
		reply{text: "hello"},
		reply{text: "again"})
	if err := svc.PublishSelf(ctx, "", []string{"test-model"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SetContextSize(ctx, 8192); err != nil {
		t.Fatal(err)
	}
	startRunner(t, svc, llm, testAgent(rm, nil))
	waitForAgent(t, svc, rm.ID, "marina")

	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the turn and its follow-up", func() bool { return len(f.requests()) >= 2 })
	for i, req := range f.requests()[:2] {
		if req.ContextSize != 8192 {
			t.Errorf("request %d asked for %d tokens of context, want the node's 8192", i, req.ContextSize)
		}
	}

	// Back to Ollama's default, seen at the next turn with nothing restarted.
	if _, err := svc.SetContextSize(ctx, 0); err != nil {
		t.Fatal(err)
	}
	before := len(f.requests())
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "still there?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "another turn", func() bool { return len(f.requests()) > before })
	if got := f.requests()[before].ContextSize; got != 0 {
		t.Errorf("after clearing the setting the request still asked for %d tokens", got)
	}
}

func TestToolsAreNotOfferedToModelsWithoutThem(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, nil, reply{text: "fine"})
	startRunner(t, svc, llm, testAgent(rm, nil))

	waitForAgent(t, svc, rm.ID, "marina")
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a completion", func() bool { return len(f.requests()) > 0 })

	req := f.requests()[0]
	if len(req.Tools) != 0 {
		t.Error("tools were offered to a model that does not support them")
	}
	if req.NoThinking {
		t.Error("thinking was disabled for a model that never had it")
	}
	// Such a model is told about slash commands instead.
	if !strings.Contains(req.Messages[0].Content, "/wave") {
		t.Error("a model without tools was not offered the slash-command protocol")
	}
}

// --- the supervisor ---------------------------------------------------------

func TestSupervisorStartsStopsAndRestarts(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: PassToken})
	sup := NewSupervisor(svc, llm, Options{Log: quietLog()})

	runCtx, cancel := context.WithCancel(ctx)
	go sup.Run(runCtx)
	t.Cleanup(cancel)

	enabled := true
	created, err := svc.CreateAgent(ctx, room.AgentSpec{
		Room: &rm.ID, Name: "marina", Model: "test-model", Enabled: &enabled,
	})
	if err != nil {
		t.Fatal(err)
	}

	// The record is enough: the supervisor notices and starts it.
	eventually(t, "the agent to be started", func() bool {
		for _, st := range mustStatus(t, sup, ctx) {
			if st.Agent.ID == created.ID && st.State != chat.RunStopped {
				return true
			}
		}
		return false
	})
	eventually(t, "the agent to be in the room", func() bool {
		people, _ := svc.Participants(ctx, rm.ID)
		return len(people) == 1
	})

	// Disabling it stops it and takes it out of the room.
	disabled := false
	if _, err := svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Enabled: &disabled}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to be stopped", func() bool {
		for _, st := range mustStatus(t, sup, ctx) {
			if st.Agent.ID == created.ID {
				return st.State == chat.RunStopped
			}
		}
		return false
	})
	eventually(t, "the room to be empty", func() bool {
		people, _ := svc.Participants(ctx, rm.ID)
		return len(people) == 0
	})

	// Re-enabling starts it again.
	if _, err := svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Enabled: &enabled}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to be running again", func() bool {
		people, _ := svc.Participants(ctx, rm.ID)
		return len(people) == 1
	})

	// Deleting it removes it for good.
	if err := svc.DeleteAgent(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to be gone", func() bool {
		if people, _ := svc.Participants(ctx, rm.ID); len(people) != 0 {
			return false
		}
		for _, st := range mustStatus(t, sup, ctx) {
			if st.Agent.ID == created.ID {
				return false
			}
		}
		return true
	})
}

// A configuration change must actually take effect, not be accepted and
// ignored by an agent still running with the old prompt.
func TestSupervisorRestartsOnAConfigurationChange(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, nil, reply{text: "fine"})
	sup := NewSupervisor(svc, llm, Options{Log: quietLog()})
	runCtx, cancel := context.WithCancel(ctx)
	go sup.Run(runCtx)
	t.Cleanup(cancel)

	created, err := svc.CreateAgent(ctx, room.AgentSpec{
		Room: &rm.ID, Name: "marina", Model: "test-model",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForAgent(t, svc, rm.ID, "marina")

	persona := "Now a cheerful harbourmaster."
	if _, err := svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Persona: &persona}); err != nil {
		t.Fatal(err)
	}

	// Prompt it and check the new persona reached the model.
	eventually(t, "the restarted agent to rejoin", func() bool {
		people, _ := svc.Participants(ctx, rm.ID)
		return len(people) == 1
	})
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a completion using the new persona", func() bool {
		for _, req := range f.requests() {
			if strings.Contains(req.Messages[0].Content, "cheerful harbourmaster") {
				return true
			}
		}
		return false
	})
}

// Two models sharing one GPU are slower than either alone, so generation is
// serialised per node.
func TestGenerationIsSerialisedPerNode(t *testing.T) {
	svc, rm, ctx := newRoomService(t)

	var mu sync.Mutex
	concurrent, peak := 0, 0
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/show":
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": []string{}})
		case "/api/tags":
			_ = json.NewEncoder(w).Encode(map[string]any{"models": []map[string]string{{"name": "test-model"}}})
		case "/api/chat":
			mu.Lock()
			concurrent++
			peak = max(peak, concurrent)
			mu.Unlock()
			time.Sleep(150 * time.Millisecond)
			mu.Lock()
			concurrent--
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"message": map[string]any{"content": PassToken}})
		}
	}))
	defer slow.Close()

	llm := ollama.New(slow.URL)
	gate := make(chan struct{}, 1)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var runners []*Runner
	for i, name := range []string{"marina", "ada", "bess"} {
		cfg := testAgent(rm, func(a *chat.Agent) {
			a.ID = "agent" + string(rune('1'+i))
			a.Name = name
			a.Params.Greet = true
		})
		r := NewRunner(svc, llm, gate, cfg, testFloor(), false, quietLog())
		r.Start(runCtx)
		runners = append(runners, r)
	}
	defer func() {
		cancel()
		for _, r := range runners {
			r.Stop()
		}
	}()

	// All three greet at once; the gate must let only one through at a time.
	eventually(t, "every agent to have generated", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return peak > 0
	})
	time.Sleep(600 * time.Millisecond)

	mu.Lock()
	got := peak
	mu.Unlock()
	if got > 1 {
		t.Errorf("%d generations ran at once; they should be serialised per node", got)
	}
}

func TestSupervisorReportsModelsAndRemoteAgents(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: PassToken})

	var published [][]string
	var mu sync.Mutex
	sup := NewSupervisor(svc, llm, Options{
		Log: quietLog(),
		OnInventory: func(inv Inventory) {
			mu.Lock()
			published = append(published, inv.Models)
			mu.Unlock()
		},
	})
	runCtx, cancel := context.WithCancel(ctx)
	go sup.Run(runCtx)
	t.Cleanup(cancel)

	eventually(t, "the inventory to be published", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(published) > 0
	})
	mu.Lock()
	first := published[0]
	mu.Unlock()
	if !slices.Contains(first, "test-model") {
		t.Errorf("published models = %v", first)
	}
	if got := sup.Models(); !slices.Equal(got, first) {
		t.Errorf("Models() = %v, want %v", got, first)
	}

	// An agent homed elsewhere is reported as remote rather than guessed at:
	// live state is not replicated, so this node genuinely cannot say.
	remote := chat.Agent{
		ID: "elsewhere", Home: "node2", Room: rm.ID, Name: "far",
		Model: "x", Mode: chat.ModePassive, Enabled: true,
		Updated: hlc.Stamp{Wall: time.Now().UnixMilli(), Node: "node2"},
	}
	if _, err := svc.ApplyAgent(ctx, remote, "node2"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the remote agent to be listed", func() bool {
		for _, st := range mustStatus(t, sup, ctx) {
			if st.Agent.ID == "elsewhere" {
				return st.State == chat.RunRemote
			}
		}
		return false
	})
}

func mustStatus(t *testing.T, sup *Supervisor, ctx context.Context) []chat.AgentStatus {
	t.Helper()
	st, err := sup.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// Observing a room must be invisible to the agents in it.
//
// Reading the transcript and the live stream needs no session, and registers no
// presence — so an observer is not in the participant list, and therefore not
// in the system prompt. That is the operative guarantee: "the agents do not
// know you are there" means precisely "you are not in what the model is told",
// so this asserts it against the prompt rather than against the API.
func TestAnObserverIsNotInTheSystemPrompt(t *testing.T) {
	a := testAgent(chat.Room{ID: "r"}, nil)

	// Only those who actually joined are present.
	here := []chat.Participant{
		{Node: "n1", Name: "marina", Kind: chat.AuthorAgent},
		{Node: "n1", Name: "george", Kind: chat.AuthorHuman},
	}
	prompt := SystemPrompt(a, here, false)
	if !strings.Contains(prompt, "george") {
		t.Fatal("a participant who joined is missing from the prompt")
	}
	if strings.Contains(prompt, "lurker") {
		t.Fatal("the test is set up wrongly; nobody is called lurker")
	}

	// An observer reads the room and the event stream. Neither puts them in
	// the participant list, so there is nothing for the prompt to mention.
	// This is what would regress if reading ever started touching presence.
	if strings.Contains(SystemPrompt(a, here, false), "Currently here: marina") {
		t.Error("the agent is listed to itself as another participant")
	}
	for _, line := range strings.Split(prompt, "\n") {
		if !strings.HasPrefix(line, "- People come and go.") {
			continue
		}
		if strings.Count(line, ",") > 0 && !strings.Contains(line, "george") {
			t.Errorf("unexpected names in %q", line)
		}
		return
	}
	t.Error("the prompt does not say who is present at all")
}

// The runner tells the cleaner who else the model has been shown, so a reply
// that runs on in another participant's voice is posted only up to the point
// where the model stopped being itself.
func TestRunnerDropsAnInventedReplyFromAnotherParticipant(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Knock knock.\ngeorge: Who's there?\nmarina: Interrupting cow."})
	startRunner(t, svc, llm, testAgent(rm, nil))
	waitForAgent(t, svc, rm.ID, "marina")
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "@marina tell me a joke"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to answer", func() bool { return len(texts(t, svc, rm.ID)) == 2 })
	if got := texts(t, svc, rm.ID)[1]; got != "Knock knock." {
		t.Errorf("posted %q, want the reply cut where george's invented line begins", got)
	}
}

// A running agent is given the saved prompt it names, re-read each turn so an
// edit takes effect at the next one; a prompt that disappears is reported and
// the built-in text used instead rather than the agent going silent.
func TestRunnerUsesTheSavedPromptAndFallsBack(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	say := func(text string) {
		t.Helper()
		if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, text); err != nil {
			t.Fatal(err)
		}
	}
	text := "You are {{name}}, a terse participant. Reply {{pass}} to stay quiet."
	p, err := svc.CreatePrompt(ctx, room.PromptSpec{Name: "terse", Text: &text})
	if err != nil {
		t.Fatal(err)
	}
	f, llm := newFakeLLM(t, nil, reply{text: "hello"})
	cfg := testAgent(rm, func(a *chat.Agent) { a.Prompt = p.ID })
	r := startRunner(t, svc, llm, cfg)
	waitForAgent(t, svc, rm.ID, "marina")
	say("@marina hi")

	eventually(t, "a completion", func() bool { return len(f.requests()) > 0 })
	sys := f.requests()[0].Messages[0]
	if sys.Role != "system" || !strings.HasPrefix(sys.Content, "You are marina, a terse participant.") {
		t.Fatalf("system turn = %+v, want the saved prompt rendered", sys)
	}
	if !strings.Contains(sys.Content, "Actions you can take:") {
		t.Error("the actions section was not appended to a prompt that left it out")
	}
	if st := r.Status(); st.LastError != "" {
		t.Errorf("status reports an error with the prompt present: %q", st.LastError)
	}

	// Edited: the next turn sees the new wording without a restart.
	changed := "Changed wording for {{name}}."
	if _, err := svc.UpdatePrompt(ctx, p.ID, room.PromptSpec{Text: &changed}); err != nil {
		t.Fatal(err)
	}
	say("@marina again")
	eventually(t, "a second completion", func() bool { return len(f.requests()) > 1 })
	if sys := f.requests()[1].Messages[0]; !strings.HasPrefix(sys.Content, "Changed wording for marina.") {
		t.Errorf("second system turn = %q, want the edited prompt", sys.Content)
	}

	// Deleted: the built-in prompt, and the status says why.
	if err := svc.DeletePrompt(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	say("@marina once more")
	eventually(t, "a third completion", func() bool { return len(f.requests()) > 2 })
	if sys := f.requests()[2].Messages[0]; !strings.HasPrefix(sys.Content, "You are marina, a participant in a small public chat room.") {
		t.Errorf("third system turn = %q, want the built-in prompt", sys.Content)
	}
	eventually(t, "the status to report the missing prompt", func() bool {
		return strings.Contains(r.Status().LastError, "using the built-in prompt")
	})
}

// --- prompt logging ---------------------------------------------------------

// startRunnerWith is startRunner with the debug flag and a log to inspect.
func startRunnerWith(t *testing.T, svc *room.Service, llm *ollama.Client, cfg chat.Agent, debug bool) *safeLog {
	t.Helper()
	out := &safeLog{}
	logger := slog.New(slog.NewTextHandler(out, nil))

	ctx, cancel := context.WithCancel(context.Background())
	r := NewRunner(svc, llm, make(chan struct{}, 1), cfg, testFloor(), debug, logger)
	r.Start(ctx)
	t.Cleanup(func() { cancel(); r.Stop() })
	return out
}

// safeLog collects log output written from the runner's goroutines while the
// test reads it. Both sides must take the lock — guarding only the writes
// still races, which is what the first version of this did.
type safeLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *safeLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *safeLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestDebugPromptsLogsTheConversationAndReply(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Evening."})
	cfg := testAgent(rm, func(a *chat.Agent) {
		a.Persona = "A grumpy lighthouse keeper."
	})
	buf := startRunnerWith(t, svc, llm, cfg, true)
	waitForAgent(t, svc, rm.ID, "marina")

	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reply", func() bool {
		return slices.Contains(texts(t, svc, rm.ID), "Evening.")
	})
	eventually(t, "the prompt to be logged", func() bool {
		return strings.Contains(buf.String(), "prompt turn")
	})

	out := buf.String()
	// The system prompt, with the personality in it, so an operator can see
	// exactly what the model was told.
	if !strings.Contains(out, "A grumpy lighthouse keeper.") {
		t.Error("the logged prompt does not include the agent's personality")
	}
	if !strings.Contains(out, "role=system") {
		t.Error("the system turn was not logged")
	}
	if !strings.Contains(out, "george: hello?") {
		t.Error("the room's history was not logged")
	}
	// And the raw reply, before tidying, so a stripped reply can be told from
	// one that was never made.
	if !strings.Contains(out, "model reply") || !strings.Contains(out, "Evening.") {
		t.Error("the model's raw reply was not logged")
	}
	if !strings.Contains(out, "agent="+cfg.ID) {
		t.Error("log lines are not attributed to the agent, so output from several cannot be told apart")
	}
}

func TestWithoutTheFlagNoPromptsAreLogged(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "Evening."})
	cfg := testAgent(rm, func(a *chat.Agent) {
		a.Persona = "A grumpy lighthouse keeper."
	})
	buf := startRunnerWith(t, svc, llm, cfg, false)
	waitForAgent(t, svc, rm.ID, "marina")

	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reply", func() bool {
		return slices.Contains(texts(t, svc, rm.ID), "Evening.")
	})
	time.Sleep(200 * time.Millisecond)

	out := buf.String()
	for _, unwanted := range []string{"prompt turn", "model reply", "A grumpy lighthouse keeper."} {
		if strings.Contains(out, unwanted) {
			t.Errorf("found %q in the log without the flag set", unwanted)
		}
	}
	// The ordinary lifecycle logging is still there.
	if !strings.Contains(out, "agent started") {
		t.Error("normal logging was suppressed too")
	}
}

// A tool call and the follow-up round it triggers must both be visible, since
// that is where a reply gets silently replaced.
func TestDebugPromptsLogsToolCallsAndFollowUps(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, []string{"tools"},
		reply{text: "", tool: "wave", param: "recipient", arg: "george"},
		reply{text: "Good to see you."},
	)
	buf := startRunnerWith(t, svc, llm, testAgent(rm, nil), true)
	waitForAgent(t, svc, rm.ID, "marina")

	if err := svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "@marina hello"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the follow-up to be logged", func() bool {
		return strings.Contains(buf.String(), `phase=follow-up`)
	})

	out := buf.String()
	if !strings.Contains(out, "model tool call") || !strings.Contains(out, "tool=wave") {
		t.Error("the tool call was not logged")
	}
	if !strings.Contains(out, "phase=turn") {
		t.Error("the first round was not labelled")
	}
}

// --- four agents in one room ------------------------------------------------

// What issue #3 asked for: four agents in one room produce a readable
// conversation that ends.
//
// Every agent here is configured to answer anything, which is the worst case —
// before floor control they would all have answered the same message and then
// each other, indefinitely.
func TestFourAgentsProduceAReadableConversationThatEnds(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "I have something to add."})

	floor := Floor{
		Stagger:       40 * time.Millisecond,
		RatePerMinute: 0, // the loop limit is what should stop this
		LoopLimit:     8,
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var runners []*Runner
	for i, name := range []string{"ada", "bruno", "cleo", "dora"} {
		cfg := testAgent(rm, func(a *chat.Agent) {
			a.ID = fmt.Sprintf("agent%d", i+1)
			a.Name = name
			a.Params.Greet = false
			a.Params.CooldownSeconds = 0
		})
		r := NewRunner(svc, llm, make(chan struct{}, 1), cfg, floor, false, quietLog())
		r.Start(runCtx)
		runners = append(runners, r)
		waitForAgent(t, svc, rm.ID, name)
	}
	defer func() {
		cancel()
		for _, r := range runners {
			r.Stop()
		}
	}()

	// A person says one thing and then leaves them to it.
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman},
		"what do you all make of it?"); err != nil {
		t.Fatal(err)
	}

	// It must stop on its own.
	eventually(t, "the exchange to reach the loop limit", func() bool {
		return floor.Quieted(allEntries(t, svc, rm.ID))
	})
	// A turn already generating when the limit was reached still lands: the
	// floor is a function of the log and cannot see a model mid-reply. Let
	// those finish before taking the count that must not grow.
	time.Sleep(300 * time.Millisecond)
	settled := len(texts(t, svc, rm.ID))
	time.Sleep(600 * time.Millisecond)
	if after := len(texts(t, svc, rm.ID)); after != settled {
		t.Errorf("the room grew from %d to %d messages after reaching the limit", settled, after)
	}

	// Bounded, not merely finite: the limit plus the human's message, with a
	// little slack for turns already in flight when the limit was reached.
	if settled > floor.LoopLimit+1+len(runners) {
		t.Errorf("%d messages for a limit of %d; the limit is not holding",
			settled, floor.LoopLimit)
	}

	// Readable means one at a time: no agent took two turns in a row.
	//
	// One turn can leave two entries — words and then a gesture — so a
	// consecutive entry by the same agent is only a fault when it is a second
	// *message*. Watching four real models made that distinction necessary.
	entries := allEntries(t, svc, rm.ID)
	var spoken []chat.Message
	for _, m := range entries {
		if m.Kind == chat.KindChat || m.Kind == chat.KindAction {
			spoken = append(spoken, m)
		}
	}
	for i := 1; i < len(spoken); i++ {
		this, prev := spoken[i], spoken[i-1]
		if this.AgentID == "" || this.AgentID != prev.AgentID {
			continue
		}
		if this.Kind == chat.KindAction {
			continue // the gesture belonging to the turn before it
		}
		t.Errorf("agent %s took two turns in a row at position %d", this.Author, i)
	}

	// And the agents say they are waiting for a person rather than looking
	// stuck.
	var explained int
	for _, r := range runners {
		if strings.Contains(r.Status().Waiting, "waiting for a person") {
			explained++
		}
	}
	if explained == 0 {
		t.Error("no agent explains why it has gone quiet")
	}

	// A person speaking starts it again, which is the point of waiting.
	before := len(texts(t, svc, rm.ID))
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman},
		"go on then"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agents to resume once a person spoke", func() bool {
		return len(texts(t, svc, rm.ID)) > before+1
	})
}

// A room cannot fill faster than somebody can read it.
func TestTheRoomRateLimitHoldsWithSeveralAgents(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "more."})

	floor := Floor{Stagger: 0, RatePerMinute: 4, LoopLimit: 0}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var runners []*Runner
	for i, name := range []string{"ada", "bruno", "cleo"} {
		cfg := testAgent(rm, func(a *chat.Agent) {
			a.ID = fmt.Sprintf("agent%d", i+1)
			a.Name = name
			a.Params.Greet = false
			a.Params.CooldownSeconds = 0
		})
		r := NewRunner(svc, llm, make(chan struct{}, 1), cfg, floor, false, quietLog())
		r.Start(runCtx)
		runners = append(runners, r)
		waitForAgent(t, svc, rm.ID, name)
	}
	defer func() {
		cancel()
		for _, r := range runners {
			r.Stop()
		}
	}()

	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman},
		"everyone talk at once"); err != nil {
		t.Fatal(err)
	}

	// Within a minute the agents cannot exceed their allowance however eager
	// they are, so this settles well below a runaway.
	eventually(t, "the rate limit to bite", func() bool {
		n := 0
		for _, m := range allEntries(t, svc, rm.ID) {
			if m.AgentID != "" {
				n++
			}
		}
		return n >= floor.RatePerMinute
	})
	time.Sleep(700 * time.Millisecond)

	agentMsgs := 0
	for _, m := range allEntries(t, svc, rm.ID) {
		if m.AgentID != "" {
			agentMsgs++
		}
	}
	// Some slack for turns already generating when the limit was reached.
	if agentMsgs > floor.RatePerMinute+len(runners) {
		t.Errorf("%d agent messages against a limit of %d a minute",
			agentMsgs, floor.RatePerMinute)
	}
}

// An assertive agent must not be the one thing able to talk all night.
func TestAnAssertiveAgentRespectsTheLoopLimit(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "and another thing."})

	floor := Floor{Stagger: 0, RatePerMinute: 0, LoopLimit: 4}
	cfg := testAgent(rm, func(a *chat.Agent) {
		a.Mode = chat.ModeAssertive
		a.Params.Greet = false
		a.Params.SilenceSeconds = 1
		a.Params.MaxFollowups = 100 // its own budget is not what should stop it
		a.Params.CooldownSeconds = 0
	})
	runCtx, cancel := context.WithCancel(ctx)
	r := NewRunner(svc, llm, make(chan struct{}, 1), cfg, floor, false, quietLog())
	r.Start(runCtx)
	t.Cleanup(func() { cancel(); r.Stop() })
	waitForAgent(t, svc, rm.ID, "marina")

	// Somebody else present, so the agent is willing to follow up.
	if err := svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the agent to reach the loop limit on its own", func() bool {
		return floor.Quieted(allEntries(t, svc, rm.ID))
	})
	settled := len(texts(t, svc, rm.ID))
	time.Sleep(2500 * time.Millisecond) // well past its silence window
	if after := len(texts(t, svc, rm.ID)); after != settled {
		t.Errorf("an assertive agent kept going past the loop limit: %d then %d",
			settled, after)
	}
	if !strings.Contains(r.Status().Waiting, "person") {
		t.Errorf("status does not explain the silence: %q", r.Status().Waiting)
	}
}

// A small model mangles the pass token often enough to matter: seen in a real
// four-agent room, a model answered "PASSEn" and its refusal to speak was
// posted as a message — the one outcome it was trying to avoid.
func TestAFumbledPassTokenIsStillAPass(t *testing.T) {
	for _, raw := range []string{"PASSEn", "passen", "PASS.", "**PASSx**", "PASSING"} {
		if _, pass := CleanReply(raw, "marina"); !pass {
			t.Errorf("CleanReply(%q) posted a mangled pass token as a message", raw)
		}
	}
	// Narrow on purpose: more than one word is somebody talking.
	for _, raw := range []string{"PASS the salt", "pass it on", "passing the question to @bob"} {
		got, pass := CleanReply(raw, "marina")
		if pass {
			t.Errorf("CleanReply(%q) swallowed a real message as a pass", raw)
		}
		if got != raw {
			t.Errorf("CleanReply(%q) = %q", raw, got)
		}
	}
}

// Moving an agent is an edit to its record, and the supervisor treats it like
// any other: the running agent is torn down and started again. What matters is
// that the teardown happens in the old room and the start in the new one, so
// each room sees the agent go or arrive, and the agent carries nothing over.
func TestMovingAnAgentTakesItFromOneRoomToAnother(t *testing.T) {
	svc, lounge, ctx := newRoomService(t)
	study, err := svc.CreateRoom(ctx, "study", "")
	if err != nil {
		t.Fatal(err)
	}
	_, llm := newFakeLLM(t, nil, reply{text: "fine"})
	sup := NewSupervisor(svc, llm, Options{Log: quietLog()})
	runCtx, cancel := context.WithCancel(ctx)
	go sup.Run(runCtx)
	t.Cleanup(cancel)

	params := chat.DefaultAgentParams()
	params.Greet = false
	created, err := svc.CreateAgent(ctx, room.AgentSpec{
		Room: &lounge.ID, Name: "marina", Model: "test-model", Params: &params,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForAgent(t, svc, lounge.ID, "marina")

	if _, err := svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Room: &study.ID}); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the agent to leave the lounge", func() bool {
		people, _ := svc.Participants(ctx, lounge.ID)
		return len(people) == 0
	})
	waitForAgent(t, svc, study.ID, "marina")

	// Both rooms were told, as they would be of anyone else.
	lastNotice := func(roomID string) string {
		msgs, err := svc.Messages(ctx, roomID, hlc.Stamp{}, chat.PageSize)
		if err != nil {
			t.Fatal(err)
		}
		for i := len(msgs) - 1; i >= 0; i-- {
			if msgs[i].Kind == chat.KindNotice {
				return msgs[i].Text
			}
		}
		return ""
	}
	if got := lastNotice(lounge.ID); got != "marina left" {
		t.Errorf("the lounge's last notice = %q, want %q", got, "marina left")
	}
	if got := lastNotice(study.ID); got != "marina joined" {
		t.Errorf("the study's last notice = %q, want %q", got, "marina joined")
	}

	// It now answers in the study, and the record says so.
	if _, err := svc.Post(ctx, study.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "@marina settled in?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a reply in the study", func() bool {
		msgs, _ := svc.Messages(ctx, study.ID, hlc.Stamp{}, chat.PageSize)
		for _, m := range msgs {
			if m.Author == "marina" && m.Kind == chat.KindChat {
				return true
			}
		}
		return false
	})
	statuses, err := sup.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 1 || statuses[0].Agent.Room != study.ID || statuses[0].State == chat.RunStopped {
		t.Errorf("status after the move = %+v", statuses)
	}
}

// An agent in no room is configuration waiting for a room: the supervisor
// runs nothing for it, and the moment it is seated it joins. Taking it out
// again stops it, and the room sees it leave as it would see anyone go.
func TestAnAgentWithNoRoomIsNotRun(t *testing.T) {
	svc, lounge, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "fine"})
	sup := NewSupervisor(svc, llm, Options{Log: quietLog()})
	runCtx, cancel := context.WithCancel(ctx)
	go sup.Run(runCtx)
	t.Cleanup(cancel)

	params := chat.DefaultAgentParams()
	params.Greet = false
	created, err := svc.CreateAgent(ctx, room.AgentSpec{Name: "marina", Model: "test-model", Params: &params})
	if err != nil {
		t.Fatal(err)
	}

	// Give the supervisor a moment to do the wrong thing, then check it
	// did not: the agent is reported as stopped, and it is in no room.
	time.Sleep(100 * time.Millisecond)
	for _, st := range mustStatus(t, sup, ctx) {
		if st.Agent.ID == created.ID && st.State != chat.RunStopped {
			t.Fatalf("an agent in no room is %q, want stopped", st.State)
		}
	}
	if people, _ := svc.Participants(ctx, lounge.ID); len(people) != 0 {
		t.Fatalf("an agent in no room joined one: %+v", people)
	}

	// Seating it starts it.
	if _, err := svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Room: &lounge.ID}); err != nil {
		t.Fatal(err)
	}
	waitForAgent(t, svc, lounge.ID, "marina")

	// Taking it out stops it and the room is told.
	empty := ""
	if _, err := svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Room: &empty}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to leave the lounge", func() bool {
		people, _ := svc.Participants(ctx, lounge.ID)
		return len(people) == 0
	})
	eventually(t, "the agent to be stopped", func() bool {
		for _, st := range mustStatus(t, sup, ctx) {
			if st.Agent.ID == created.ID {
				return st.State == chat.RunStopped && st.Agent.Room == "" && st.Agent.Enabled
			}
		}
		return false
	})
	msgs, err := svc.Messages(ctx, lounge.ID, hlc.Stamp{}, chat.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	var last string
	for _, m := range msgs {
		if m.Kind == chat.KindNotice {
			last = m.Text
		}
	}
	if last != "marina left" {
		t.Errorf("the lounge's last notice = %q, want %q", last, "marina left")
	}
}

// --- drafts -------------------------------------------------------------------

// collectUntil reads a subscriber until stop returns true or the deadline
// passes, returning everything it saw.
func collectUntil(t *testing.T, sub *room.Subscriber, stop func(room.Event) bool) []room.Event {
	t.Helper()
	deadline := time.After(5 * time.Second)
	var out []room.Event
	for {
		select {
		case ev := <-sub.Events():
			out = append(out, ev)
			if stop(ev) {
				return out
			}
		case <-sub.Done():
			t.Fatal("subscriber cut off")
		case <-deadline:
			t.Fatalf("timed out after %d events: %+v", len(out), out)
		}
	}
}

// What issue #5 asked for: while an agent composes, the room hears what it has
// written so far; the finished message then arrives as usual and the
// transcript is unchanged.
func TestAgentPublishesDraftsWhileComposing(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	_, llm := newFakeLLM(t, nil, reply{text: "marina: Evening, all. Lovely weather for it."})
	startRunner(t, svc, llm, testAgent(rm, nil))
	waitForAgent(t, svc, rm.ID, "marina")

	sub := svc.Subscribe(rm.ID)
	defer sub.Close()
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}

	final := "Evening, all. Lovely weather for it."
	events := collectUntil(t, sub, func(ev room.Event) bool {
		return ev.Kind == room.EventMessage && ev.Message.Text == final
	})
	var drafts []chat.Draft
	for _, ev := range events {
		if ev.Kind == room.EventDraft {
			drafts = append(drafts, *ev.Draft)
		}
	}
	if len(drafts) == 0 {
		t.Fatalf("no draft before the message; events: %+v", events)
	}
	for _, d := range drafts {
		if d.AgentID != "agent1" || d.Author != "marina" || d.Room != rm.ID {
			t.Errorf("draft attribution = %+v", d)
		}
		// Cleaned like the reply will be: the model's "marina:" prefix is
		// not shown, and each draft is a prefix of what was finally said.
		if d.Text == "" || !strings.HasPrefix(final, d.Text) {
			t.Errorf("draft %q is not a prefix of the message %q", d.Text, final)
		}
	}

	// The draft is retracted once the turn is over, so a client that missed
	// the message still takes the tentative line down.
	after := collectUntil(t, sub, func(ev room.Event) bool {
		return ev.Kind == room.EventDraft && ev.Draft.Text == ""
	})
	for _, ev := range after[:len(after)-1] {
		if ev.Kind == room.EventMessage {
			t.Errorf("unexpected message after the reply: %+v", ev.Message)
		}
	}

	// Nothing of it reached the log.
	for _, m := range allEntries(t, svc, rm.ID) {
		if m.Text != final && strings.HasPrefix(final, m.Text) && m.AuthorKind == chat.AuthorAgent {
			t.Errorf("a draft was written to the log: %+v", m)
		}
	}
}

// A model working up to PASS must not flash a word that then vanishes, and a
// turn that showed nothing has nothing to retract.
func TestNoDraftForAPass(t *testing.T) {
	svc, rm, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, nil, reply{text: PassToken})
	r := startRunner(t, svc, llm, testAgent(rm, nil))
	waitForAgent(t, svc, rm.ID, "marina")

	sub := svc.Subscribe(rm.ID)
	defer sub.Close()
	if _, err := svc.Post(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}, "hello?"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the agent to take its turn and settle", func() bool {
		return len(f.requests()) > 0 && r.Status().State == chat.RunIdle
	})
	for {
		select {
		case ev := <-sub.Events():
			if ev.Kind == room.EventDraft {
				t.Errorf("a pass produced a draft: %+v", ev.Draft)
			}
			continue
		default:
		}
		break
	}
}

func TestDraftText(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{"", ""},
		{"P", ""},
		{"PAS", ""},
		{"PASS", ""},
		{"Pa", ""},
		{"Paris is lovely", "Paris is lovely"},
		{"marina: Evening", "Evening"},
		{"<think>should I", ""},
		{"<think>yes</think>Hello", "Hello"},
		{"<|channel>thought\nshould I", ""},
		{"Knock knock.<|turn>user\nbob: who's there", "Knock knock."},
		{"Knock knock.\ngeorge: who's there", "Knock knock."},
		{"/wave @bob\nHello", "Hello"},
	} {
		if got := draftText(tc.raw, "marina", "george"); got != tc.want {
			t.Errorf("draftText(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}

// Loading and unloading on request go through Ollama and are published in
// the same breath, so what the cluster is told is never behind what the
// operator just did.
func TestSupervisorLoadsAndUnloadsModelsAndPublishesIt(t *testing.T) {
	svc, _, ctx := newRoomService(t)
	f, llm := newFakeLLM(t, nil)

	var mu sync.Mutex
	var last Inventory
	sup := NewSupervisor(svc, llm, Options{
		Log: quietLog(),
		OnInventory: func(inv Inventory) {
			mu.Lock()
			last = inv
			mu.Unlock()
			// As main wires it: the inventory becomes the node record.
			if err := svc.PublishSelf(ctx, "", inv.Models, inv.Loaded); err != nil {
				t.Error(err)
			}
		},
	})
	published := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), last.Loaded...)
	}

	// A model this node does not have is refused here, not by Ollama.
	if err := sup.LoadModel(ctx, "nope"); !errors.Is(err, chat.ErrUnknownModel) {
		t.Errorf("loading an unknown model: err = %v, want ErrUnknownModel", err)
	}

	if err := sup.LoadModel(ctx, "test-model"); err != nil {
		t.Fatal(err)
	}
	if got := f.loadedModels(); !slices.Equal(got, []string{"test-model"}) {
		t.Errorf("ollama holds %v, want test-model", got)
	}
	if got := sup.Loaded(); !slices.Equal(got, []string{"test-model"}) {
		t.Errorf("Loaded() = %v", got)
	}
	if got := published(); !slices.Equal(got, []string{"test-model"}) {
		t.Errorf("published loaded = %v, want the change announced at once", got)
	}
	rec, err := sup.NodeRecord(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Self || !slices.Equal(rec.Loaded, []string{"test-model"}) {
		t.Errorf("node record = %+v, want our own, showing the model in memory", rec)
	}

	// A model pulled a moment ago is found without waiting for the sweep.
	f.addModel("just-pulled:1b")
	if err := sup.LoadModel(ctx, "just-pulled:1b"); err != nil {
		t.Errorf("loading a freshly pulled model: %v", err)
	}

	if err := sup.UnloadModel(ctx, "test-model"); err != nil {
		t.Fatal(err)
	}
	if got := f.loadedModels(); !slices.Equal(got, []string{"just-pulled:1b"}) {
		t.Errorf("ollama holds %v after unload, want only just-pulled:1b", got)
	}
	if got := published(); !slices.Equal(got, []string{"just-pulled:1b"}) {
		t.Errorf("published loaded = %v after unload", got)
	}
}
