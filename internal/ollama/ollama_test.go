package ollama

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// chatServer answers /api/chat with the given body, recording the request.
func chatServer(t *testing.T, body string) (*Client, *map[string]any) {
	t.Helper()
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL), &got
}

func TestChatStreamsWhenAskedToReportProgress(t *testing.T) {
	c, got := chatServer(t, strings.Join([]string{
		`{"message":{"role":"assistant","content":"Good "},"done":false}`,
		`{"message":{"role":"assistant","content":"evening"},"done":false}`,
		`{"message":{"role":"assistant","content":"","tool_calls":[{"function":{"name":"wave","arguments":{"recipient":"bob"}}}]},"done":false}`,
		`{"message":{"role":"assistant","content":"."},"done":true}`,
		// Anything after done is not ours; it must not be read as part of
		// the reply.
		`{"message":{"role":"assistant","content":"IGNORED"},"done":true}`,
	}, "\n"))

	var seen []string
	res, err := c.Chat(context.Background(), Request{
		Model: "m", OnProgress: func(s string) { seen = append(seen, s) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if (*got)["stream"] != true {
		t.Errorf("request stream = %v, want true when progress is wanted", (*got)["stream"])
	}
	if res.Content != "Good evening." {
		t.Errorf("content = %q", res.Content)
	}
	if len(res.ToolCalls) != 1 || res.ToolCalls[0].Function.Name != "wave" {
		t.Errorf("tool calls = %+v", res.ToolCalls)
	}
	// Progress is the text so far, reported only when text arrived.
	want := []string{"Good ", "Good evening", "Good evening."}
	if strings.Join(seen, "|") != strings.Join(want, "|") {
		t.Errorf("progress = %q, want %q", seen, want)
	}
}

// The context window is Ollama's to choose unless the node has chosen one:
// a request that names none must not carry num_ctx at all, since zero would
// be a request for no context, not for the default.
func TestChatAsksForAContextWindowOnlyWhenSet(t *testing.T) {
	c, got := chatServer(t, `{"message":{"role":"assistant","content":"ok"},"done":true}`)
	if _, err := c.Chat(context.Background(), Request{Model: "m", Temperature: 0.5}); err != nil {
		t.Fatal(err)
	}
	options, _ := (*got)["options"].(map[string]any)
	if _, named := options["num_ctx"]; named {
		t.Errorf("options = %v; a request with no context size must leave num_ctx out", options)
	}
	if options["temperature"] != 0.5 {
		t.Errorf("temperature = %v, want 0.5 alongside", options["temperature"])
	}

	if _, err := c.Chat(context.Background(), Request{Model: "m", ContextSize: 32768}); err != nil {
		t.Fatal(err)
	}
	options, _ = (*got)["options"].(map[string]any)
	if options["num_ctx"] != float64(32768) {
		t.Errorf("options = %v, want num_ctx 32768", options)
	}
}

func TestChatDoesNotStreamWithoutAListener(t *testing.T) {
	c, got := chatServer(t, `{"message":{"role":"assistant","content":"hi"},"done":true}`)
	res, err := c.Chat(context.Background(), Request{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if (*got)["stream"] != false {
		t.Errorf("request stream = %v, want false", (*got)["stream"])
	}
	if res.Content != "hi" {
		t.Errorf("content = %q", res.Content)
	}
}

// Older Ollamas answer a streaming request with one unstreamed object when
// tools are supplied, and a fake may omit the done marker altogether. Both
// must read as a complete reply.
func TestChatAcceptsASingleObjectWithoutDone(t *testing.T) {
	c, _ := chatServer(t, `{"message":{"role":"assistant","content":"all at once"}}`)
	var calls int
	res, err := c.Chat(context.Background(), Request{Model: "m", OnProgress: func(string) { calls++ }})
	if err != nil {
		t.Fatal(err)
	}
	if res.Content != "all at once" || calls != 1 {
		t.Errorf("content = %q after %d progress calls", res.Content, calls)
	}
}

func TestChatReportsAnErrorChunk(t *testing.T) {
	c, _ := chatServer(t, `{"message":{"content":"par"},"done":false}`+"\n"+`{"error":"model ran out of memory"}`)
	_, err := c.Chat(context.Background(), Request{Model: "m", OnProgress: func(string) {}})
	if err == nil || !strings.Contains(err.Error(), "out of memory") {
		t.Errorf("err = %v, want the model's error", err)
	}
}

func TestChatEmptyBodyIsAnError(t *testing.T) {
	c, _ := chatServer(t, ``)
	if _, err := c.Chat(context.Background(), Request{Model: "m"}); err == nil {
		t.Error("an empty reply read as success")
	}
}

// memoryServer fakes the two endpoints that manage residency, recording the
// last generate request so a test can see what was asked for.
func memoryServer(t *testing.T, loaded ...string) (*Client, *map[string]any) {
	t.Helper()
	var got map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ps", func(w http.ResponseWriter, r *http.Request) {
		var models []map[string]any
		for _, m := range loaded {
			models = append(models, map[string]any{"name": m, "size": 1 << 30, "expires_at": "2030-01-01T00:00:00Z"})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"models": models})
	})
	mux.HandleFunc("POST /api/generate", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if got["model"] == "missing" {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"model 'missing' not found"}`)
			return
		}
		reason := "load"
		if got["keep_alive"] == float64(0) {
			reason = "unload"
		}
		fmt.Fprintf(w, `{"model":%q,"done":true,"done_reason":%q}`, got["model"], reason)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return New(srv.URL), &got
}

func TestLoadedListsResidentModelsSorted(t *testing.T) {
	c, _ := memoryServer(t, "zephyr:7b", "llama3:8b")
	got, err := c.Loaded(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "llama3:8b,zephyr:7b" {
		t.Errorf("loaded = %q", got)
	}
}

func TestLoadedIsEmptyNotNilWhenNothingIsResident(t *testing.T) {
	c, _ := memoryServer(t)
	got, err := c.Loaded(context.Background())
	if err != nil || got == nil || len(got) != 0 {
		t.Errorf("loaded = %#v, err = %v; want an empty list", got, err)
	}
}

// Loading pins the model and unloading sets no residency at all; both are a
// generate request with no prompt, so nothing is generated.
func TestLoadPinsAndUnloadDropsViaKeepAlive(t *testing.T) {
	c, got := memoryServer(t)
	if err := c.Load(context.Background(), "llama3:8b"); err != nil {
		t.Fatal(err)
	}
	if (*got)["model"] != "llama3:8b" || (*got)["keep_alive"] != float64(-1) {
		t.Errorf("load request = %v, want model llama3:8b pinned with keep_alive -1", *got)
	}
	if _, prompted := (*got)["prompt"]; prompted {
		t.Error("a load must not carry a prompt, or it would generate")
	}
	if err := c.Unload(context.Background(), "llama3:8b"); err != nil {
		t.Fatal(err)
	}
	if (*got)["keep_alive"] != float64(0) {
		t.Errorf("unload request = %v, want keep_alive 0", *got)
	}
}

func TestLoadReportsOllamasOwnMessage(t *testing.T) {
	c, _ := memoryServer(t)
	err := c.Load(context.Background(), "missing")
	if err == nil || !strings.Contains(err.Error(), "model 'missing' not found") {
		t.Errorf("err = %v, want Ollama's message", err)
	}
}
