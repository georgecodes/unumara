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
