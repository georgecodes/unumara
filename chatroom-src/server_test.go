package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newTestServer(t *testing.T, ttl time.Duration) *httptest.Server {
	t.Helper()
	store, err := OpenStore(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	ts := httptest.NewServer(NewServer(store, ttl))
	t.Cleanup(ts.Close)
	return ts
}

func post(t *testing.T, url string, body any, out any) int {
	t.Helper()
	b, _ := json.Marshal(body)
	res, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if out != nil && res.StatusCode != http.StatusNoContent {
		if err := json.NewDecoder(res.Body).Decode(out); err != nil {
			t.Fatalf("decode %s: %v", url, err)
		}
	}
	return res.StatusCode
}

func hello(t *testing.T, ts *httptest.Server, name string) (helloResponse, int) {
	t.Helper()
	var hr helloResponse
	code := post(t, ts.URL+"/api/chat/hello", helloRequest{Username: name}, &hr)
	return hr, code
}

func TestHelloUniqueness(t *testing.T) {
	ts := newTestServer(t, time.Minute)

	if _, code := hello(t, ts, "alice"); code != http.StatusOK {
		t.Fatalf("first hello: got %d", code)
	}
	if _, code := hello(t, ts, "alice"); code != http.StatusConflict {
		t.Fatalf("duplicate hello: got %d, want 409", code)
	}
	if _, code := hello(t, ts, "ALICE"); code != http.StatusConflict {
		t.Fatalf("case-variant hello: got %d, want 409", code)
	}
	if _, code := hello(t, ts, "bob"); code != http.StatusOK {
		t.Fatalf("second user hello: got %d", code)
	}
	for _, bad := range []string{"", "   ", "has space", "way-too-long-username-that-exceeds-limit", "<script>"} {
		if _, code := hello(t, ts, bad); code != http.StatusBadRequest {
			t.Errorf("hello %q: got %d, want 400", bad, code)
		}
	}
}

func TestChatFlow(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	alice, _ := hello(t, ts, "alice")
	bob, _ := hello(t, ts, "bob")

	var resp chatResponse
	code := post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "hi bob",
	}, &resp)
	if code != http.StatusOK {
		t.Fatalf("alice post: got %d", code)
	}
	if len(resp.Messages) != 1 || resp.Messages[0].Text != "hi bob" || resp.Messages[0].Username != "alice" {
		t.Fatalf("alice post response: %+v", resp.Messages)
	}
	if len(resp.Users) != 2 {
		t.Fatalf("users: %v", resp.Users)
	}
	first := resp.Messages[0].ID

	// Bob polls from the beginning and sees alice's message.
	code = post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: bob.Username, Token: bob.Token},
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 1 {
		t.Fatalf("bob poll: code %d, msgs %+v", code, resp.Messages)
	}

	// Bob replies, asking only for messages after alice's.
	code = post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: bob.Username, Token: bob.Token},
		Text:           "  hello alice  ",
		Since:          first,
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 1 || resp.Messages[0].Text != "hello alice" {
		t.Fatalf("bob reply: code %d, msgs %+v", code, resp.Messages)
	}

	// Alice polling with since=0 gets both, in order.
	post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
	}, &resp)
	if len(resp.Messages) != 2 || resp.Messages[0].ID >= resp.Messages[1].ID {
		t.Fatalf("history: %+v", resp.Messages)
	}
}

func TestAuth(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	alice, _ := hello(t, ts, "alice")

	var errResp map[string]string
	code := post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: "alice", Token: "wrong"},
		Text:           "spoof",
	}, &errResp)
	if code != http.StatusUnauthorized {
		t.Fatalf("bad token: got %d, want 401", code)
	}
	code = post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: "nobody", Token: alice.Token},
	}, &errResp)
	if code != http.StatusUnauthorized {
		t.Fatalf("unknown user: got %d, want 401", code)
	}

	// Leaving frees the name immediately.
	code = post(t, ts.URL+"/api/chat/bye", sessionRequest{Username: alice.Username, Token: alice.Token}, nil)
	if code != http.StatusNoContent {
		t.Fatalf("bye: got %d", code)
	}
	if _, code := hello(t, ts, "alice"); code != http.StatusOK {
		t.Fatalf("rejoin after bye: got %d", code)
	}
}

func TestNameReleasedAfterTTL(t *testing.T) {
	ts := newTestServer(t, 50*time.Millisecond)
	old, _ := hello(t, ts, "alice")
	time.Sleep(80 * time.Millisecond)

	fresh, code := hello(t, ts, "alice")
	if code != http.StatusOK {
		t.Fatalf("hello after ttl: got %d", code)
	}
	if fresh.Token == old.Token {
		t.Fatal("expected a new token")
	}
	// The stale token no longer works.
	var errResp map[string]string
	code = post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: "alice", Token: old.Token},
	}, &errResp)
	if code != http.StatusUnauthorized {
		t.Fatalf("stale token: got %d, want 401", code)
	}
}

func TestOpenAPISpec(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	res, err := http.Get(ts.URL + "/api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/yaml") {
		t.Fatalf("content-type %q", ct)
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	spec := string(body)
	if !strings.HasPrefix(spec, "openapi: 3.1.0") {
		t.Fatalf("spec does not start with an openapi version: %q", spec[:min(40, len(spec))])
	}
	// Every route the server registers must be documented, and vice versa.
	for _, route := range []string{"/api/chat/hello:", "/api/chat:", "/api/action:", "/api/chat/bye:", "/api/chat/end:", "/api/openapi.yaml:"} {
		if !strings.Contains(spec, "\n  "+route) {
			t.Errorf("spec is missing path %s", route)
		}
	}
	for _, p := range []string{"/api/chat/hello", "/api/chat", "/api/action", "/api/chat/bye", "/api/chat/end"} {
		res, err := http.Get(ts.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("GET %s: %d, want 405", p, res.StatusCode)
		}
		if allow := res.Header.Get("Allow"); allow != http.MethodPost {
			t.Errorf("GET %s: Allow %q, want POST", p, allow)
		}
	}
	res, err = http.Get(ts.URL + "/api/nope")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound || !strings.HasPrefix(res.Header.Get("Content-Type"), "application/json") {
		t.Errorf("GET /api/nope: %d %s, want JSON 404", res.StatusCode, res.Header.Get("Content-Type"))
	}
}

func TestStaticClient(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	for _, p := range []string{"/", "/app.js", "/style.css", "/vue.global.prod.js"} {
		res, err := http.Get(ts.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Errorf("GET %s: %d", p, res.StatusCode)
		}
	}
}

func TestMentionsRoundTrip(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	alice, _ := hello(t, ts, "Alice")
	hello(t, ts, "bob")

	var resp chatResponse
	code := post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "@BOB are you there? cc @nobody.",
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 1 {
		t.Fatalf("post: code %d, msgs %+v", code, resp.Messages)
	}
	want := []string{"bob", "nobody"}
	if got := resp.Messages[0].Mentions; !equalStrings(got, want) {
		t.Fatalf("mentions in post response: %v, want %v", got, want)
	}

	// Reading back from the database preserves the mentions.
	post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
	}, &resp)
	if got := resp.Messages[0].Mentions; !equalStrings(got, want) {
		t.Fatalf("mentions after reload: %v, want %v", got, want)
	}

	// A message without mentions reports an empty list, not null.
	post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "plain",
		Since:          resp.Messages[0].ID,
	}, &resp)
	if resp.Messages[0].Mentions == nil || len(resp.Messages[0].Mentions) != 0 {
		t.Fatalf("plain message mentions: %#v", resp.Messages[0].Mentions)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestActions(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	alice, _ := hello(t, ts, "alice")
	hello(t, ts, "Bob")

	// A plain action, no recipient.
	var resp chatResponse
	code := post(t, ts.URL+"/api/action", actionRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "waves",
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 1 {
		t.Fatalf("action: code %d, msgs %+v", code, resp.Messages)
	}
	m := resp.Messages[0]
	if m.Kind != KindAction || m.Username != SystemUser || m.Actor != "alice" || m.Recipient != "" || m.Text != "alice waves" {
		t.Fatalf("plain action: %+v", m)
	}
	if len(m.Mentions) != 0 {
		t.Fatalf("plain action mentions: %v", m.Mentions)
	}

	// With a recipient: appended as a mention, canonical spelling, first in mentions.
	code = post(t, ts.URL+"/api/action", actionRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "hands a cup of tea to",
		Recipient:      "bob",
		Since:          m.ID,
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 1 {
		t.Fatalf("action with recipient: code %d, msgs %+v", code, resp.Messages)
	}
	m = resp.Messages[0]
	if m.Text != "alice hands a cup of tea to @Bob" || m.Recipient != "Bob" || !equalStrings(m.Mentions, []string{"Bob"}) {
		t.Fatalf("action with recipient: %+v", m)
	}

	// Recipient already mentioned in the text is not appended twice.
	code = post(t, ts.URL+"/api/action", actionRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "pokes @bob and @carol",
		Recipient:      "BOB",
		Since:          m.ID,
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 1 {
		t.Fatalf("action mentioning recipient: code %d", code)
	}
	m = resp.Messages[0]
	if m.Text != "alice pokes @bob and @carol" || m.Recipient != "Bob" || !equalStrings(m.Mentions, []string{"Bob", "carol"}) {
		t.Fatalf("action mentioning recipient: %+v", m)
	}

	// Actions interleave with chat and survive a reload from the database.
	post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "hello",
	}, &resp)
	if len(resp.Messages) != 4 {
		t.Fatalf("history length %d", len(resp.Messages))
	}
	if resp.Messages[1].Kind != KindAction || resp.Messages[1].Actor != "alice" || resp.Messages[1].Recipient != "Bob" {
		t.Fatalf("reloaded action: %+v", resp.Messages[1])
	}
	if resp.Messages[3].Kind != KindChat || resp.Messages[3].Actor != "" {
		t.Fatalf("reloaded chat: %+v", resp.Messages[3])
	}

	// Validation.
	var errResp map[string]string
	for name, req := range map[string]actionRequest{
		"empty text":    {sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token}, Text: "   "},
		"bad recipient": {sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token}, Text: "waves", Recipient: "not valid"},
	} {
		if code := post(t, ts.URL+"/api/action", req, &errResp); code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400", name, code)
		}
	}
	if code := post(t, ts.URL+"/api/action", actionRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: "wrong"}, Text: "waves",
	}, &errResp); code != http.StatusUnauthorized {
		t.Errorf("bad token: got %d, want 401", code)
	}
}

func TestSystemUsernameReserved(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	for _, name := range []string{"system", "System", "SYSTEM"} {
		if _, code := hello(t, ts, name); code != http.StatusBadRequest {
			t.Errorf("hello %q: got %d, want 400", name, code)
		}
	}
}

func TestEndChat(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	alice, _ := hello(t, ts, "alice")
	bob, _ := hello(t, ts, "bob")
	if alice.Room.Ended {
		t.Fatal("room should start open")
	}

	var resp chatResponse
	post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "last words",
	}, &resp)
	if resp.Room.Ended {
		t.Fatal("room reported ended before end")
	}
	last := resp.Messages[0].ID

	// Bob ends the chat with a reason.
	code := post(t, ts.URL+"/api/chat/end", endRequest{
		sessionRequest: sessionRequest{Username: bob.Username, Token: bob.Token},
		Reason:         "we're done here",
		Since:          last,
	}, &resp)
	if code != http.StatusOK {
		t.Fatalf("end: got %d", code)
	}
	if !resp.Room.Ended || resp.Room.EndedBy != "bob" || resp.Room.Reason != "we're done here" || resp.Room.EndedAt == nil {
		t.Fatalf("room after end: %+v", resp.Room)
	}
	if len(resp.Messages) != 1 || resp.Messages[0].Kind != KindEnd || resp.Messages[0].Actor != "bob" ||
		resp.Messages[0].Username != SystemUser || resp.Messages[0].Text != "bob ended the chat: we're done here" {
		t.Fatalf("end notice: %+v", resp.Messages)
	}

	// Further chat and actions are refused; polling still works.
	var errResp map[string]string
	if code := post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "too late",
	}, &errResp); code != http.StatusConflict {
		t.Errorf("chat after end: got %d, want 409", code)
	}
	if code := post(t, ts.URL+"/api/action", actionRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Text:           "waves",
	}, &errResp); code != http.StatusConflict {
		t.Errorf("action after end: got %d, want 409", code)
	}
	if code := post(t, ts.URL+"/api/chat/end", endRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
	}, &errResp); code != http.StatusConflict {
		t.Errorf("second end: got %d, want 409", code)
	}
	code = post(t, ts.URL+"/api/chat", chatRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
	}, &resp)
	if code != http.StatusOK || len(resp.Messages) != 2 || !resp.Room.Ended {
		t.Fatalf("poll after end: code %d, msgs %d, room %+v", code, len(resp.Messages), resp.Room)
	}

	// Newcomers can still join to read, and learn the room is over.
	carol, code := hello(t, ts, "carol")
	if code != http.StatusOK || !carol.Room.Ended || carol.Room.EndedBy != "bob" {
		t.Fatalf("hello after end: code %d, room %+v", code, carol.Room)
	}

	// Ending needs a valid session and a reason within limits.
	if code := post(t, ts.URL+"/api/chat/end", endRequest{
		sessionRequest: sessionRequest{Username: "alice", Token: "wrong"},
	}, &errResp); code != http.StatusUnauthorized {
		t.Errorf("end with bad token: got %d, want 401", code)
	}
}

func TestEndReasonTooLong(t *testing.T) {
	ts := newTestServer(t, time.Minute)
	alice, _ := hello(t, ts, "alice")
	var errResp map[string]string
	code := post(t, ts.URL+"/api/chat/end", endRequest{
		sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token},
		Reason:         strings.Repeat("x", maxReasonRunes+1),
	}, &errResp)
	if code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", code)
	}
	var resp chatResponse
	post(t, ts.URL+"/api/chat", chatRequest{sessionRequest: sessionRequest{Username: alice.Username, Token: alice.Token}}, &resp)
	if resp.Room.Ended {
		t.Fatal("room ended despite rejected request")
	}
}
