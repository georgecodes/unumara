package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"unumara/internal/assets"
	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/room"
	"unumara/internal/store"
)

type harness struct {
	t      *testing.T
	svc    *room.Service
	api    *Server
	server *httptest.Server
	client *http.Client
	token  string
}

func newHarness(t *testing.T) *harness { return newHarnessWith(t, nil) }

// newHarnessWith lets a test add to the server's options — a supervisor, say
// — once the room service exists to build them from.
func newHarnessWith(t *testing.T, configure func(*room.Service, *Options)) *harness {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc, err := room.New(st, chat.Identity{NodeID: "node1", Name: "studio"}, time.Minute, quiet)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Spec: assets.Spec(), Web: assets.Web(), Log: quiet}
	if configure != nil {
		configure(svc, &opts)
	}
	api := New(svc, opts)
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)

	return &harness{t: t, svc: svc, api: api, server: srv, client: srv.Client()}
}

// do issues a request, attaching the session token when one has been claimed.
func (h *harness) do(method, path string, body any) (*http.Response, []byte) {
	h.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			h.t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		h.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		h.t.Fatal(err)
	}
	return resp, data
}

// expect asserts the status and unmarshals the body into out, if given.
func (h *harness) expect(method, path string, body any, status int, out any) []byte {
	h.t.Helper()
	resp, data := h.do(method, path, body)
	if resp.StatusCode != status {
		h.t.Fatalf("%s %s: status %d, want %d: %s", method, path, resp.StatusCode, status, data)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			h.t.Fatalf("%s %s: decode %s: %v", method, path, data, err)
		}
	}
	return data
}

func (h *harness) join(name string) {
	h.t.Helper()
	var res sessionResponse
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": name}, http.StatusOK, &res)
	h.token = res.Token
}

// room creates a room and returns it.
func (h *harness) room(name string) chat.Room {
	h.t.Helper()
	var rm chat.Room
	h.expect(http.MethodPost, "/api/rooms", map[string]string{"name": name}, http.StatusCreated, &rm)
	return rm
}

func TestSessionLifecycle(t *testing.T) {
	h := newHarness(t)

	var res sessionResponse
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusOK, &res)
	if res.Token == "" || res.Name != "alice" {
		t.Fatalf("session = %+v", res)
	}
	if res.Node.NodeID != "node1" || res.Node.Name != "studio" {
		t.Errorf("node = %+v, want this node's identity", res.Node)
	}

	// A second claim on the same name is refused while the first is active.
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "ALICE"}, http.StatusConflict, nil)

	// Closing releases it at once.
	h.token = res.Token
	h.expect(http.MethodDelete, "/api/session", nil, http.StatusNoContent, nil)
	h.token = ""
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusOK, nil)
}

// A reload asks for the same name again while the old session is still live.
// That is the holder coming back, and the token in hand proves it.
func TestSessionResumesForItsHolder(t *testing.T) {
	h := newHarness(t)

	var first sessionResponse
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusOK, &first)
	h.token = first.Token
	h.room("lounge")

	var again sessionResponse
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusOK, &again)
	if again.Token != first.Token || again.Name != "alice" {
		t.Errorf("resumed session = %+v, want the live one handed back", again)
	}
	// The name is compared the way the claim is: case does not make a stranger.
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "ALICE"}, http.StatusOK, &again)
	if again.Token != first.Token {
		t.Errorf("token = %q after a differently-cased resume, want %q", again.Token, first.Token)
	}
	if len(again.Rooms) == 0 {
		t.Error("a resumed session should list the rooms like a fresh one")
	}

	// A token for one name says nothing about another: it neither borrows a
	// name somebody else holds nor is mistaken for that holder.
	h.token = ""
	h.join("bob")
	bob := h.token
	h.token = first.Token
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "bob"}, http.StatusConflict, nil)
	h.token = bob
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusConflict, nil)

	// A stale or made-up token is simply absent: the claim is judged on the
	// name alone, as it would be with no token at all.
	h.token = "not-a-token"
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusConflict, nil)
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "carol"}, http.StatusOK, nil)
}

func TestSessionResumeKeepsTheOldTokenAlive(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "alice"}, http.StatusOK, nil)
	// Writes with the token in hand still work after the resume.
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)
}

func TestSessionRejectsBadNames(t *testing.T) {
	h := newHarness(t)
	for _, name := range []string{"", "   ", "not a name", "system", "SYSTEM", strings.Repeat("x", 33)} {
		resp, data := h.do(http.MethodPost, "/api/session", map[string]string{"name": name})
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("name %q: status %d, want 400: %s", name, resp.StatusCode, data)
		}
	}
}

func TestUnknownFieldsAreRejected(t *testing.T) {
	h := newHarness(t)
	resp, _ := h.do(http.MethodPost, "/api/session", map[string]string{"name": "alice", "nonsense": "x"})
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status %d, want 400 for an unknown field", resp.StatusCode)
	}
}

func TestWritesRequireASession(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{http.MethodPost, "/api/rooms", map[string]string{"name": "other"}},
		{http.MethodPost, "/api/rooms/" + rm.ID + "/messages", map[string]string{"text": "hi"}},
		{http.MethodPost, "/api/rooms/" + rm.ID + "/actions", map[string]string{"text": "waves"}},
		{http.MethodPost, "/api/rooms/" + rm.ID + "/join", nil},
		{http.MethodPost, "/api/rooms/" + rm.ID + "/leave", nil},
		{http.MethodPatch, "/api/rooms/" + rm.ID, map[string]string{"state": "closed"}},
		{http.MethodPost, "/api/nodes/node1/models/load", map[string]string{"model": "m"}},
		{http.MethodPost, "/api/nodes/node1/models/unload", map[string]string{"model": "m"}},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			saved := h.token
			h.token = ""
			resp, _ := h.do(tc.method, tc.path, tc.body)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("without a token: status %d, want 401", resp.StatusCode)
			}
			h.token = "not-a-real-token"
			resp, _ = h.do(tc.method, tc.path, tc.body)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("with a bogus token: status %d, want 401", resp.StatusCode)
			}
			h.token = saved
		})
	}
}

func TestReadsDoNotRequireASession(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.token = ""

	for _, path := range []string{
		"/api/rooms", "/api/cluster", "/api/openapi.yaml",
		"/api/rooms/" + rm.ID, "/api/rooms/" + rm.ID + "/messages",
	} {
		resp, data := h.do(http.MethodGet, path, nil)
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: status %d, want 200: %s", path, resp.StatusCode, data)
		}
	}
}

func TestRoomCreateListAndSnapshot(t *testing.T) {
	h := newHarness(t)
	h.join("alice")

	rm := h.room("lounge")
	if rm.Name != "lounge" || rm.State != chat.RoomOpen || rm.ID == "" {
		t.Fatalf("room = %+v", rm)
	}
	h.expect(http.MethodPost, "/api/rooms", map[string]string{"name": "lounge"}, http.StatusConflict, nil)
	h.expect(http.MethodPost, "/api/rooms", map[string]string{"name": "not a name"}, http.StatusBadRequest, nil)

	var list struct{ Rooms []chat.Room }
	h.expect(http.MethodGet, "/api/rooms", nil, http.StatusOK, &list)
	if len(list.Rooms) != 1 || list.Rooms[0].ID != rm.ID {
		t.Errorf("rooms = %+v", list.Rooms)
	}

	var snap room.Snapshot
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	if snap.Room.ID != rm.ID {
		t.Errorf("snapshot room = %+v", snap.Room)
	}
	h.expect(http.MethodGet, "/api/rooms/nope", nil, http.StatusNotFound, nil)
}

func TestPostAndReadMessages(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)

	var m chat.Message
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "hello room"}, http.StatusCreated, &m)
	if m.Text != "hello room" || m.Author != "alice" || m.AuthorKind != chat.AuthorHuman {
		t.Fatalf("message = %+v", m)
	}
	if m.Node != "node1" || m.Seq == 0 {
		t.Errorf("message identity = %s/%d", m.Node, m.Seq)
	}

	var page struct {
		Messages []chat.Message `json:"messages"`
		Cursor   string         `json:"cursor"`
		More     bool           `json:"more"`
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &page)
	if len(page.Messages) == 0 {
		t.Fatal("no messages returned")
	}
	if page.More {
		t.Error("a short log should not report more pages")
	}
	if page.Cursor != page.Messages[len(page.Messages)-1].Cursor() {
		t.Errorf("cursor = %q, want the last message's", page.Cursor)
	}

	// Resuming from the cursor yields nothing, then just the next message.
	var empty struct {
		Messages []chat.Message `json:"messages"`
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?after="+page.Cursor, nil, http.StatusOK, &empty)
	if len(empty.Messages) != 0 {
		t.Fatalf("resuming returned %d messages, want 0", len(empty.Messages))
	}
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "and another"}, http.StatusCreated, nil)
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?after="+page.Cursor, nil, http.StatusOK, &empty)
	if len(empty.Messages) != 1 || empty.Messages[0].Text != "and another" {
		t.Errorf("resuming returned %+v, want just the new message", empty.Messages)
	}

	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?after=garbage", nil, http.StatusBadRequest, nil)
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?before=garbage", nil, http.StatusBadRequest, nil)
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?after="+page.Cursor+"&before="+page.Cursor,
		nil, http.StatusBadRequest, nil)
}

// Opening a room returns its newest page, and `before` walks back from there.
// This is the whole of what a client needs to open a long room cheaply and
// scroll up into its history.
func TestRoomOpensOnTheNewestPageAndScrollsBack(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)
	for i := range 12 {
		h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
			map[string]string{"text": fmt.Sprintf("line %02d", i)}, http.StatusCreated, nil)
	}

	var snap room.Snapshot
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"?limit=5", nil, http.StatusOK, &snap)
	if len(snap.Messages) != 5 || snap.Messages[4].Text != "line 11" || snap.Messages[0].Text != "line 07" {
		t.Fatalf("newest page = %v", texts(snap.Messages))
	}
	if !snap.More {
		t.Error("a room longer than the page must report more")
	}
	if snap.Oldest != snap.Messages[0].Cursor() || snap.Cursor != snap.Messages[4].Cursor() {
		t.Errorf("cursors oldest=%q cursor=%q, want the page's ends", snap.Oldest, snap.Cursor)
	}
	// The stream resumes from the room's end: nothing already in the page is
	// replayed, and the first frame is the presence list.
	body, done := h.openStream(fmt.Sprintf("/api/rooms/%s/events?after=%d", rm.ID, snap.Arrived), nil)
	frames := readFrames(t, body, 1)
	done()
	if len(frames) != 1 || frames[0].event != "presence" {
		t.Errorf("resuming from the snapshot's arrival replayed %+v, want only presence", frames)
	}

	type pageResp struct {
		Messages []chat.Message `json:"messages"`
		Cursor   string         `json:"cursor"`
		Oldest   string         `json:"oldest"`
		More     bool           `json:"more"`
	}
	var older pageResp
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?limit=5&before="+snap.Oldest, nil, http.StatusOK, &older)
	if len(older.Messages) != 5 || older.Messages[0].Text != "line 02" || older.Messages[4].Text != "line 06" {
		t.Fatalf("page before %q = %v", snap.Oldest, texts(older.Messages))
	}
	if !older.More || older.Oldest != older.Messages[0].Cursor() {
		t.Errorf("more=%v oldest=%q", older.More, older.Oldest)
	}
	var first pageResp
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?limit=5&before="+older.Oldest, nil, http.StatusOK, &first)
	// Two lines and the join notice remain.
	if len(first.Messages) != 3 || first.Messages[1].Text != "line 00" || first.Messages[2].Text != "line 01" {
		t.Fatalf("final page = %v", texts(first.Messages))
	}
	if first.More {
		t.Error("the page that reached the start of the log must not report more")
	}
	// Past the start, an empty page hands the cursor back unchanged.
	var none pageResp
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages?before="+first.Oldest, nil, http.StatusOK, &none)
	if len(none.Messages) != 0 || none.Oldest != first.Oldest || none.More {
		t.Errorf("before the first message: %+v", none)
	}

	// Joining is the same read, so entering a long room is just as cheap.
	var joined room.Snapshot
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join?limit=5", nil, http.StatusOK, &joined)
	if len(joined.Messages) != 5 || joined.Messages[4].Text != "line 11" {
		t.Errorf("join page = %v", texts(joined.Messages))
	}
	// And a snapshot before a cursor, for a client that wants the room's
	// metadata with its older page.
	var back room.Snapshot
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"?limit=5&before="+snap.Oldest, nil, http.StatusOK, &back)
	if len(back.Messages) != 5 || back.Messages[4].Text != "line 06" {
		t.Errorf("snapshot before = %v", texts(back.Messages))
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"?after="+snap.Oldest+"&before="+snap.Oldest, nil, http.StatusBadRequest, nil)
}

func texts(msgs []chat.Message) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.Text)
	}
	return out
}

func TestPostRejectsEmptyAndOverlong(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "  "}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": strings.Repeat("x", chat.MaxTextRunes+1)}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/rooms/nope/messages",
		map[string]string{"text": "hi"}, http.StatusNotFound, nil)
}

func TestActionsAndMentions(t *testing.T) {
	h := newHarness(t)
	h.join("marina")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)

	// A second participant, so a mention has someone to resolve to.
	second := newSession(t, h, "george")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)
	_ = second

	var m chat.Message
	h.token = second
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/actions",
		map[string]string{"text": "waves", "recipient": "MARINA"}, http.StatusCreated, &m)
	if m.Text != "george waves @marina" {
		t.Errorf("notice = %q", m.Text)
	}
	if m.Kind != chat.KindAction || m.Recipient != "marina" {
		t.Errorf("kind/recipient = %q/%q", m.Kind, m.Recipient)
	}
	if len(m.Mentions) != 1 || m.Mentions[0] != "marina" {
		t.Errorf("mentions = %v", m.Mentions)
	}

	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/actions",
		map[string]string{"text": "  "}, http.StatusBadRequest, nil)
}

// newSession claims another name and returns its token, leaving h.token set to
// the new one.
func newSession(t *testing.T, h *harness, name string) string {
	t.Helper()
	saved := h.token
	h.token = ""
	var res sessionResponse
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": name}, http.StatusOK, &res)
	h.token = saved
	return res.Token
}

func TestRoomStateChangesAreAnnouncedAndReversible(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	var closed chat.Room
	h.expect(http.MethodPatch, "/api/rooms/"+rm.ID,
		map[string]string{"state": "closed"}, http.StatusOK, &closed)
	if closed.State != chat.RoomClosed {
		t.Fatalf("state = %q", closed.State)
	}

	// Posting is refused, reading is not.
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "anyone?"}, http.StatusConflict, nil)
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, nil)

	// The closure is explained in the room, naming who did it.
	var page struct {
		Messages []chat.Message `json:"messages"`
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &page)
	last := page.Messages[len(page.Messages)-1]
	if last.Kind != chat.KindNotice || last.Text != "alice closed the room" {
		t.Errorf("last entry = %q (%s)", last.Text, last.Kind)
	}

	// And it can be undone — the whole point of replacing the old switch.
	h.expect(http.MethodPatch, "/api/rooms/"+rm.ID,
		map[string]string{"state": "open"}, http.StatusOK, nil)
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "back"}, http.StatusCreated, nil)

	h.expect(http.MethodPatch, "/api/rooms/"+rm.ID,
		map[string]string{"state": "nonsense"}, http.StatusBadRequest, nil)
}

func TestJoinAndLeave(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	var snap room.Snapshot
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, &snap)
	if len(snap.Participants) != 1 || snap.Participants[0].Name != "alice" {
		t.Fatalf("participants = %+v", snap.Participants)
	}
	if snap.Participants[0].Node != "node1" {
		t.Errorf("participant node = %q", snap.Participants[0].Node)
	}

	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/leave", nil, http.StatusNoContent, nil)
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	if len(snap.Participants) != 0 {
		t.Errorf("still present after leaving: %+v", snap.Participants)
	}
}

func TestClusterView(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.svc.Store().UpsertNode(ctx, chat.Node{
		ID: "node1", Name: "studio", LastSeen: time.Now(), Updated: h.svc.Clock().Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Store().UpsertNode(ctx, chat.Node{
		ID: "node2", Name: "barn", Models: []string{"qwen3.5:4b"},
		LastSeen: time.Now(), Updated: h.svc.Clock().Now(),
	}); err != nil {
		t.Fatal(err)
	}

	var res clusterResponse
	h.expect(http.MethodGet, "/api/cluster", nil, http.StatusOK, &res)
	if res.Node.NodeID != "node1" {
		t.Errorf("self = %+v", res.Node)
	}
	if len(res.Nodes) != 2 {
		t.Fatalf("nodes = %+v", res.Nodes)
	}
	var sawSelf bool
	for _, n := range res.Nodes {
		if n.ID == "node1" && n.Self {
			sawSelf = true
		}
		if n.ID == "node2" && n.Self {
			t.Error("another node is flagged as self")
		}
	}
	if !sawSelf {
		t.Error("this node's own record is not flagged")
	}
}

func TestMethodNotAllowedAndNotFound(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	resp, _ := h.do(http.MethodGet, "/api/session", nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/session: status %d, want 405", resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); !strings.Contains(allow, "POST") {
		t.Errorf("Allow = %q, want it to name POST", allow)
	}
	resp, _ = h.do(http.MethodDelete, "/api/rooms/"+rm.ID+"/messages", nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("DELETE on a room endpoint: status %d, want 405", resp.StatusCode)
	}
	resp, _ = h.do(http.MethodGet, "/api/nonsense", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown endpoint: status %d, want 404", resp.StatusCode)
	}
}

func TestSpecAndWebClientAreServed(t *testing.T) {
	h := newHarness(t)

	resp, data := h.do(http.MethodGet, "/api/openapi.yaml", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("spec status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/yaml") {
		t.Errorf("spec content type = %q", ct)
	}
	if !bytes.Contains(data, []byte("openapi: 3.1.0")) {
		t.Error("spec does not look like an OpenAPI document")
	}

	for _, path := range []string{"/", "/app.js", "/log.js", "/stream.js", "/api.js", "/style.css"} {
		resp, body := h.do(http.MethodGet, path, nil)
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: status %d", path, resp.StatusCode)
		}
		if len(body) == 0 {
			t.Errorf("GET %s: empty", path)
		}
	}
}

// --- event stream -----------------------------------------------------------

type frame struct {
	id, event, data string
}

// readFrames reads SSE frames until n have arrived or the deadline passes.
func readFrames(t *testing.T, body io.Reader, n int) []frame {
	t.Helper()
	var frames []frame
	var cur frame
	scanner := bufio.NewScanner(body)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "":
			if cur.event != "" {
				frames = append(frames, cur)
				if len(frames) >= n {
					return frames
				}
			}
			cur = frame{}
		case strings.HasPrefix(line, "id: "):
			cur.id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			cur.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cur.data = strings.TrimPrefix(line, "data: ")
		}
	}
	return frames
}

// openStream starts an event stream and returns its body plus a cancel.
func (h *harness) openStream(path string, header http.Header) (io.ReadCloser, func()) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.server.URL+path, nil)
	if err != nil {
		cancel()
		h.t.Fatal(err)
	}
	for k, vs := range header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	resp, err := h.client.Do(req)
	if err != nil {
		cancel()
		h.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		cancel()
		h.t.Fatalf("stream status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		resp.Body.Close()
		cancel()
		h.t.Fatalf("stream content type = %q", ct)
	}
	return resp.Body, func() { resp.Body.Close(); cancel() }
}

func TestEventStreamReplaysThenGoesLive(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "before the stream"}, http.StatusCreated, nil)

	body, done := h.openStream("/api/rooms/"+rm.ID+"/events", nil)
	defer done()

	// The backfill carries the join notice and the earlier message, then a
	// presence snapshot, so one connection renders the room from cold.
	frames := readFrames(t, body, 3)
	if len(frames) < 3 {
		t.Fatalf("got %d frames, want at least 3: %+v", len(frames), frames)
	}
	var sawMessage, sawPresence bool
	for _, f := range frames {
		switch f.event {
		case "message":
			sawMessage = true
			if f.id == "" {
				t.Error("a message frame carries no id, so a reconnect could not resume")
			}
			if strings.Contains(f.data, "before the stream") && !strings.Contains(f.data, `"kind":"message"`) {
				t.Errorf("message frame shape: %s", f.data)
			}
		case "presence":
			sawPresence = true
			if !strings.Contains(f.data, "alice") {
				t.Errorf("presence frame omits the participant: %s", f.data)
			}
		}
	}
	if !sawMessage || !sawPresence {
		t.Fatalf("backfill lacked a message or presence frame: %+v", frames)
	}

	// Something posted now arrives live on the same connection.
	go func() {
		time.Sleep(50 * time.Millisecond)
		h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
			map[string]string{"text": "live one"}, http.StatusCreated, nil)
	}()
	live := readFrames(t, body, 1)
	if len(live) == 0 || !strings.Contains(live[0].data, "live one") {
		t.Fatalf("live frame = %+v", live)
	}
}

// A draft goes out on the stream like any event, but without an id: it is not
// a position in the log, so a reconnecting browser must not resume from it.
func TestEventStreamCarriesDraftsWithoutAnID(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	body, done := h.openStream("/api/rooms/"+rm.ID+"/events", nil)
	defer done()
	readFrames(t, body, 1) // the presence snapshot

	go func() {
		time.Sleep(50 * time.Millisecond)
		h.svc.PublishDraft(chat.Draft{Room: rm.ID, AgentID: "agent1", Author: "marina", Text: "Well,"})
	}()
	frames := readFrames(t, body, 1)
	if len(frames) != 1 || frames[0].event != "draft" {
		t.Fatalf("frames = %+v, want one draft", frames)
	}
	if frames[0].id != "" {
		t.Errorf("draft frame carries id %q; a browser would resume from it", frames[0].id)
	}
	var ev struct {
		Kind  string     `json:"kind"`
		Draft chat.Draft `json:"draft"`
	}
	if err := json.Unmarshal([]byte(frames[0].data), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Kind != "draft" || ev.Draft.Text != "Well," || ev.Draft.AgentID != "agent1" || ev.Draft.Author != "marina" {
		t.Errorf("draft event = %s", frames[0].data)
	}

	// The transcript is unchanged by it.
	var snap struct {
		Messages []chat.Message `json:"messages"`
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	for _, m := range snap.Messages {
		if m.Text == "Well," {
			t.Error("the draft is in the transcript")
		}
	}
}

func TestEventStreamResumesFromLastEventID(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "one"}, http.StatusCreated, nil)
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "two"}, http.StatusCreated, nil)

	// Read the stream once to learn the id the browser would replay.
	body, done := h.openStream("/api/rooms/"+rm.ID+"/events", nil)
	first := readFrames(t, body, 1)
	done()
	if len(first) == 0 || first[0].id == "" {
		t.Fatalf("no resumable frame: %+v", first)
	}

	// Resuming from it must not replay it, but must deliver what followed.
	header := http.Header{"Last-Event-ID": []string{first[0].id}}
	body, done = h.openStream("/api/rooms/"+rm.ID+"/events", header)
	defer done()

	frames := readFrames(t, body, 2)
	for _, f := range frames {
		if f.event == "message" && f.data == first[0].data {
			t.Errorf("resuming replayed an already-seen message: %s", f.data)
		}
	}
	var sawTwo bool
	for _, f := range frames {
		if f.event == "message" && strings.Contains(f.data, `"text":"two"`) {
			sawTwo = true
		}
	}
	if !sawTwo {
		t.Errorf("resuming did not deliver the unseen message: %+v", frames)
	}
}

// The reason the stream resumes by arrival rather than by stamp: a message
// replicated from a node that was briefly unreachable has an older stamp than
// messages already delivered, and must still reach a resuming reader.
func TestEventStreamDeliversLateMessageAfterResume(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "ours"}, http.StatusCreated, nil)

	// Read up to the current end of the stream.
	body, done := h.openStream("/api/rooms/"+rm.ID+"/events", nil)
	seen := readFrames(t, body, 2)
	done()
	var resumeFrom string
	for _, f := range seen {
		if f.id != "" {
			resumeFrom = f.id
		}
	}
	if resumeFrom == "" {
		t.Fatal("no id to resume from")
	}

	// A peer reappears with a message stamped well before anything we hold.
	late := chat.Message{
		Node: "node2", Seq: 1, Room: rm.ID,
		Stamp: hlc.Stamp{Wall: time.Now().Add(-time.Hour).UnixMilli(), Node: "node2"},
		Kind:  chat.KindChat, Author: "bob", AuthorKind: chat.AuthorHuman,
		Text: "sent before the netsplit healed", Mentions: []string{},
	}
	if _, err := h.svc.ApplyRemote(context.Background(), late, "node2"); err != nil {
		t.Fatal(err)
	}

	body, done = h.openStream(
		"/api/rooms/"+rm.ID+"/events?after="+resumeFrom, nil)
	defer done()
	frames := readFrames(t, body, 1)

	var delivered bool
	for _, f := range frames {
		if strings.Contains(f.data, "sent before the netsplit healed") {
			delivered = true
		}
	}
	if !delivered {
		t.Fatalf("a late message was skipped by a resuming reader: %+v", frames)
	}

	// And it sits in its proper place in the transcript, not at the end.
	var page struct {
		Messages []chat.Message `json:"messages"`
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &page)
	if page.Messages[0].Text != "sent before the netsplit healed" {
		t.Errorf("transcript starts with %q, want the late message sorted first by stamp",
			page.Messages[0].Text)
	}
}

func TestEventStreamQueryCursorAndBadCursor(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "one"}, http.StatusCreated, nil)

	// A position past everything held delivers no backfill.
	body, done := h.openStream(
		fmt.Sprintf("/api/rooms/%s/events?after=%d", rm.ID, 9999), nil)
	frames := readFrames(t, body, 1)
	done()
	for _, f := range frames {
		if f.event == "message" {
			t.Errorf("after= past the end replayed a message: %s", f.data)
		}
	}

	for _, bad := range []string{"garbage", "-1", "1.0.abc"} {
		resp, _ := h.do(http.MethodGet, "/api/rooms/"+rm.ID+"/events?after="+bad, nil)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("after=%q: status %d, want 400", bad, resp.StatusCode)
		}
	}
	resp, _ := h.do(http.MethodGet, "/api/rooms/nope/events", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("stream for a missing room: status %d, want 404", resp.StatusCode)
	}
}

// --- agents -----------------------------------------------------------------

func TestAgentEndpointsCreateListPatchDelete(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")

	var created chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "marina", "model": "qwen3.5:4b",
		"persona": "A grumpy lighthouse keeper.",
	}, http.StatusCreated, &created)
	if created.ID == "" || created.Name != "marina" || created.Model != "qwen3.5:4b" {
		t.Fatalf("created = %+v", created)
	}
	if created.Home != "node1" {
		t.Errorf("home = %q, want this node by default", created.Home)
	}
	if !created.Enabled || created.Mode != chat.ModePassive {
		t.Errorf("defaults = enabled %v mode %q", created.Enabled, created.Mode)
	}
	if created.Params.History == 0 {
		t.Error("params were not defaulted")
	}

	// Listing. Without a supervisor this node cannot report live state, and
	// says so rather than inventing one.
	var list struct {
		Agents []chat.AgentStatus `json:"agents"`
	}
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	if len(list.Agents) != 1 || list.Agents[0].Agent.ID != created.ID {
		t.Fatalf("agents = %+v", list.Agents)
	}

	// Patching one field leaves the rest alone.
	var patched chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"mode": "assertive"}, http.StatusOK, &patched)
	if patched.Mode != chat.ModeAssertive {
		t.Errorf("mode = %q", patched.Mode)
	}
	if patched.Name != "marina" || patched.Model != "qwen3.5:4b" ||
		patched.Persona != "A grumpy lighthouse keeper." {
		t.Errorf("patching mode changed something else: %+v", patched)
	}
	if !patched.Updated.Time().After(created.Updated.Time().Add(-time.Second)) {
		t.Error("the record's stamp did not advance")
	}

	// Deleting hides it but keeps the tombstone, so a peer cannot resurrect it.
	h.expect(http.MethodDelete, "/api/agents/"+created.ID, nil, http.StatusNoContent, nil)
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	if len(list.Agents) != 0 {
		t.Errorf("a deleted agent is still listed: %+v", list.Agents)
	}
	// Further writes to it are gone, not merely missing.
	h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"mode": "passive"}, http.StatusGone, nil)
	// Deleting twice is not an error.
	h.expect(http.MethodDelete, "/api/agents/"+created.ID, nil, http.StatusNoContent, nil)
}

func TestAgentCreateValidates(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")

	for _, tc := range []struct {
		name string
		body map[string]any
		want int
	}{
		{"no model", map[string]any{"room": rm.ID, "name": "marina"}, http.StatusBadRequest},
		{"no name", map[string]any{"room": rm.ID, "model": "m"}, http.StatusBadRequest},
		{"bad name", map[string]any{"room": rm.ID, "name": "not a name", "model": "m"}, http.StatusBadRequest},
		{"reserved name", map[string]any{"room": rm.ID, "name": "system", "model": "m"}, http.StatusBadRequest},
		{"unknown room", map[string]any{"room": "nope", "name": "marina", "model": "m"}, http.StatusNotFound},
		{"bad mode", map[string]any{"room": rm.ID, "name": "marina", "model": "m", "mode": "sulky"}, http.StatusBadRequest},
		{"silly temperature", map[string]any{"room": rm.ID, "name": "marina", "model": "m",
			"params": map[string]any{"temperature": 9, "history": 10, "silence_seconds": 10}}, http.StatusBadRequest},
		{"silly history", map[string]any{"room": rm.ID, "name": "marina", "model": "m",
			"params": map[string]any{"temperature": 0.5, "history": 0, "silence_seconds": 10}}, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, data := h.do(http.MethodPost, "/api/agents", tc.body)
			if resp.StatusCode != tc.want {
				t.Errorf("status %d, want %d: %s", resp.StatusCode, tc.want, data)
			}
		})
	}
}

// An agent shares the room with people, so it shares their namespace: two
// participants called "marina" could not be told apart in a mention.
func TestAgentNameClashesWithAgentsAndPeople(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")

	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "marina", "model": "m",
	}, http.StatusCreated, nil)
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "MARINA", "model": "m",
	}, http.StatusConflict, nil)

	// And it cannot take the name of somebody with an active session.
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "george", "model": "m",
	}, http.StatusConflict, nil)

	// Renaming an agent to the name it already has is not a clash with
	// itself, which is easy to get wrong when checking availability.
	var list struct {
		Agents []chat.AgentStatus `json:"agents"`
	}
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	var same chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+list.Agents[0].Agent.ID,
		map[string]any{"name": "marina"}, http.StatusOK, &same)
	if same.Name != "marina" {
		t.Errorf("renaming an agent to its own name failed: %+v", same)
	}
}

func TestAgentWritesRequireASession(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")
	var created chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "marina", "model": "m",
	}, http.StatusCreated, &created)

	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{http.MethodPost, "/api/agents", map[string]any{"room": rm.ID, "name": "ada", "model": "m"}},
		{http.MethodPatch, "/api/agents/" + created.ID, map[string]any{"mode": "assertive"}},
		{http.MethodDelete, "/api/agents/" + created.ID, nil},
	} {
		saved := h.token
		h.token = ""
		resp, _ := h.do(tc.method, tc.path, tc.body)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s %s without a token: status %d, want 401", tc.method, tc.path, resp.StatusCode)
		}
		h.token = saved
	}
	// Reading is open, as everywhere else.
	h.token = ""
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, nil)
}

func TestAgentNotFound(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	h.expect(http.MethodPatch, "/api/agents/nope", map[string]any{"mode": "passive"}, http.StatusNotFound, nil)
	h.expect(http.MethodDelete, "/api/agents/nope", nil, http.StatusNotFound, nil)
}

// A change for a machine this node cannot reach must be refused, not accepted
// and lost. On a standalone node every other node is unreachable.
func TestAgentWriteForAnotherNodeFailsWithoutALink(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")

	resp, data := h.do(http.MethodPost, "/api/agents", map[string]any{
		"home": "some-other-node", "room": rm.ID, "name": "marina", "model": "m",
	})
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503: %s", resp.StatusCode, data)
	}
	if !bytes.Contains(data, []byte("not reachable")) {
		t.Errorf("error does not explain the problem: %s", data)
	}
	// And nothing was written locally.
	var list struct {
		Agents []chat.AgentStatus `json:"agents"`
	}
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	if len(list.Agents) != 0 {
		t.Errorf("a refused write left a record behind: %+v", list.Agents)
	}
}

func TestAgentMethodNotAllowed(t *testing.T) {
	h := newHarness(t)
	resp, _ := h.do(http.MethodPut, "/api/agents", nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("PUT /api/agents: status %d, want 405", resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); !strings.Contains(allow, "POST") {
		t.Errorf("Allow = %q", allow)
	}
	resp, _ = h.do(http.MethodPut, "/api/agents/anything", nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("PUT /api/agents/{id}: status %d, want 405", resp.StatusCode)
	}
}

// An agent in a room shows up as a participant like anyone else, flagged so a
// client can style it differently.
func TestAgentAppearsAsAParticipant(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")
	var created chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "marina", "model": "m",
	}, http.StatusCreated, &created)

	// No supervisor here, so put it in the room the way a runner would.
	if err := h.svc.Join(context.Background(), rm.ID, room.Author{
		Name: created.Name, Kind: chat.AuthorAgent, AgentID: created.ID,
	}); err != nil {
		t.Fatal(err)
	}

	var snap room.Snapshot
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	var found bool
	for _, p := range snap.Participants {
		if p.Name == "marina" {
			found = true
			if p.Kind != chat.AuthorAgent {
				t.Errorf("kind = %q, want agent", p.Kind)
			}
			if p.AgentID != created.ID {
				t.Errorf("agent_id = %q, want %q", p.AgentID, created.ID)
			}
		}
	}
	if !found {
		t.Errorf("the agent is not listed as present: %+v", snap.Participants)
	}
}

func TestClusterSaysWhetherItHostsAgents(t *testing.T) {
	h := newHarness(t)
	var res clusterResponse
	h.expect(http.MethodGet, "/api/cluster", nil, http.StatusOK, &res)
	// This harness has no supervisor, so it must not claim it can host.
	if res.HostsAgents {
		t.Error("a node with no supervisor reports that it hosts agents")
	}
}

// Observing a room leaves no trace: no session is needed, no presence is
// recorded, and nothing is announced. The agents' prompt is built from the
// participant list, so this is what keeps an observer invisible to them.
func TestObservingARoomRegistersNothing(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "anyone there?"}, http.StatusCreated, nil)

	// An observer with no session at all.
	saved := h.token
	h.token = ""
	t.Cleanup(func() { h.token = saved })

	var snap room.Snapshot
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	if len(snap.Messages) == 0 {
		t.Fatal("an observer could not read the transcript")
	}

	// Reading the live stream is equally unauthenticated and equally silent.
	body, done := h.openStream("/api/rooms/"+rm.ID+"/events", nil)
	frames := readFrames(t, body, 2)
	if len(frames) == 0 {
		t.Fatal("an observer received no events")
	}
	var sawMessage bool
	for _, f := range frames {
		if f.event == "message" && strings.Contains(f.data, "anyone there?") {
			sawMessage = true
		}
	}
	if !sawMessage {
		t.Error("an observer did not receive the room's messages")
	}

	// Nobody new is present, and nothing was announced, while the stream is
	// still open.
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	if len(snap.Participants) != 1 || snap.Participants[0].Name != "george" {
		t.Errorf("observing added a participant: %+v", snap.Participants)
	}
	notices := 0
	for _, m := range snap.Messages {
		if m.Kind == chat.KindNotice {
			notices++
		}
	}
	if notices != 1 { // george joining, and nothing else
		t.Errorf("%d notices in the room, want only george's arrival", notices)
	}
	done()
}

// The peer protocol has its own listener, with its own mutually authenticated
// TLS. It must not also be reachable on the listener that serves the browser,
// or the cluster key would still travel in the clear on a port that is open to
// anything that can load the page.
func TestClientListenerDoesNotServeThePeerProtocol(t *testing.T) {
	h := newHarness(t)
	for _, path := range []string{
		"/peer/hello", "/peer/sync", "/peer/push", "/peer/events", "/peer/agents",
	} {
		resp, _ := h.do(http.MethodPost, path, map[string]string{})
		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusForbidden {
			t.Errorf("POST %s: status %d — the peer protocol is reachable here", path, resp.StatusCode)
		}
	}
}

// An agent is moved between rooms by patching its room, like any other edit.
func TestAgentCanBeMovedBetweenRooms(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	lounge := h.room("lounge")
	study := h.room("study")

	var created chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": lounge.ID, "name": "marina", "model": "qwen3.5:4b",
	}, http.StatusCreated, &created)

	var moved chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"room": study.ID}, http.StatusOK, &moved)
	if moved.Room != study.ID {
		t.Errorf("room = %q, want %q", moved.Room, study.ID)
	}
	if moved.Name != "marina" || moved.Model != "qwen3.5:4b" || !moved.Enabled {
		t.Errorf("moving changed something else: %+v", moved)
	}

	var list struct {
		Agents []chat.AgentStatus `json:"agents"`
	}
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	if len(list.Agents) != 1 || list.Agents[0].Agent.Room != study.ID {
		t.Errorf("agents after the move = %+v", list.Agents)
	}

	// A room that does not exist is a 404 that names it, and the agent stays
	// put.
	body := h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"room": "no-such-room"}, http.StatusNotFound, nil)
	if !strings.Contains(string(body), "no-such-room") {
		t.Errorf("404 body = %s; it should name the room", body)
	}
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	if len(list.Agents) != 1 || list.Agents[0].Agent.Room != study.ID {
		t.Errorf("a refused move changed the agent: %+v", list.Agents)
	}
}

// An agent is created apart from any room and put in one when wanted, so
// a cast can be configured first and seated later, from the settings view
// rather than from inside a room.
func TestAgentCanBeCreatedWithoutARoomAndSeatedLater(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	lounge := h.room("lounge")

	var created chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"name": "marina", "model": "qwen3.5:4b",
	}, http.StatusCreated, &created)
	if created.Room != "" || !created.Enabled {
		t.Fatalf("created = %+v; want an enabled agent in no room", created)
	}
	// The record is listed like any other, with its room empty.
	var list struct {
		Agents []chat.AgentStatus `json:"agents"`
	}
	h.expect(http.MethodGet, "/api/agents", nil, http.StatusOK, &list)
	if len(list.Agents) != 1 || list.Agents[0].Agent.Room != "" {
		t.Fatalf("agents = %+v", list.Agents)
	}

	var seated chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"room": lounge.ID}, http.StatusOK, &seated)
	if seated.Room != lounge.ID {
		t.Errorf("room = %q, want %q", seated.Room, lounge.ID)
	}

	// Omitting the room leaves it; "" takes the agent out of it.
	var same chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"mode": "assertive"}, http.StatusOK, &same)
	if same.Room != lounge.ID {
		t.Errorf("an update that said nothing about the room moved the agent to %q", same.Room)
	}
	var out chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+created.ID,
		map[string]any{"room": ""}, http.StatusOK, &out)
	if out.Room != "" || out.Mode != chat.ModeAssertive || !out.Enabled {
		t.Errorf("taking the agent out of its room changed more than the room: %+v", out)
	}
}

func TestDeleteRoom(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	keep := h.room("study")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "last words"}, http.StatusCreated, nil)

	// Deletion is its own verb: the state cannot be patched there.
	h.expect(http.MethodPatch, "/api/rooms/"+rm.ID,
		map[string]string{"state": "deleted"}, http.StatusBadRequest, nil)

	h.expect(http.MethodDelete, "/api/rooms/"+rm.ID, nil, http.StatusNoContent, nil)

	// Gone from the list, and every read or write of it says so — 410, not
	// 404, because the room is known to have existed.
	var list struct {
		Rooms []chat.Room `json:"rooms"`
	}
	h.expect(http.MethodGet, "/api/rooms", nil, http.StatusOK, &list)
	if len(list.Rooms) != 1 || list.Rooms[0].ID != keep.ID {
		t.Errorf("rooms after delete = %+v, want only %q", list.Rooms, keep.Name)
	}
	for _, c := range []struct {
		method, path string
		body         any
	}{
		{http.MethodGet, "/api/rooms/" + rm.ID, nil},
		{http.MethodGet, "/api/rooms/" + rm.ID + "/messages", nil},
		{http.MethodGet, "/api/rooms/" + rm.ID + "/events", nil},
		{http.MethodPatch, "/api/rooms/" + rm.ID, map[string]string{"topic": "x"}},
		{http.MethodPost, "/api/rooms/" + rm.ID + "/messages", map[string]string{"text": "hello?"}},
		{http.MethodPost, "/api/rooms/" + rm.ID + "/join", nil},
		{http.MethodPost, "/api/agents", map[string]string{"room": rm.ID, "name": "marina", "model": "m"}},
	} {
		resp, body := h.do(c.method, c.path, c.body)
		if resp.StatusCode != http.StatusGone {
			t.Errorf("%s %s: status %d, want 410: %s", c.method, c.path, resp.StatusCode, body)
		}
	}

	// Again is a no-op; a room that never existed is still a 404.
	h.expect(http.MethodDelete, "/api/rooms/"+rm.ID, nil, http.StatusNoContent, nil)
	h.expect(http.MethodDelete, "/api/rooms/nope", nil, http.StatusNotFound, nil)

	// Deleting needs a session.
	h.token = ""
	h.expect(http.MethodDelete, "/api/rooms/"+keep.ID, nil, http.StatusUnauthorized, nil)
}

// Deleting a room destroys its transcript, so a room created afterwards under
// the same name — and therefore the same id — starts empty, and says on its
// record what was destroyed.
func TestDeleteRoomDestroysItsTranscript(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "last words"}, http.StatusCreated, nil)
	h.expect(http.MethodDelete, "/api/rooms/"+rm.ID, nil, http.StatusNoContent, nil)

	again := h.room("lounge")
	if again.ID != rm.ID {
		t.Fatalf("recreated id %q, want %q", again.ID, rm.ID)
	}
	if again.Purged.IsZero() {
		t.Error("the recreated room carries no purge boundary")
	}
	var snap room.Snapshot
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID, nil, http.StatusOK, &snap)
	if len(snap.Messages) != 0 || snap.Room.Purged != again.Purged {
		t.Errorf("snapshot of the recreated room = %+v; want no messages and the boundary", snap)
	}
	var page struct {
		Messages []chat.Message `json:"messages"`
	}
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &page)
	if len(page.Messages) != 0 {
		t.Errorf("the old transcript came back with the room: %+v", page.Messages)
	}

	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages",
		map[string]string{"text": "clean slate"}, http.StatusCreated, nil)
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &page)
	if len(page.Messages) != 1 || page.Messages[0].Text != "clean slate" {
		t.Errorf("messages after the first new post = %+v, want just it", page.Messages)
	}
}

// A browser in the room hears the deletion on its stream as a room event in
// the deleted state, which is what moves it out.
func TestDeletedRoomIsAnnouncedOnItsStream(t *testing.T) {
	h := newHarness(t)
	h.join("alice")
	rm := h.room("lounge")

	body, stop := h.openStream("/api/rooms/"+rm.ID+"/events", nil)
	defer stop()
	if err := h.svc.DeleteRoom(context.Background(), rm.ID); err != nil {
		t.Fatal(err)
	}
	// The stream opens with a presence snapshot; the tombstone follows it.
	frames := readFrames(t, body, 2)
	if len(frames) != 2 || frames[1].event != "room" {
		t.Fatalf("frames = %+v, want presence then room", frames)
	}
	var ev struct {
		RoomInfo chat.Room `json:"room_info"`
	}
	if err := json.Unmarshal([]byte(frames[1].data), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.RoomInfo.ID != rm.ID || ev.RoomInfo.State != chat.RoomDeleted {
		t.Errorf("room event = %+v, want the tombstone", ev.RoomInfo)
	}
}
