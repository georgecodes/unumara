package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"unumara/internal/chat"
	"unumara/internal/room"
)

// mcpClient speaks just enough of the protocol to drive the tools.
type mcpClient struct {
	h       *harness
	session string
	next    int
}

func newMCP(h *harness) *mcpClient {
	h.t.Helper()
	c := &mcpClient{h: h}
	resp, body := c.post("", `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-06-18","clientInfo":{"name":"test"}}}`)
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("initialize: %d %s", resp.StatusCode, body)
	}
	c.session = resp.Header.Get("Mcp-Session-Id")
	if c.session == "" {
		h.t.Fatal("no session id")
	}
	return c
}

func (c *mcpClient) post(session, body string) (*http.Response, []byte) {
	c.h.t.Helper()
	req, err := http.NewRequest(http.MethodPost, c.h.server.URL+"/mcp", strings.NewReader(body))
	if err != nil {
		c.h.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if session != "" {
		req.Header.Set("Mcp-Session-Id", session)
	}
	resp, err := c.h.client.Do(req)
	if err != nil {
		c.h.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

func (c *mcpClient) call(method string, params any) map[string]any {
	c.h.t.Helper()
	c.next++
	raw, _ := json.Marshal(params)
	resp, body := c.post(c.session, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, c.next, method, raw))
	if resp.StatusCode != http.StatusOK {
		c.h.t.Fatalf("%s: %d %s", method, resp.StatusCode, body)
	}
	var out struct {
		Result map[string]any `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		c.h.t.Fatalf("%s: %v in %s", method, err, body)
	}
	if out.Error != nil {
		c.h.t.Fatalf("%s: %s", method, out.Error.Message)
	}
	return out.Result
}

// tool calls one tool, returning its structured result and, for a tool error,
// the message.
func (c *mcpClient) tool(name string, args any) (map[string]any, string) {
	c.h.t.Helper()
	res := c.call("tools/call", map[string]any{"name": name, "arguments": args})
	text := res["content"].([]any)[0].(map[string]any)["text"].(string)
	if res["isError"] == true {
		return nil, text
	}
	sc, _ := res["structuredContent"].(map[string]any)
	return sc, ""
}

// ok calls a tool that must succeed and decodes its result into out.
func (c *mcpClient) ok(name string, args any, out any) {
	c.h.t.Helper()
	sc, errText := c.tool(name, args)
	if errText != "" {
		c.h.t.Fatalf("%s %v: %s", name, args, errText)
	}
	if out != nil {
		raw, _ := json.Marshal(sc)
		if err := json.Unmarshal(raw, out); err != nil {
			c.h.t.Fatalf("%s: decode %s: %v", name, raw, err)
		}
	}
}

// refused calls a tool that must fail and returns the message.
func (c *mcpClient) refused(name string, args any) string {
	c.h.t.Helper()
	_, errText := c.tool(name, args)
	if errText == "" {
		c.h.t.Fatalf("%s %v succeeded, want a tool error", name, args)
	}
	return errText
}

func (c *mcpClient) toolNames() []string {
	c.h.t.Helper()
	var names []string
	for _, t := range c.call("tools/list", nil)["tools"].([]any) {
		names = append(names, t.(map[string]any)["name"].(string))
	}
	return names
}

func (c *mcpClient) close() {
	c.h.t.Helper()
	req, _ := http.NewRequest(http.MethodDelete, c.h.server.URL+"/mcp", nil)
	req.Header.Set("Mcp-Session-Id", c.session)
	resp, err := c.h.client.Do(req)
	if err != nil {
		c.h.t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		c.h.t.Fatalf("delete session: %d", resp.StatusCode)
	}
}

func withMCP(level MCPAccess) func(*room.Service, *Options) {
	return func(_ *room.Service, o *Options) { o.MCP = level }
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func TestMCPIsOffUnlessAsked(t *testing.T) {
	h := newHarness(t)
	resp, body := h.do(http.MethodPost, "/mcp", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	if resp.StatusCode != http.StatusNotFound || !strings.Contains(string(body), "-mcp-access") {
		t.Errorf("MCP off: %d %s, want 404 naming the flag", resp.StatusCode, body)
	}
	if got, err := ParseMCPAccess("whatever"); err == nil {
		t.Errorf("ParseMCPAccess accepted %q", got)
	}
	for in, want := range map[string]MCPAccess{"": MCPOff, "none": MCPOff, "Read": MCPRead, " post ": MCPPost, "manage": MCPManage} {
		if got, err := ParseMCPAccess(in); err != nil || got != want {
			t.Errorf("ParseMCPAccess(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

func TestMCPReadingRegistersNothing(t *testing.T) {
	h := newHarnessWith(t, withMCP(MCPRead))
	h.join("george")
	rm := h.room("lounge")
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/join", nil, http.StatusOK, nil)
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages", map[string]string{"text": "anyone there?"}, http.StatusCreated, nil)

	c := newMCP(h)
	names := c.toolNames()
	for _, want := range []string{"rooms", "room", "messages", "since", "agents", "cluster"} {
		if !contains(names, want) {
			t.Errorf("read level lacks %s: %v", want, names)
		}
	}
	for _, forbidden := range []string{"join", "post", "act", "leave", "create_agent", "set_room"} {
		if contains(names, forbidden) {
			t.Errorf("read level offers %s", forbidden)
		}
	}

	var rooms struct{ Rooms []chat.Room }
	c.ok("rooms", nil, &rooms)
	if len(rooms.Rooms) != 1 || rooms.Rooms[0].ID != rm.ID {
		t.Fatalf("rooms = %+v", rooms)
	}

	// A room is found by name as well as by id, since the id is the name.
	var snap room.Snapshot
	c.ok("room", map[string]any{"room": "Lounge"}, &snap)
	if snap.Room.ID != rm.ID || len(snap.Messages) != 2 || snap.Arrived == 0 {
		t.Fatalf("room by name = %+v", snap)
	}
	if len(snap.Participants) != 1 || snap.Participants[0].Name != "george" {
		t.Errorf("participants = %+v, want only george", snap.Participants)
	}
	if msg := c.refused("room", map[string]any{"room": "attic"}); !strings.Contains(msg, `no such room "attic"`) {
		t.Errorf("unknown room: %q", msg)
	}
	if msg := c.refused("room", map[string]any{"room": rm.ID, "limt": 3}); !strings.Contains(msg, "limt") {
		t.Errorf("a misspelled argument should be refused by name: %q", msg)
	}

	var page struct {
		Messages []chat.Message
		Arrived  int64
		More     bool
	}
	c.ok("since", map[string]any{"room": rm.ID, "after": 0}, &page)
	if len(page.Messages) != 2 || page.Arrived != snap.Arrived || page.More {
		t.Fatalf("since 0 = %+v", page)
	}
	c.ok("since", map[string]any{"room": rm.ID, "after": page.Arrived}, &page)
	if len(page.Messages) != 0 {
		t.Errorf("since the end returned %d messages", len(page.Messages))
	}
	var hist struct {
		Messages []chat.Message
		Oldest   string
	}
	c.ok("messages", map[string]any{"room": rm.ID, "before": snap.Cursor}, &hist)
	if len(hist.Messages) != 1 || hist.Messages[0].Kind != chat.KindNotice {
		t.Errorf("messages before the newest = %+v, want the join notice", hist.Messages)
	}
	c.ok("agents", nil, nil)
	var cluster clusterResponse
	c.ok("cluster", nil, &cluster)
	if cluster.Node.NodeID != "node1" {
		t.Errorf("cluster = %+v", cluster)
	}

	// None of that made the reader present: the agents' prompt is built from
	// this list, so an observer is invisible to them.
	people, err := h.svc.Participants(context.Background(), rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 1 || people[0].Name != "george" {
		t.Errorf("reading over MCP registered presence: %+v", people)
	}
	var log struct{ Messages []chat.Message }
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &log)
	if len(log.Messages) != 2 {
		t.Errorf("reading over MCP wrote to the log: %+v", log.Messages)
	}
}

func TestMCPParticipantIsExternalAndLeavesWithItsSession(t *testing.T) {
	h := newHarnessWith(t, withMCP(MCPPost))
	h.join("george")
	rm := h.room("lounge")

	c := newMCP(h)
	if names := c.toolNames(); !contains(names, "post") || contains(names, "create_agent") {
		t.Fatalf("post level tools = %v", names)
	}
	if msg := c.refused("post", map[string]any{"room": rm.ID, "text": "hello"}); !strings.Contains(msg, "join") {
		t.Errorf("posting before joining: %q", msg)
	}
	if msg := c.refused("join", map[string]any{"room": rm.ID}); !strings.Contains(msg, "name is required") {
		t.Errorf("joining without a name: %q", msg)
	}
	if msg := c.refused("join", map[string]any{"room": rm.ID, "name": "system"}); !strings.Contains(msg, "reserved") {
		t.Errorf("joining as system: %q", msg)
	}
	// The name is a session on this node, so the browser's claim rules apply.
	if msg := c.refused("join", map[string]any{"room": rm.ID, "name": "george"}); !strings.Contains(msg, "in use") {
		t.Errorf("joining under a held name: %q", msg)
	}

	var snap room.Snapshot
	c.ok("join", map[string]any{"room": "lounge", "name": "coder"}, &snap)
	if len(snap.Participants) != 1 || snap.Participants[0].Name != "coder" || snap.Participants[0].Kind != chat.AuthorExternal {
		t.Fatalf("participants after join = %+v, want coder as external", snap.Participants)
	}
	if last := snap.Messages[len(snap.Messages)-1]; last.Kind != chat.KindNotice || last.Text != "coder joined" {
		t.Errorf("join was not announced: %+v", last)
	}
	if msg := c.refused("join", map[string]any{"room": rm.ID, "name": "other"}); !strings.Contains(msg, "already") {
		t.Errorf("a second name on one connection: %q", msg)
	}
	// Joining again under the same name, any case, is a refresh.
	c.ok("join", map[string]any{"room": rm.ID, "name": "Coder"}, nil)

	var m chat.Message
	c.ok("post", map[string]any{"room": rm.ID, "text": "@george I can see the room"}, &m)
	if m.Author != "coder" || m.AuthorKind != chat.AuthorExternal || m.Kind != chat.KindChat {
		t.Errorf("posted message = %+v, want coder/external", m)
	}
	if len(m.Mentions) != 1 || m.Mentions[0] != "george" {
		t.Errorf("mentions = %v", m.Mentions)
	}
	c.ok("act", map[string]any{"room": rm.ID, "text": "waves", "recipient": "george"}, &m)
	if m.Kind != chat.KindAction || m.Text != "coder waves @george" || m.Recipient != "george" {
		t.Errorf("action = %+v", m)
	}
	if msg := c.refused("post", map[string]any{"room": rm.ID, "text": "   "}); !strings.Contains(msg, "empty") {
		t.Errorf("empty post: %q", msg)
	}

	// since with a wait is a live feed: it answers when something lands.
	var before struct{ Arrived int64 }
	c.ok("since", map[string]any{"room": rm.ID, "after": 0, "limit": 500}, &before)
	type page struct {
		Messages []chat.Message
		Arrived  int64
	}
	got := make(chan page, 1)
	go func() {
		var p page
		c.ok("since", map[string]any{"room": rm.ID, "after": before.Arrived, "wait_seconds": 30}, &p)
		got <- p
	}()
	time.Sleep(100 * time.Millisecond) // let the wait begin
	h.expect(http.MethodPost, "/api/rooms/"+rm.ID+"/messages", map[string]string{"text": "@coder welcome"}, http.StatusCreated, nil)
	select {
	case p := <-got:
		if len(p.Messages) != 1 || p.Messages[0].Text != "@coder welcome" || p.Arrived <= before.Arrived {
			t.Errorf("waited since = %+v", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("since did not wake for a new message")
	}
	// And answers empty, promptly, when nothing comes.
	start := time.Now()
	var empty page
	c.ok("since", map[string]any{"room": rm.ID, "after": before.Arrived + 1, "wait_seconds": 1}, &empty)
	if len(empty.Messages) != 0 || time.Since(start) < 900*time.Millisecond || time.Since(start) > 4*time.Second {
		t.Errorf("empty wait: %d messages after %v", len(empty.Messages), time.Since(start))
	}

	// Closing the connection is closing the tab: the room is left, the name
	// released.
	c.close()
	people, err := h.svc.Participants(context.Background(), rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range people {
		if p.Name == "coder" {
			t.Errorf("still present after the session closed: %+v", people)
		}
	}
	var log struct{ Messages []chat.Message }
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &log)
	if last := log.Messages[len(log.Messages)-1]; last.Kind != chat.KindNotice || last.Text != "coder left" {
		t.Errorf("leaving was not announced: %+v", last)
	}
	h.token = ""
	h.expect(http.MethodPost, "/api/session", map[string]string{"name": "coder"}, http.StatusOK, nil)
}

func TestMCPSessionThatGoesQuietLapsesOutOfItsRooms(t *testing.T) {
	h := newHarnessWith(t, withMCP(MCPPost))
	h.join("george")
	rm := h.room("lounge")
	c := newMCP(h)
	c.ok("join", map[string]any{"room": rm.ID, "name": "coder"}, nil)

	// A sweep now is a keepalive, not an expiry.
	h.api.mcp.Sweep(context.Background(), time.Now())
	people, _ := h.svc.Participants(context.Background(), rm.ID)
	if len(people) != 1 {
		t.Fatalf("a live session was swept out: %+v", people)
	}
	h.api.mcp.Sweep(context.Background(), time.Now().Add(time.Hour))
	people, _ = h.svc.Participants(context.Background(), rm.ID)
	if len(people) != 0 {
		t.Errorf("an expired session is still present: %+v", people)
	}
	if h.api.mcp.Sessions() != 0 {
		t.Error("expired session still held")
	}
}

func TestMCPManageConfiguresRoomsAndAgents(t *testing.T) {
	h := newHarnessWith(t, withMCP(MCPManage))
	c := newMCP(h)

	var rm chat.Room
	c.ok("create_room", map[string]any{"name": "workshop", "topic": "where things get built"}, &rm)
	if rm.Name != "workshop" || rm.Topic != "where things get built" {
		t.Fatalf("created room = %+v", rm)
	}
	if msg := c.refused("create_room", map[string]any{"name": "workshop"}); !strings.Contains(msg, "exists") {
		t.Errorf("duplicate room: %q", msg)
	}

	var a chat.Agent
	c.ok("create_agent", map[string]any{"name": "ada", "model": "llama3", "room": "workshop", "persona": "terse"}, &a)
	if a.Home != "node1" || a.Room != rm.ID || a.Persona != "terse" || !a.Enabled {
		t.Fatalf("created agent = %+v", a)
	}
	if msg := c.refused("create_agent", map[string]any{"name": "bad"}); !strings.Contains(msg, "model") {
		t.Errorf("agent without a model: %q", msg)
	}
	if msg := c.refused("create_agent", map[string]any{"name": "x", "model": "m", "room": "nowhere"}); !strings.Contains(msg, "nowhere") {
		t.Errorf("agent in an unknown room: %q", msg)
	}
	var statuses struct{ Agents []chat.AgentStatus }
	c.ok("agents", nil, &statuses)
	if len(statuses.Agents) != 1 || statuses.Agents[0].Agent.ID != a.ID {
		t.Fatalf("agents = %+v", statuses)
	}
	c.ok("update_agent", map[string]any{"id": a.ID, "enabled": false, "room": ""}, &a)
	if a.Enabled || a.Room != "" {
		t.Errorf("updated agent = %+v, want disabled and roomless", a)
	}
	if msg := c.refused("update_agent", map[string]any{"id": "nope", "enabled": true}); !strings.Contains(msg, "no such agent") {
		t.Errorf("updating an unknown agent: %q", msg)
	}
	c.ok("delete_agent", map[string]any{"id": a.ID}, nil)
	if _, err := h.svc.Agent(context.Background(), a.ID); err == nil {
		t.Error("agent still live after delete")
	}
	c.ok("delete_agent", map[string]any{"id": a.ID}, nil) // twice is fine

	// A state change is announced in the participant's name when it has one.
	c.ok("join", map[string]any{"room": rm.ID, "name": "coder"}, nil)
	c.ok("set_room", map[string]any{"room": "workshop", "state": "closed", "topic": "done"}, &rm)
	if rm.State != chat.RoomClosed || rm.Topic != "done" {
		t.Errorf("room after set_room = %+v", rm)
	}
	var log struct{ Messages []chat.Message }
	h.expect(http.MethodGet, "/api/rooms/"+rm.ID+"/messages", nil, http.StatusOK, &log)
	if last := log.Messages[len(log.Messages)-1]; last.Text != "coder closed the room" {
		t.Errorf("closure notice = %+v", last)
	}
	if msg := c.refused("post", map[string]any{"room": rm.ID, "text": "hello?"}); !strings.Contains(msg, "not open") {
		t.Errorf("posting to a closed room: %q", msg)
	}
	if msg := c.refused("set_room", map[string]any{"room": rm.ID, "state": "deleted"}); !strings.Contains(msg, "DELETE") {
		t.Errorf("deleting through set_room: %q", msg)
	}
}
