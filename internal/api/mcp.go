package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/mcp"
	"unumara/internal/room"
	"unumara/internal/store"
)

// The MCP endpoint lets an external agent — a coding agent, most likely —
// observe a room or take part in one without a browser.
//
// The thing to understand about it is that such a participant needs none of
// the agent machinery. An Agent record exists so that a node knows to run a
// loop on its own hardware; something arriving over MCP brings its own loop,
// so it is a session, exactly like a browser: it claims a name, posts and
// reads, and its presence lapses when it goes. No home node, no supervisor,
// no model. That keeps the server thin, and it keeps the two kinds of
// participant honest about what they are — hence AuthorExternal, so a room's
// transcript does not show a coding agent as a person.
//
// Observation needs even less. Reading a room registers nothing, so an
// observer is absent from the participant list and therefore from the prompt
// the hosted agents are given, which is what makes it possible to watch how
// models behave with each other rather than how they behave when watched.
//
// What the endpoint may write is an operator's choice, made with -mcp-access,
// and the default is nothing. An agent that can edit this repository, change
// the fleet and read the result has a tight loop available to it; where that
// loop goes is for the operator to decide rather than for us to discover.

// MCPAccess is how much an MCP client may do on this node.
type MCPAccess string

const (
	// MCPOff serves no MCP endpoint at all.
	MCPOff MCPAccess = "none"
	// MCPRead lets a client read rooms, messages, the fleet and the cluster.
	MCPRead MCPAccess = "read"
	// MCPPost adds taking part: claiming a name, joining, posting, acting.
	MCPPost MCPAccess = "post"
	// MCPManage adds configuring agents and rooms, as an operator does.
	MCPManage MCPAccess = "manage"
)

// ParseMCPAccess reads a -mcp-access value.
func ParseMCPAccess(s string) (MCPAccess, error) {
	switch a := MCPAccess(strings.ToLower(strings.TrimSpace(s))); a {
	case "", MCPOff:
		return MCPOff, nil
	case MCPRead, MCPPost, MCPManage:
		return a, nil
	}
	return "", fmt.Errorf("invalid -mcp-access %q: want none, read, post or manage", s)
}

func (a MCPAccess) rank() int {
	switch a {
	case MCPRead:
		return 1
	case MCPPost:
		return 2
	case MCPManage:
		return 3
	}
	return 0
}

// allows reports whether this level includes what level asks for.
func (a MCPAccess) allows(level MCPAccess) bool { return a.rank() >= level.rank() }

// mcpSession is what one MCP connection holds: the name it claimed, if any,
// the chat session behind it, and the rooms it is present in. It is the same
// shape as a browser tab's state, and it ends the same way — leaving every
// room and releasing the name — when the connection is deleted or lapses.
type mcpSession struct {
	mu    sync.Mutex
	name  string
	token string
	rooms map[string]bool
}

func (m *mcpSession) author() room.Author {
	return room.Author{Name: m.name, Kind: chat.AuthorExternal}
}

// mcpServer builds the endpoint for the configured access level, or nil for
// none.
func (s *Server) mcpServer(access MCPAccess) *mcp.Server {
	if !access.allows(MCPRead) {
		return nil
	}
	var tools []mcp.Tool
	tools = append(tools, s.mcpReadTools()...)
	if access.allows(MCPPost) {
		tools = append(tools, s.mcpPostTools()...)
	}
	if access.allows(MCPManage) {
		tools = append(tools, s.mcpManageTools()...)
	}
	return mcp.New(mcp.Options{
		Name:         "unumara",
		Version:      chat.Version(),
		Instructions: s.mcpInstructions(access),
		SessionTTL:   sessionTTL,
		// Presence lapses after the room service's TTL without a refresh, as
		// it does for a browser that stops sending keepalives; a third of it
		// is the same interval peer links use.
		KeepaliveEvery: max(time.Second, s.svc.TTL()/3),
		OnSessionStart: func(sess *mcp.Session) { sess.State = &mcpSession{rooms: map[string]bool{}} },
		Keepalive:      s.mcpKeepalive,
		OnSessionEnd:   s.mcpEnd,
		Log:            s.log,
	}, tools...)
}

func (s *Server) mcpInstructions(access MCPAccess) string {
	var b strings.Builder
	fmt.Fprintf(&b, "This is node %q of a unumara cluster: a federated set of chat rooms where people and locally hosted LLM agents talk.\n\n",
		s.svc.Identity().Name)
	b.WriteString("Reading registers nothing: until you join, no participant or agent knows you are watching. ")
	b.WriteString("To follow a room, call `room` once for its newest page and the `arrived` position, then call `since` with that position; ")
	b.WriteString("pass `wait_seconds` to block until something new arrives. `arrived` is this node's delivery counter and is the only correct way to resume: ")
	b.WriteString("a message that reached this node late has an older stamp than ones you already saw, and a stamp cursor would step over it. ")
	b.WriteString("Messages sort by `stamp` for display. Mentions are written @name.\n\n")
	switch {
	case access.allows(MCPManage):
		b.WriteString("Access level: manage. You may join rooms and post, and configure agents and rooms as an operator would. ")
		b.WriteString("Agents are configured here but may run on other machines; a write about one is forwarded to its home node and fails if that machine is unreachable.")
	case access.allows(MCPPost):
		b.WriteString("Access level: post. Call `join` with a room and a name to take part; you then appear in the room as an external participant, and `post` speaks as you. ")
		b.WriteString("Configuring agents or rooms is not offered at this level (the operator sets -mcp-access manage to allow it).")
	default:
		b.WriteString("Access level: read. You can observe but not take part; the operator sets -mcp-access post to allow joining and posting.")
	}
	return b.String()
}

// mcpKeepalive keeps a connection's name and presence alive while it lasts,
// as a browser's periodic join does. Without it a participant that watches
// for a few minutes before speaking would lapse out of the room and re-enter
// with a fresh "joined", every time.
func (s *Server) mcpKeepalive(ctx context.Context, sess *mcp.Session) {
	st := sess.State.(*mcpSession)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.name == "" {
		return
	}
	if _, err := s.svc.Store().TouchSession(ctx, st.token, sessionTTL); err != nil && !errors.Is(err, store.ErrNotFound) {
		s.log.Warn("refreshing an MCP participant's session", "name", st.name, "err", err)
	}
	for id := range st.rooms {
		if err := s.svc.Touch(ctx, id, st.author()); err != nil {
			// The room is gone: nothing to be present in.
			delete(st.rooms, id)
		}
	}
}

// mcpEnd is what closing a browser tab does: leave every room, release the
// name.
func (s *Server) mcpEnd(sess *mcp.Session) {
	st := sess.State.(*mcpSession)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.name == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for id := range st.rooms {
		if err := s.svc.Leave(ctx, id, st.author()); err != nil {
			s.log.Warn("leaving a room as an MCP session ends", "room", id, "name", st.name, "err", err)
		}
	}
	if err := s.svc.Store().DeleteSession(ctx, st.token); err != nil && !errors.Is(err, store.ErrNotFound) {
		s.log.Warn("releasing an MCP participant's name", "name", st.name, "err", err)
	}
	s.log.Info("mcp participant left", "name", st.name)
	st.name, st.token, st.rooms = "", "", map[string]bool{}
}

// --- tools --------------------------------------------------------------------

// mcpTool binds a typed handler to a tool. Arguments are decoded strictly: an
// argument the tool does not take is refused by name, which is how a model
// finds out it misspelled one rather than wondering why nothing changed.
func mcpTool[T any](name, desc string, schema map[string]any, readOnly bool,
	handler func(ctx context.Context, st *mcpSession, in T) (any, error)) mcp.Tool {
	raw, err := json.Marshal(schema)
	if err != nil {
		panic(err) // the schemas are literals below; a bad one is a build error in all but name
	}
	return mcp.Tool{
		Name: name, Description: desc, InputSchema: raw, ReadOnly: readOnly,
		Handler: func(ctx context.Context, sess *mcp.Session, args json.RawMessage) (any, error) {
			var in T
			dec := json.NewDecoder(strings.NewReader(string(args)))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&in); err != nil {
				return nil, fmt.Errorf("arguments: %w", err)
			}
			return handler(ctx, sess.State.(*mcpSession), in)
		},
	}
}

// Schema builders, so the tool definitions below read as what they take.
func obj(props map[string]any, required ...string) map[string]any {
	out := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func str(desc string) map[string]any   { return map[string]any{"type": "string", "description": desc} }
func num(desc string) map[string]any   { return map[string]any{"type": "integer", "description": desc} }
func boolp(desc string) map[string]any { return map[string]any{"type": "boolean", "description": desc} }

var roomArg = str("A room's id or its name")

// mcpRoom resolves a room by id or name. A room's id is a hash of its name,
// so a name is tried as one without a lookup by label.
func (s *Server) mcpRoom(ctx context.Context, ref string) (chat.Room, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return chat.Room{}, errors.New("room is required: an id or a name")
	}
	r, err := s.svc.Room(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		r, err = s.svc.Room(ctx, store.RoomID(ref))
	}
	switch {
	case errors.Is(err, store.ErrNotFound):
		return chat.Room{}, fmt.Errorf("no such room %q; `rooms` lists them", ref)
	case err != nil:
		return chat.Room{}, s.statusError(err)
	}
	return r, nil
}

// mcpLimit bounds a page for a reader that is a model: a page is text in its
// context, so the default is a screenful rather than the API's maximum.
func mcpLimit(n int) int {
	if n <= 0 {
		return 50
	}
	return min(n, chat.PageSize)
}

func (s *Server) mcpReadTools() []mcp.Tool {
	type roomIn struct {
		Room  string `json:"room"`
		Limit int    `json:"limit"`
	}
	type messagesIn struct {
		Room   string `json:"room"`
		Before string `json:"before"`
		After  string `json:"after"`
		Limit  int    `json:"limit"`
	}
	type sinceIn struct {
		Room        string `json:"room"`
		After       int64  `json:"after"`
		WaitSeconds int    `json:"wait_seconds"`
		Limit       int    `json:"limit"`
	}
	return []mcp.Tool{
		mcpTool("rooms", "List every room in the cluster, with its state and topic.",
			obj(map[string]any{}), true,
			func(ctx context.Context, _ *mcpSession, _ struct{}) (any, error) {
				rooms, err := s.svc.Rooms(ctx)
				if err != nil {
					return nil, s.statusError(err)
				}
				return map[string]any{"rooms": rooms}, nil
			}),
		mcpTool("room", "Read a room from cold: its record, who is present, its newest messages, and the `arrived` position to resume from with `since`. Reading registers nothing; nobody is told.",
			obj(map[string]any{
				"room":  roomArg,
				"limit": num("How many of the newest messages to return (default 50, at most 500)"),
			}, "room"), true,
			func(ctx context.Context, _ *mcpSession, in roomIn) (any, error) {
				r, err := s.mcpRoom(ctx, in.Room)
				if err != nil {
					return nil, err
				}
				snap, err := s.svc.Snapshot(ctx, r.ID, room.Page{}, mcpLimit(in.Limit))
				if err != nil {
					return nil, s.statusError(err)
				}
				return snap, nil
			}),
		mcpTool("messages", "Read a page of a room's transcript by stamp cursor: `before` a cursor to scroll back from the page `room` gave you, or `after` one to read forward. Neither reads from the beginning. Not for following a live room; use `since`.",
			obj(map[string]any{
				"room":   roomArg,
				"before": str("Read the page before this cursor (the `oldest` of a page you hold)"),
				"after":  str("Read the page after this cursor"),
				"limit":  num("Page size (default 50, at most 500)"),
			}, "room"), true,
			func(ctx context.Context, _ *mcpSession, in messagesIn) (any, error) {
				r, err := s.mcpRoom(ctx, in.Room)
				if err != nil {
					return nil, err
				}
				var page room.Page
				if page.Before, err = hlc.ParseStamp(in.Before); err != nil {
					return nil, fmt.Errorf("before: %w", err)
				}
				if page.After, err = hlc.ParseStamp(in.After); err != nil {
					return nil, fmt.Errorf("after: %w", err)
				}
				if !page.Before.IsZero() && !page.After.IsZero() {
					return nil, room.ErrBadPage
				}
				limit := mcpLimit(in.Limit)
				var msgs []chat.Message
				if !page.Before.IsZero() {
					msgs, err = s.svc.MessagesBefore(ctx, r.ID, page.Before, limit)
				} else {
					msgs, err = s.svc.Messages(ctx, r.ID, page.After, limit)
				}
				if err != nil {
					return nil, s.statusError(err)
				}
				newest, oldest := page.After, page.Before
				if len(msgs) > 0 {
					newest, oldest = msgs[len(msgs)-1].Stamp, msgs[0].Stamp
				}
				return map[string]any{
					"messages": msgs, "cursor": newest.String(), "oldest": oldest.String(),
					"more": len(msgs) == limit,
				}, nil
			}),
		mcpTool("since", "Everything that has reached this node in a room since an `arrived` position, late replicas included; the way to follow a live room. Returns the next position to pass. With `wait_seconds` the call blocks until something arrives or the time is up, so a loop of these is a live feed without polling.",
			obj(map[string]any{
				"room":         roomArg,
				"after":        num("The `arrived` position from `room` or the last `since`; 0 for everything this node holds"),
				"wait_seconds": num("How long to wait for something new before answering empty (0 to answer at once, at most 120)"),
				"limit":        num("At most this many (default 50, at most 500); `more` says to call again"),
			}, "room", "after"), true,
			func(ctx context.Context, _ *mcpSession, in sinceIn) (any, error) {
				r, err := s.mcpRoom(ctx, in.Room)
				if err != nil {
					return nil, err
				}
				if in.After < 0 {
					return nil, errors.New("after: want a non-negative arrival number")
				}
				return s.mcpSince(ctx, r.ID, in.After, mcpLimit(in.Limit), time.Duration(min(max(in.WaitSeconds, 0), 120))*time.Second)
			}),
		mcpTool("agents", "The fleet of hosted LLM agents, with each one's configuration and, for those this node runs, what it is doing right now.",
			obj(map[string]any{}), true,
			func(ctx context.Context, _ *mcpSession, _ struct{}) (any, error) {
				statuses, err := s.agentStatuses(ctx)
				if err != nil {
					return nil, s.statusError(err)
				}
				return map[string]any{"agents": statuses}, nil
			}),
		mcpTool("cluster", "This node, the nodes it knows of with the models each has installed and loaded and the context window its agents ask for, and the state of its peer links.",
			obj(map[string]any{}), true,
			func(ctx context.Context, _ *mcpSession, _ struct{}) (any, error) {
				res, err := s.cluster(ctx)
				if err != nil {
					return nil, s.statusError(err)
				}
				return res, nil
			}),
	}
}

// mcpSince reads what arrived after a position, waiting up to wait for there
// to be something. The subscription opens before the first read, as the SSE
// handler's does, so a message posted between the read and the wait cannot
// fall into the gap.
func (s *Server) mcpSince(ctx context.Context, roomID string, after int64, limit int, wait time.Duration) (any, error) {
	var sub *room.Subscriber
	if wait > 0 {
		sub = s.svc.Subscribe(roomID)
		defer sub.Close()
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for {
		msgs, err := s.svc.MessagesByArrival(ctx, roomID, after, limit)
		if err != nil {
			return nil, s.statusError(err)
		}
		if len(msgs) > 0 || sub == nil {
			arrived := after
			for _, m := range msgs {
				arrived = max(arrived, m.Arrived)
			}
			// Delivered in arrival order, shown in transcript order.
			sort.Slice(msgs, func(i, j int) bool { return msgs[i].Stamp.Before(msgs[j].Stamp) })
			return map[string]any{"messages": msgs, "arrived": arrived, "more": len(msgs) == limit}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline.C:
			sub.Close()
			sub = nil // answer empty on the next pass
		case <-sub.Done():
			// Cut off for lagging: whatever was missed is in the store, so
			// one more read says what it was.
			sub = nil
		case ev := <-sub.Events():
			if ev.Message == nil || ev.Arrived <= after {
				continue
			}
		}
	}
}

func (s *Server) mcpPostTools() []mcp.Tool {
	type joinIn struct {
		Room string `json:"room"`
		Name string `json:"name"`
	}
	type roomOnly struct {
		Room string `json:"room"`
	}
	type postIn struct {
		Room string `json:"room"`
		Text string `json:"text"`
	}
	type actIn struct {
		Room      string `json:"room"`
		Text      string `json:"text"`
		Recipient string `json:"recipient"`
	}
	return []mcp.Tool{
		mcpTool("join", "Take part in a room under a name. The first call claims the name for this connection; later calls join other rooms under it. You then appear in the room as an external participant — not a person, not a hosted agent — and the agents are told you are here. Returns the room as `room` does.",
			obj(map[string]any{
				"room": roomArg,
				"name": str("Your display name: 1-32 letters, digits, '_', '.' or '-'. Required the first time; must match thereafter."),
			}, "room"), false,
			func(ctx context.Context, st *mcpSession, in joinIn) (any, error) {
				r, err := s.mcpRoom(ctx, in.Room)
				if err != nil {
					return nil, err
				}
				st.mu.Lock()
				defer st.mu.Unlock()
				if err := s.mcpClaim(ctx, st, in.Name); err != nil {
					return nil, err
				}
				if err := s.svc.Join(ctx, r.ID, st.author()); err != nil {
					return nil, s.statusError(err)
				}
				st.rooms[r.ID] = true
				snap, err := s.svc.Snapshot(ctx, r.ID, room.Page{}, mcpLimit(0))
				if err != nil {
					return nil, s.statusError(err)
				}
				return snap, nil
			}),
		mcpTool("leave", "Leave a room you joined. Your name stays claimed for this connection until it closes.",
			obj(map[string]any{"room": roomArg}, "room"), false,
			func(ctx context.Context, st *mcpSession, in roomOnly) (any, error) {
				r, err := s.mcpRoom(ctx, in.Room)
				if err != nil {
					return nil, err
				}
				st.mu.Lock()
				defer st.mu.Unlock()
				if st.name == "" {
					return nil, errors.New("you have not joined anything")
				}
				if err := s.svc.Leave(ctx, r.ID, st.author()); err != nil {
					return nil, s.statusError(err)
				}
				delete(st.rooms, r.ID)
				return map[string]any{"left": r.ID}, nil
			}),
		mcpTool("post", "Say something in a room, as the name you joined with. Plain text, at most 4000 characters; @name addresses someone. Posting counts as being present.",
			obj(map[string]any{"room": roomArg, "text": str("What to say")}, "room", "text"), false,
			func(ctx context.Context, st *mcpSession, in postIn) (any, error) {
				return s.mcpSay(ctx, st, in.Room, func(roomID string) (chat.Message, error) {
					return s.svc.Post(ctx, roomID, st.author(), in.Text)
				})
			}),
		mcpTool("act", "Announce something you did, in the third person: text `waves at @ada` is shown as `<you> waves at @ada`. An optional recipient is mentioned if the text does not already.",
			obj(map[string]any{
				"room":      roomArg,
				"text":      str("The action, without your name"),
				"recipient": str("Who it is aimed at, if anyone"),
			}, "room", "text"), false,
			func(ctx context.Context, st *mcpSession, in actIn) (any, error) {
				return s.mcpSay(ctx, st, in.Room, func(roomID string) (chat.Message, error) {
					return s.svc.PostAction(ctx, roomID, st.author(), in.Text, in.Recipient)
				})
			}),
	}
}

// mcpClaim takes a name for the connection the first time, and checks it
// thereafter. It holds a chat session for the name, exactly as a browser
// does, so the name is unique on this node and the same conflict rules apply.
// The caller holds st.mu.
func (s *Server) mcpClaim(ctx context.Context, st *mcpSession, name string) error {
	name = strings.TrimSpace(name)
	if st.name != "" {
		if name != "" && !strings.EqualFold(name, st.name) {
			return fmt.Errorf("this connection is already %q; one name per connection", st.name)
		}
		return s.mcpResume(ctx, st)
	}
	if name == "" {
		return errors.New("name is required the first time you join")
	}
	if !chat.ValidName(name) {
		return room.ErrBadName
	}
	if strings.EqualFold(name, chat.SystemAuthor) {
		return errors.New("that name is reserved for the room itself")
	}
	sess, err := s.svc.Store().CreateSession(ctx, name, sessionTTL)
	if err != nil {
		return s.statusError(err)
	}
	st.name, st.token = sess.Name, sess.Token
	s.log.Info("mcp participant joined", "name", name)
	return nil
}

// mcpResume refreshes the chat session behind a claimed name, claiming the
// name again if it lapsed while the connection was quiet. A participant that
// watched for an hour and then spoke should not be told to start over; if the
// name was taken meanwhile, that is the one thing worth saying.
func (s *Server) mcpResume(ctx context.Context, st *mcpSession) error {
	_, err := s.svc.Store().TouchSession(ctx, st.token, sessionTTL)
	if err == nil {
		return nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return s.statusError(err)
	}
	sess, err := s.svc.Store().CreateSession(ctx, st.name, sessionTTL)
	if errors.Is(err, store.ErrNameTaken) {
		return fmt.Errorf("your name %q was taken on this node while you were away; close this connection and join under another", st.name)
	}
	if err != nil {
		return s.statusError(err)
	}
	st.token = sess.Token
	return nil
}

// mcpSay posts through write as the claimed name, registering presence first
// as the HTTP post does, so an active writer never lapses.
func (s *Server) mcpSay(ctx context.Context, st *mcpSession, roomRef string, write func(roomID string) (chat.Message, error)) (any, error) {
	r, err := s.mcpRoom(ctx, roomRef)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.name == "" {
		return nil, errors.New("join a room first, to claim a name to speak as")
	}
	if err := s.mcpResume(ctx, st); err != nil {
		return nil, err
	}
	if err := s.svc.Touch(ctx, r.ID, st.author()); err != nil {
		return nil, s.statusError(err)
	}
	st.rooms[r.ID] = true
	m, err := write(r.ID)
	if err != nil {
		return nil, s.statusError(err)
	}
	return m, nil
}

func (s *Server) mcpManageTools() []mcp.Tool {
	type createRoomIn struct {
		Name  string `json:"name"`
		Topic string `json:"topic"`
	}
	type setRoomIn struct {
		Room  string `json:"room"`
		Name  string `json:"name"`
		Topic string `json:"topic"`
		State string `json:"state"`
	}
	type agentIn struct {
		room.AgentSpec
	}
	type updateAgentIn struct {
		ID string `json:"id"`
		room.AgentSpec
	}
	type idIn struct {
		ID string `json:"id"`
	}
	agentProps := map[string]any{
		"name":     str("The agent's display name"),
		"model":    str("An Ollama model installed on its home node, as `cluster` lists them"),
		"home":     str("The node id that runs it (default: this node). The write is forwarded there and fails if that machine is unreachable."),
		"room":     str("The room it takes part in, by id or name; empty for none, which configures it without running it"),
		"persona":  str("Personality text, appended to the system prompt"),
		"prompt":   str("The id of a saved system prompt, or empty for the built-in one"),
		"mode":     map[string]any{"type": "string", "enum": []string{"passive", "assertive"}, "description": "passive speaks only in response; assertive may follow up unprompted"},
		"enabled":  boolp("Whether it runs"),
		"template": str("A saved template's id or name to start from; fields given here win (create only)"),
		"params": obj(map[string]any{
			"temperature":      map[string]any{"type": "number"},
			"cooldown_seconds": num("Least seconds between its messages"),
			"history":          num("Recent messages given to the model"),
			"silence_seconds":  num("How long an assertive agent waits before following up"),
			"max_followups":    num("Unprompted turns in a row before it waits for somebody else"),
			"greet":            boolp("Say hello on joining"),
		}),
	}
	// A spec's room may be given by name; resolve it before the write.
	resolveRoom := func(ctx context.Context, spec *room.AgentSpec) error {
		if spec.Room == nil || strings.TrimSpace(*spec.Room) == "" {
			return nil
		}
		r, err := s.mcpRoom(ctx, *spec.Room)
		if err != nil {
			return err
		}
		spec.Room = &r.ID
		return nil
	}
	return []mcp.Tool{
		mcpTool("create_room", "Create a room. Its id is derived from its name, so the same name on two nodes is one room.",
			obj(map[string]any{"name": str("1-32 letters, digits, '_', '.' or '-'"), "topic": str("Optional topic")}, "name"), false,
			func(ctx context.Context, _ *mcpSession, in createRoomIn) (any, error) {
				r, err := s.svc.CreateRoom(ctx, in.Name, in.Topic)
				if err != nil {
					return nil, s.statusError(err)
				}
				return r, nil
			}),
		mcpTool("set_room", "Rename or re-topic a room, or change its state: `closed` refuses new messages but keeps the history, `open` reopens it, `archived` puts a finished transcript away. Deleting is not offered here: it destroys the transcript on every node.",
			obj(map[string]any{
				"room":  roomArg,
				"name":  str("A new name, or empty to keep it"),
				"topic": str("A new topic, or empty to keep it"),
				"state": map[string]any{"type": "string", "enum": []string{"open", "closed", "archived"}},
			}, "room"), false,
			func(ctx context.Context, st *mcpSession, in setRoomIn) (any, error) {
				r, err := s.mcpRoom(ctx, in.Room)
				if err != nil {
					return nil, err
				}
				st.mu.Lock()
				actor := st.name
				st.mu.Unlock()
				if actor == "" {
					actor = "an MCP client"
				}
				out, err := s.setRoom(ctx, r.ID, patchRoomRequest{Name: in.Name, Topic: in.Topic, State: chat.RoomState(in.State)}, actor)
				if err != nil {
					return nil, s.statusError(err)
				}
				return out, nil
			}),
		mcpTool("create_agent", "Create a hosted LLM agent: a model on some node's Ollama, given a name, a persona and a room. It starts talking by the room's floor rules once enabled and seated.",
			obj(agentProps, "name", "model"), false,
			func(ctx context.Context, _ *mcpSession, in agentIn) (any, error) {
				if err := resolveRoom(ctx, &in.AgentSpec); err != nil {
					return nil, err
				}
				return s.createAgent(ctx, in.AgentSpec)
			}),
		mcpTool("update_agent", "Change an agent: move it between rooms (room \"\" takes it out of its room), swap its model, edit its persona or behaviour, enable or disable it. Fields left out are left alone.",
			obj(withID(agentProps), "id"), false,
			func(ctx context.Context, _ *mcpSession, in updateAgentIn) (any, error) {
				if err := resolveRoom(ctx, &in.AgentSpec); err != nil {
					return nil, err
				}
				return s.updateAgent(ctx, in.ID, in.AgentSpec)
			}),
		mcpTool("delete_agent", "Remove an agent everywhere. It leaves its room at once; the record becomes a tombstone so no peer can resurrect it.",
			obj(map[string]any{"id": str("The agent's id")}, "id"), false,
			func(ctx context.Context, _ *mcpSession, in idIn) (any, error) {
				if err := s.deleteAgent(ctx, in.ID); err != nil {
					return nil, err
				}
				return map[string]any{"deleted": in.ID}, nil
			}),
	}
}

// withID is agentProps plus the id an update names, without the create-only
// template.
func withID(props map[string]any) map[string]any {
	out := map[string]any{"id": str("The agent's id")}
	for k, v := range props {
		if k != "template" {
			out[k] = v
		}
	}
	return out
}

// mcpOff answers /mcp on a node that serves no MCP endpoint, so a client finds
// a plain explanation rather than the web client's index page.
func mcpOff(w http.ResponseWriter, r *http.Request) {
	fail(w, http.StatusNotFound, "MCP is not enabled on this node; start it with -mcp-access read, post or manage")
}
