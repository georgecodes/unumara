// Package api is the node's HTTP surface: the JSON API for clients, the SSE
// event stream, and the embedded web client.
//
// Authentication is a bearer token issued by this node's session endpoint. It
// identifies a display name on this node and nothing more — there are no
// accounts and no authorisation beyond "you are who you said you were", which
// suits a tool run on machines its operator owns.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"unumara/internal/agent"
	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/mcp"
	"unumara/internal/peer"
	"unumara/internal/room"
	"unumara/internal/store"
)

const (
	// maxBodyBytes caps a request body. Messages are the largest thing a
	// client sends and they are bounded by chat.MaxTextRunes.
	maxBodyBytes = 64 << 10
	// sessionTTL is how long a browser session survives without contact.
	sessionTTL = 10 * time.Minute
)

// Server serves the API and the web client.
type Server struct {
	svc    *room.Service
	log    *slog.Logger
	spec   []byte
	web    fs.FS
	mux    *http.ServeMux
	links  *peer.Manager     // link health and agent write routing
	agents *agent.Supervisor // live agent state, nil when this node hosts none
	mcp    *mcp.Server       // the MCP endpoint, nil when access is off
}

// Options configures a Server.
type Options struct {
	// Spec is the OpenAPI document served at /api/openapi.yaml.
	Spec []byte
	// Web is the static web client, served at /.
	Web fs.FS
	// Links reports peer link health and routes agent writes to their home
	// node. Optional: a standalone node has none.
	Links *peer.Manager
	// Agents supervises this node's agents and reports what they are doing.
	// Optional: a node without Ollama hosts none.
	Agents *agent.Supervisor
	// MCP is how much an external agent connecting at /mcp may do. The zero
	// value serves no endpoint.
	MCP MCPAccess
	Log *slog.Logger
}

// New wires up the routes.
func New(svc *room.Service, opts Options) *Server {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	s := &Server{svc: svc, log: log, spec: opts.Spec, web: opts.Web,
		links: opts.Links, agents: opts.Agents}
	s.mux = http.NewServeMux()

	s.mux.HandleFunc("POST /api/session", s.handleCreateSession)
	s.mux.HandleFunc("DELETE /api/session", s.handleDeleteSession)
	s.mux.HandleFunc("GET /api/cluster", s.handleCluster)
	s.mux.HandleFunc("POST /api/nodes/{id}/models/load", s.handleLoadModel)
	s.mux.HandleFunc("POST /api/nodes/{id}/models/unload", s.handleUnloadModel)
	s.mux.HandleFunc("PATCH /api/nodes/{id}", s.handlePatchNode)

	s.mux.HandleFunc("GET /api/rooms", s.handleListRooms)
	s.mux.HandleFunc("POST /api/rooms", s.handleCreateRoom)
	s.mux.HandleFunc("GET /api/rooms/{id}", s.handleRoom)
	s.mux.HandleFunc("PATCH /api/rooms/{id}", s.handlePatchRoom)
	s.mux.HandleFunc("DELETE /api/rooms/{id}", s.handleDeleteRoom)
	s.mux.HandleFunc("GET /api/rooms/{id}/messages", s.handleMessages)
	s.mux.HandleFunc("POST /api/rooms/{id}/messages", s.handlePostMessage)
	s.mux.HandleFunc("POST /api/rooms/{id}/actions", s.handlePostAction)
	s.mux.HandleFunc("POST /api/rooms/{id}/join", s.handleJoin)
	s.mux.HandleFunc("POST /api/rooms/{id}/leave", s.handleLeave)
	s.mux.HandleFunc("GET /api/rooms/{id}/events", s.handleEvents)

	s.mux.HandleFunc("GET /api/agents", s.handleListAgents)
	s.mux.HandleFunc("POST /api/agents", s.handleCreateAgent)
	s.mux.HandleFunc("PATCH /api/agents/{id}", s.handlePatchAgent)
	s.mux.HandleFunc("DELETE /api/agents/{id}", s.handleDeleteAgent)

	s.mux.HandleFunc("GET /api/templates", s.handleListTemplates)
	s.mux.HandleFunc("POST /api/templates", s.handleCreateTemplate)
	s.mux.HandleFunc("PATCH /api/templates/{id}", s.handlePatchTemplate)
	s.mux.HandleFunc("DELETE /api/templates/{id}", s.handleDeleteTemplate)

	s.mux.HandleFunc("GET /api/prompts", s.handleListPrompts)
	s.mux.HandleFunc("POST /api/prompts", s.handleCreatePrompt)
	s.mux.HandleFunc("PATCH /api/prompts/{id}", s.handlePatchPrompt)
	s.mux.HandleFunc("DELETE /api/prompts/{id}", s.handleDeletePrompt)

	s.mux.HandleFunc("GET /api/openapi.yaml", s.handleSpec)
	s.mux.HandleFunc("/api/", s.handleAPIFallback)

	// The MCP endpoint sits on the client port: it is for a program that is
	// not a browser, but one talking to this node as a client, not a peer.
	if s.mcp = s.mcpServer(opts.MCP); s.mcp != nil {
		s.mux.Handle("/mcp", s.mcp)
	} else {
		s.mux.HandleFunc("/mcp", mcpOff)
	}

	if s.web != nil {
		s.mux.Handle("/", http.FileServerFS(s.web))
	}
	return s
}

// Run does the server's background work until ctx ends: expiring MCP
// sessions that have gone quiet and keeping live ones present in their rooms.
// Without it an MCP participant that vanishes stays in its rooms until its
// presence lapses, and its name is held until its chat session does.
func (s *Server) Run(ctx context.Context) {
	if s.mcp != nil {
		s.mcp.Run(ctx)
	}
}

// ServeHTTP logs each request and dispatches it.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	lw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	s.mux.ServeHTTP(lw, r)

	// Event streams live for minutes; logging them on completion only would
	// hide them entirely, so they are logged as they open instead.
	level := slog.LevelDebug
	if lw.status >= 400 {
		level = slog.LevelWarn
	}
	s.log.Log(r.Context(), level, "request",
		"method", r.Method, "path", r.URL.Path, "status", lw.status,
		"from", r.RemoteAddr, "took", time.Since(start).Round(time.Microsecond))
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the real writer for flushing.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// --- sessions ---------------------------------------------------------------

type sessionRequest struct {
	Name string `json:"name"`
}

type sessionResponse struct {
	Name  string        `json:"name"`
	Token string        `json:"token"`
	Node  chat.Identity `json:"node"`
	Rooms []chat.Room   `json:"rooms"`
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req sessionRequest
	if !decode(w, r, &req) {
		return
	}
	name := strings.TrimSpace(req.Name)
	if !chat.ValidName(name) {
		fail(w, http.StatusBadRequest, room.ErrBadName.Error())
		return
	}
	if strings.EqualFold(name, chat.SystemAuthor) {
		fail(w, http.StatusBadRequest, "that name is reserved for the room itself")
		return
	}
	// A client that still holds the token for this name is the holder coming
	// back, not a stranger: a browser reload or a reopened tab asks for the
	// same name within seconds, long before the old session lapses. Refusing
	// that locked a person out of their own name for the whole TTL. The token
	// is the proof, so the live session is handed back as it stands; a token
	// for some other name proves nothing about this one and is ignored.
	var sess store.Session
	if token := bearer(r); token != "" {
		held, err := s.svc.Store().TouchSession(r.Context(), token, sessionTTL)
		if err == nil && strings.EqualFold(held.Name, name) {
			sess = held
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			s.failErr(w, err)
			return
		}
	}
	if sess.Token == "" {
		var err error
		sess, err = s.svc.Store().CreateSession(r.Context(), name, sessionTTL)
		if err != nil {
			s.failErr(w, err)
			return
		}
	}
	rooms, err := s.svc.Rooms(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	s.log.Info("session opened", "name", sess.Name)
	writeJSON(w, http.StatusOK, sessionResponse{
		Name: sess.Name, Token: sess.Token, Node: s.svc.Identity(), Rooms: rooms,
	})
}

func (s *Server) handleDeleteSession(w http.ResponseWriter, r *http.Request) {
	token := bearer(r)
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	// Drop the name from every room before releasing it, so nobody is left
	// showing as present on a node that has forgotten them.
	rooms, err := s.svc.Store().RoomsWithParticipant(r.Context(), s.svc.Identity().NodeID, sess.Name, s.svc.TTL())
	if err == nil {
		for _, id := range rooms {
			if err := s.svc.Leave(r.Context(), id, room.Author{Name: sess.Name, Kind: chat.AuthorHuman}); err != nil {
				s.log.Warn("leaving room on session close", "room", id, "err", err)
			}
		}
	}
	if err := s.svc.Store().DeleteSession(r.Context(), token); err != nil {
		s.failErr(w, err)
		return
	}
	s.log.Info("session closed", "name", sess.Name)
	w.WriteHeader(http.StatusNoContent)
}

// --- cluster ----------------------------------------------------------------

type clusterResponse struct {
	Node  chat.Identity `json:"node"`
	Nodes []chat.Node   `json:"nodes"`
	// Links is this node's view of its peer connections. Absent on a
	// standalone node, which is how a client can tell the two apart.
	Links []peer.Status `json:"links,omitempty"`
	// HostsAgents is true when this node can run agents, which it cannot
	// without a reachable Ollama. A client needs this to explain why the
	// model list is empty.
	HostsAgents bool `json:"hosts_agents"`
}

func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	res, err := s.cluster(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// cluster is this node's view of the cluster, shared with the MCP tools.
func (s *Server) cluster(ctx context.Context) (clusterResponse, error) {
	nodes, err := s.svc.Store().Nodes(ctx)
	if err != nil {
		return clusterResponse{}, err
	}
	self := s.svc.Identity()
	for i := range nodes {
		nodes[i].Self = nodes[i].ID == self.NodeID
	}
	res := clusterResponse{Node: self, Nodes: nodes, HostsAgents: s.agents != nil}
	if s.links != nil {
		res.Links = s.links.Status()
	}
	return res, nil
}

// --- rooms ------------------------------------------------------------------

func (s *Server) handleListRooms(w http.ResponseWriter, r *http.Request) {
	rooms, err := s.svc.Rooms(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rooms": rooms})
}

type createRoomRequest struct {
	Name  string `json:"name"`
	Topic string `json:"topic"`
}

func (s *Server) handleCreateRoom(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req createRoomRequest
	if !decode(w, r, &req) {
		return
	}
	rm, err := s.svc.CreateRoom(r.Context(), req.Name, req.Topic)
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, rm)
}

func (s *Server) handleRoom(w http.ResponseWriter, r *http.Request) {
	page, ok := pageParams(w, r)
	if !ok {
		return
	}
	snap, err := s.svc.Snapshot(r.Context(), r.PathValue("id"), page, limitParam(r))
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type patchRoomRequest struct {
	Name  string         `json:"name"`
	Topic string         `json:"topic"`
	State chat.RoomState `json:"state"`
}

func (s *Server) handlePatchRoom(w http.ResponseWriter, r *http.Request) {
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	var req patchRoomRequest
	if !decode(w, r, &req) {
		return
	}
	rm, err := s.setRoom(r.Context(), r.PathValue("id"), req, sess.Name)
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rm)
}

// setRoom changes a room's name, topic or state, announcing a state change
// in the actor's name so a closed room explains itself. Shared with the MCP
// tools.
func (s *Server) setRoom(ctx context.Context, id string, req patchRoomRequest, actor string) (chat.Room, error) {
	before, err := s.svc.Room(ctx, id)
	if err != nil {
		return chat.Room{}, err
	}
	rm, err := s.svc.SetRoomMeta(ctx, id, req.Name, req.Topic, req.State)
	if err != nil {
		return chat.Room{}, err
	}
	if req.State != "" && req.State != before.State {
		if _, err := s.svc.Notice(ctx, id,
			fmt.Sprintf("%s %s the room", actor, stateVerb(req.State))); err != nil {
			s.log.Warn("announcing room state change", "room", id, "err", err)
		}
	}
	return rm, nil
}

func (s *Server) handleDeleteRoom(w http.ResponseWriter, r *http.Request) {
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	// Tombstones included: deleting a room twice is a no-op, not an error.
	existing, err := s.svc.RoomRecord(r.Context(), id)
	if err != nil {
		s.failErr(w, err)
		return
	}
	if existing.State.Gone() {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := s.svc.DeleteRoom(r.Context(), id); err != nil {
		s.failErr(w, err)
		return
	}
	s.log.Info("room deleted", "room", id, "name", existing.Name, "by", sess.Name)
	w.WriteHeader(http.StatusNoContent)
}

func stateVerb(state chat.RoomState) string {
	switch state {
	case chat.RoomOpen:
		return "reopened"
	case chat.RoomClosed:
		return "closed"
	case chat.RoomArchived:
		return "archived"
	}
	return "changed"
}

// --- messages ---------------------------------------------------------------

// handleMessages reads one page of a room's log. With no cursor it reads from
// the beginning, as it always has; `before` is how a client scrolls back from
// the newest page a snapshot gave it.
func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	page, ok := pageParams(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if _, err := s.svc.Room(r.Context(), id); err != nil {
		s.failErr(w, err)
		return
	}
	limit := limitParam(r)
	var msgs []chat.Message
	var err error
	if !page.Before.IsZero() {
		msgs, err = s.svc.MessagesBefore(r.Context(), id, page.Before, limit)
	} else {
		msgs, err = s.svc.Messages(r.Context(), id, page.After, limit)
	}
	if err != nil {
		s.failErr(w, err)
		return
	}
	newest, oldest := page.After, page.Before
	if len(msgs) > 0 {
		newest, oldest = msgs[len(msgs)-1].Stamp, msgs[0].Stamp
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"messages": msgs,
		"cursor":   newest.String(),
		"oldest":   oldest.String(),
		"more":     len(msgs) == limit,
	})
}

type postMessageRequest struct {
	Text string `json:"text"`
}

func (s *Server) handlePostMessage(w http.ResponseWriter, r *http.Request) {
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	var req postMessageRequest
	if !decode(w, r, &req) {
		return
	}
	author := room.Author{Name: sess.Name, Kind: chat.AuthorHuman}
	id := r.PathValue("id")
	// Posting counts as presence, so an active writer never lapses.
	if err := s.svc.Touch(r.Context(), id, author); err != nil {
		s.failErr(w, err)
		return
	}
	m, err := s.svc.Post(r.Context(), id, author, req.Text)
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, m)
}

type postActionRequest struct {
	Text      string `json:"text"`
	Recipient string `json:"recipient"`
}

func (s *Server) handlePostAction(w http.ResponseWriter, r *http.Request) {
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	var req postActionRequest
	if !decode(w, r, &req) {
		return
	}
	author := room.Author{Name: sess.Name, Kind: chat.AuthorHuman}
	id := r.PathValue("id")
	if err := s.svc.Touch(r.Context(), id, author); err != nil {
		s.failErr(w, err)
		return
	}
	m, err := s.svc.PostAction(r.Context(), id, author, req.Text, req.Recipient)
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, m)
}

// --- presence ---------------------------------------------------------------

func (s *Server) handleJoin(w http.ResponseWriter, r *http.Request) {
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if err := s.svc.Join(r.Context(), id, room.Author{Name: sess.Name, Kind: chat.AuthorHuman}); err != nil {
		s.failErr(w, err)
		return
	}
	snap, err := s.svc.Snapshot(r.Context(), id, room.Page{}, limitParam(r))
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleLeave(w http.ResponseWriter, r *http.Request) {
	sess, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	if err := s.svc.Leave(r.Context(), r.PathValue("id"),
		room.Author{Name: sess.Name, Kind: chat.AuthorHuman}); err != nil {
		s.failErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- plumbing ---------------------------------------------------------------

func (s *Server) handleSpec(w http.ResponseWriter, r *http.Request) {
	if len(s.spec) == 0 {
		fail(w, http.StatusNotFound, "no specification was embedded in this build")
		return
	}
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Write(s.spec)
}

// apiRoutes maps each API path to the methods it accepts, so that a wrong
// method gets a 405 naming the right one rather than a bare 404.
var apiRoutes = map[string]string{
	"/api/session":      "POST, DELETE",
	"/api/cluster":      "GET",
	"/api/rooms":        "GET, POST",
	"/api/agents":       "GET, POST",
	"/api/templates":    "GET, POST",
	"/api/prompts":      "GET, POST",
	"/api/openapi.yaml": "GET",
}

func (s *Server) handleAPIFallback(w http.ResponseWriter, r *http.Request) {
	if methods, ok := apiRoutes[r.URL.Path]; ok {
		w.Header().Set("Allow", methods)
		fail(w, http.StatusMethodNotAllowed, "method not allowed; use "+methods)
		return
	}
	// Room and agent sub-paths carry an id, so they are matched by shape.
	if parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/"); len(parts) >= 3 {
		switch parts[1] {
		case "rooms":
			fail(w, http.StatusMethodNotAllowed, "method not allowed on this room endpoint")
			return
		case "agents":
			fail(w, http.StatusMethodNotAllowed, "method not allowed on this agent endpoint")
			return
		case "nodes":
			fail(w, http.StatusMethodNotAllowed, "method not allowed on this node endpoint")
			return
		case "templates":
			fail(w, http.StatusMethodNotAllowed, "method not allowed on this template endpoint")
			return
		case "prompts":
			fail(w, http.StatusMethodNotAllowed, "method not allowed on this prompt endpoint")
			return
		}
	}
	fail(w, http.StatusNotFound, "no such endpoint; see /api/openapi.yaml")
}

// authenticate resolves the bearer token to a live session, refreshing it.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) (store.Session, bool) {
	token := bearer(r)
	if token == "" {
		fail(w, http.StatusUnauthorized, "a session token is required; POST /api/session first")
		return store.Session{}, false
	}
	sess, err := s.svc.Store().TouchSession(r.Context(), token, sessionTTL)
	if errors.Is(err, store.ErrNotFound) {
		fail(w, http.StatusUnauthorized, "session is unknown or has expired; join again")
		return store.Session{}, false
	}
	if err != nil {
		s.failErr(w, err)
		return store.Session{}, false
	}
	return sess, true
}

// bearer reads the token from the Authorization header, falling back to a
// query parameter because EventSource cannot set headers.
func bearer(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if token, ok := strings.CutPrefix(h, "Bearer "); ok {
			return strings.TrimSpace(token)
		}
	}
	return strings.TrimSpace(r.URL.Query().Get("token"))
}

// pageParams reads the `after` and `before` cursors. Both at once is refused:
// a page is read in one direction.
func pageParams(w http.ResponseWriter, r *http.Request) (room.Page, bool) {
	var page room.Page
	var err error
	if page.After, err = hlc.ParseStamp(r.URL.Query().Get("after")); err != nil {
		fail(w, http.StatusBadRequest, "invalid cursor: "+err.Error())
		return room.Page{}, false
	}
	if page.Before, err = hlc.ParseStamp(r.URL.Query().Get("before")); err != nil {
		fail(w, http.StatusBadRequest, "invalid cursor: "+err.Error())
		return room.Page{}, false
	}
	if !page.After.IsZero() && !page.Before.IsZero() {
		fail(w, http.StatusBadRequest, room.ErrBadPage.Error())
		return room.Page{}, false
	}
	return page, true
}

func limitParam(r *http.Request) int {
	n, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || n <= 0 {
		return chat.PageSize
	}
	return min(n, chat.PageSize)
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		fail(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Default().Warn("writing response", "err", err)
	}
}

func fail(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// httpError is a failure that already knows how it is reported: the status
// and the message a handler sends. Writes shared between the JSON API and
// the MCP tools return one from the step that failed, since each step has its
// own wording, and each surface relays it — the API as a status and a body,
// a tool as the text the model reads.
type httpError struct {
	Status  int
	Message string
}

func (e *httpError) Error() string { return e.Message }

// failWith writes an error: an httpError as it stands, anything else as
// failErr would.
func (s *Server) failWith(w http.ResponseWriter, err error) {
	var he *httpError
	if errors.As(err, &he) {
		fail(w, he.Status, he.Message)
		return
	}
	s.failErr(w, err)
}

// failErr maps a domain error to a status code. Anything unrecognised is a
// 500 and is logged, since it means a bug rather than a bad request.
func (s *Server) failErr(w http.ResponseWriter, err error) {
	s.failWith(w, s.statusError(err))
}

// statusError is failErr's mapping, as an error a shared write can return.
func (s *Server) statusError(err error) *httpError {
	var he *httpError
	switch {
	case errors.As(err, &he):
		return he
	case errors.Is(err, store.ErrNotFound):
		return &httpError{http.StatusNotFound, "not found"}
	case errors.Is(err, store.ErrNameTaken):
		return &httpError{http.StatusConflict, "that name is in use on this node; pick another"}
	case errors.Is(err, store.ErrRoomExists):
		return &httpError{http.StatusConflict, store.ErrRoomExists.Error()}
	case errors.Is(err, room.ErrRoomDeleted):
		return &httpError{http.StatusGone, err.Error()}
	case errors.Is(err, room.ErrClosed):
		return &httpError{http.StatusConflict, err.Error()}
	case errors.Is(err, room.ErrEmpty), errors.Is(err, room.ErrTooLong),
		errors.Is(err, room.ErrBadName), errors.Is(err, room.ErrInvalid),
		errors.Is(err, room.ErrBadPage):
		return &httpError{http.StatusBadRequest, err.Error()}
	default:
		s.log.Error("request failed", "err", err)
		return &httpError{http.StatusInternalServerError, "internal error"}
	}
}
