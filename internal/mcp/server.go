// Package mcp is a small server for the Model Context Protocol over its
// Streamable HTTP transport: JSON-RPC 2.0 requests posted to one endpoint and
// answered in the same response. It knows nothing about rooms or agents; the
// api package registers the tools and keeps whatever state a session needs.
//
// Only the parts a tool server needs are here. There is no server-initiated
// stream — a GET on the endpoint is answered 405, which the transport allows —
// because nothing a node has to say is urgent enough to push: a client that
// wants to follow a room asks for what has arrived since it last looked, and
// may wait on that call. Resources and prompts are not offered. Written on the
// standard library, like everything else in this binary, because an MCP SDK
// would be the second dependency in a project that has deliberately kept one.
package mcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// Protocol versions this server speaks, newest first. A client asks for one
// at initialize; a version it names that is here is agreed to, anything else
// is answered with the newest, which the client may then decline. The
// differences between these revisions do not touch what this server does —
// tools, called one at a time, answered in the response — so each is served
// the same way.
var versions = []string{"2025-11-25", "2025-06-18", "2025-03-26"}

// LatestVersion is the protocol revision offered to a client that asks for
// one this server does not know.
func LatestVersion() string { return versions[0] }

// Tool is one callable. InputSchema is a JSON Schema object describing the
// arguments; nil means any object. The handler's result is returned to the
// client both as structured content and as text, which is what a model reads.
// An error the handler returns is a tool error — reported in the result, with
// isError set, so the model sees what went wrong and can try again — rather
// than a protocol error, which would say the server is broken.
type Tool struct {
	Name        string
	Description string
	InputSchema json.RawMessage
	// ReadOnly marks a tool that changes nothing, which clients may use to
	// decide what needs a person's approval.
	ReadOnly bool
	Handler  func(ctx context.Context, sess *Session, args json.RawMessage) (any, error)
}

// Session is one client's connection, as the transport sees it: an id the
// client echoes on every request, and whatever the application hangs on it.
// State is set in Options.OnSessionStart and is the application's to lock;
// a client may make several calls at once.
type Session struct {
	ID    string
	State any

	mu       sync.Mutex
	lastSeen time.Time
	ended    bool
}

// touch records activity. It reports false if the session has already ended,
// so a request racing a sweep is refused rather than served by a corpse.
func (s *Session) touch(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return false
	}
	s.lastSeen = now
	return true
}

// Options configures a Server.
type Options struct {
	// Name and Version identify the server to clients.
	Name, Version string
	// Instructions is a note to the model about how to use the server, sent
	// at initialize.
	Instructions string
	// SessionTTL is how long a session survives without a request. Zero means
	// ten minutes.
	SessionTTL time.Duration
	// KeepaliveEvery is how often Run calls Keepalive for each live session,
	// and how often idle sessions are swept. Zero means thirty seconds.
	KeepaliveEvery time.Duration
	// OnSessionStart is called when a client initialises, to set State.
	OnSessionStart func(*Session)
	// Keepalive is called for every live session on each tick of Run.
	Keepalive func(context.Context, *Session)
	// OnSessionEnd is called once when a session is deleted by its client or
	// expires. It is not called for a session the server never heard from
	// again if Run is not running: nothing sweeps without it.
	OnSessionEnd func(*Session)
	Log          *slog.Logger
}

// Server serves one MCP endpoint.
type Server struct {
	opts  Options
	tools []Tool
	log   *slog.Logger

	mu       sync.Mutex
	sessions map[string]*Session
}

// New makes a server offering the given tools.
func New(opts Options, tools ...Tool) *Server {
	if opts.SessionTTL <= 0 {
		opts.SessionTTL = 10 * time.Minute
	}
	if opts.KeepaliveEvery <= 0 {
		opts.KeepaliveEvery = 30 * time.Second
	}
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	sorted := append([]Tool(nil), tools...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	return &Server{opts: opts, tools: sorted, log: log, sessions: map[string]*Session{}}
}

// Run sweeps idle sessions and refreshes live ones until ctx ends. Without it
// sessions never expire and OnSessionEnd is only ever called for an explicit
// DELETE.
func (s *Server) Run(ctx context.Context) {
	ticker := time.NewTicker(s.opts.KeepaliveEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.Sweep(ctx, now)
		}
	}
}

// Sweep ends every session idle for longer than the TTL and calls Keepalive
// for the rest. Run calls it on a timer; tests call it directly.
func (s *Server) Sweep(ctx context.Context, now time.Time) {
	var idle, live []*Session
	s.mu.Lock()
	for id, sess := range s.sessions {
		sess.mu.Lock()
		expired := now.Sub(sess.lastSeen) > s.opts.SessionTTL
		if expired {
			sess.ended = true
			delete(s.sessions, id)
		}
		sess.mu.Unlock()
		if expired {
			idle = append(idle, sess)
		} else {
			live = append(live, sess)
		}
	}
	s.mu.Unlock()

	for _, sess := range idle {
		s.log.Info("mcp session expired", "session", sess.ID)
		if s.opts.OnSessionEnd != nil {
			s.opts.OnSessionEnd(sess)
		}
	}
	if s.opts.Keepalive != nil {
		for _, sess := range live {
			s.opts.Keepalive(ctx, sess)
		}
	}
}

// Sessions reports how many sessions are live.
func (s *Server) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}

// --- transport --------------------------------------------------------------

const (
	headerSession  = "Mcp-Session-Id"
	headerProtocol = "MCP-Protocol-Version"
	maxBodyBytes   = 1 << 20
)

// ServeHTTP is the Streamable HTTP endpoint.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// A browser page must not be able to drive this endpoint. A request from
	// one carries an Origin, and the only acceptable one is this server's own;
	// the point is to stop a page on some other site, reached by DNS
	// rebinding, calling tools on a node bound to localhost. Clients that are
	// not browsers send no Origin and are unaffected.
	if origin := r.Header.Get("Origin"); origin != "" && !sameHost(origin, r.Host) {
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.post(w, r)
	case http.MethodDelete:
		s.delete(w, r)
	default:
		// No server-to-client stream is offered, which the transport allows a
		// server to say with a 405 on GET.
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "method not allowed; POST JSON-RPC requests here", http.StatusMethodNotAllowed)
	}
}

func sameHost(origin, host string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, host)
}

func (s *Server) post(w http.ResponseWriter, r *http.Request) {
	if v := r.Header.Get(headerProtocol); v != "" && !supported(v) {
		writeError(w, http.StatusBadRequest, nil, codeInvalidRequest,
			"unsupported protocol version "+v+"; this server speaks "+strings.Join(versions, ", "))
		return
	}
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var raw json.RawMessage
	if err := json.NewDecoder(body).Decode(&raw); err != nil {
		writeError(w, http.StatusBadRequest, nil, codeParseError, "invalid JSON: "+err.Error())
		return
	}
	if len(raw) > 0 && raw[0] == '[' {
		// Batching left the protocol in 2025-06-18, and the older revisions
		// only allowed it; nothing a tool client needs is lost by refusing it.
		writeError(w, http.StatusBadRequest, nil, codeInvalidRequest, "batched requests are not supported; send one at a time")
		return
	}
	var msg message
	if err := json.Unmarshal(raw, &msg); err != nil {
		writeError(w, http.StatusBadRequest, nil, codeInvalidRequest, "not a JSON-RPC message: "+err.Error())
		return
	}
	if msg.JSONRPC != "2.0" {
		writeError(w, http.StatusBadRequest, msg.ID, codeInvalidRequest, `jsonrpc must be "2.0"`)
		return
	}

	// A notification, or a client's reply to something we said (we say
	// nothing): accepted, nothing to answer.
	if msg.Method == "" || msg.ID.isNull() {
		if msg.Method == "" && msg.Result == nil && msg.Error == nil {
			writeError(w, http.StatusBadRequest, nil, codeInvalidRequest, "a message needs a method or a result")
			return
		}
		if msg.Method != "" && !strings.HasPrefix(msg.Method, "notifications/") {
			// A request without an id cannot be answered; say so rather than
			// swallow a call the client is waiting on.
			writeError(w, http.StatusBadRequest, nil, codeInvalidRequest, "a request needs an id")
			return
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}

	if msg.Method == "initialize" {
		s.initialize(w, r, msg)
		return
	}
	sess, status, why := s.sessionFor(r)
	if sess == nil {
		writeError(w, status, msg.ID, codeInvalidRequest, why)
		return
	}
	result, rpcErr := s.dispatch(r.Context(), sess, msg)
	if rpcErr != nil {
		writeError(w, http.StatusOK, msg.ID, rpcErr.Code, rpcErr.Message)
		return
	}
	writeResult(w, msg.ID, result)
}

// sessionFor resolves the session a request names, saying which way it failed:
// 400 for no id, which the transport asks for, and 404 for one we do not
// hold, which tells the client to initialise again.
func (s *Server) sessionFor(r *http.Request) (*Session, int, string) {
	id := r.Header.Get(headerSession)
	if id == "" {
		return nil, http.StatusBadRequest, "no " + headerSession + " header; send initialize first and echo the id it returns"
	}
	s.mu.Lock()
	sess := s.sessions[id]
	s.mu.Unlock()
	if sess == nil || !sess.touch(time.Now()) {
		return nil, http.StatusNotFound, "unknown or expired session; send initialize again"
	}
	return sess, http.StatusOK, ""
}

func (s *Server) initialize(w http.ResponseWriter, r *http.Request, msg message) {
	var params struct {
		ProtocolVersion string `json:"protocolVersion"`
		ClientInfo      struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"clientInfo"`
	}
	if len(msg.Params) > 0 {
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			writeError(w, http.StatusBadRequest, msg.ID, codeInvalidParams, "initialize params: "+err.Error())
			return
		}
	}
	version := LatestVersion()
	if supported(params.ProtocolVersion) {
		version = params.ProtocolVersion
	}

	id, err := newID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, msg.ID, codeInternal, "could not mint a session id")
		return
	}
	sess := &Session{ID: id, lastSeen: time.Now()}
	if s.opts.OnSessionStart != nil {
		s.opts.OnSessionStart(sess)
	}
	s.mu.Lock()
	s.sessions[id] = sess
	s.mu.Unlock()
	s.log.Info("mcp session opened", "session", id, "client", params.ClientInfo.Name,
		"client_version", params.ClientInfo.Version, "protocol", version, "from", r.RemoteAddr)

	w.Header().Set(headerSession, id)
	writeResult(w, msg.ID, map[string]any{
		"protocolVersion": version,
		"capabilities": map[string]any{
			"tools": map[string]any{"listChanged": false},
		},
		"serverInfo":   map[string]string{"name": s.opts.Name, "version": s.opts.Version},
		"instructions": s.opts.Instructions,
	})
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get(headerSession)
	if id == "" {
		http.Error(w, "no "+headerSession+" header", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	sess := s.sessions[id]
	if sess != nil {
		delete(s.sessions, id)
		sess.mu.Lock()
		sess.ended = true
		sess.mu.Unlock()
	}
	s.mu.Unlock()
	if sess == nil {
		http.Error(w, "unknown or expired session", http.StatusNotFound)
		return
	}
	s.log.Info("mcp session closed", "session", id)
	if s.opts.OnSessionEnd != nil {
		s.opts.OnSessionEnd(sess)
	}
	w.WriteHeader(http.StatusNoContent)
}

// dispatch answers one request on a live session.
func (s *Server) dispatch(ctx context.Context, sess *Session, msg message) (any, *rpcError) {
	switch msg.Method {
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return s.listTools(), nil
	case "tools/call":
		return s.callTool(ctx, sess, msg.Params)
	}
	return nil, &rpcError{Code: codeMethodNotFound, Message: "unknown method " + msg.Method}
}

func (s *Server) listTools() any {
	type schema struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"inputSchema"`
		Annotations map[string]any  `json:"annotations,omitempty"`
	}
	out := make([]schema, 0, len(s.tools))
	for _, t := range s.tools {
		in := t.InputSchema
		if len(in) == 0 {
			in = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		var ann map[string]any
		if t.ReadOnly {
			ann = map[string]any{"readOnlyHint": true}
		}
		out = append(out, schema{Name: t.Name, Description: t.Description, InputSchema: in, Annotations: ann})
	}
	return map[string]any{"tools": out}
}

func (s *Server) callTool(ctx context.Context, sess *Session, raw json.RawMessage) (any, *rpcError) {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, &rpcError{Code: codeInvalidParams, Message: "tools/call params: " + err.Error()}
	}
	var tool *Tool
	for i := range s.tools {
		if s.tools[i].Name == params.Name {
			tool = &s.tools[i]
		}
	}
	if tool == nil {
		return nil, &rpcError{Code: codeInvalidParams, Message: "unknown tool " + params.Name}
	}
	args := params.Arguments
	if len(args) == 0 || string(args) == "null" {
		args = json.RawMessage(`{}`)
	}
	result, err := tool.Handler(ctx, sess, args)
	if err != nil {
		return map[string]any{
			"content": []map[string]any{{"type": "text", "text": err.Error()}},
			"isError": true,
		}, nil
	}
	text, merr := json.MarshalIndent(result, "", "  ")
	if merr != nil {
		s.log.Error("encoding a tool result", "tool", params.Name, "err", merr)
		return nil, &rpcError{Code: codeInternal, Message: "could not encode the result"}
	}
	out := map[string]any{
		"content": []map[string]any{{"type": "text", "text": string(text)}},
	}
	// structuredContent must be an object; a handler that returns a list or a
	// scalar is still served the text.
	if len(text) > 0 && text[0] == '{' {
		out["structuredContent"] = result
	}
	return out, nil
}

func supported(v string) bool {
	for _, k := range versions {
		if k == v {
			return true
		}
	}
	return false
}

func newID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// --- JSON-RPC ---------------------------------------------------------------

const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternal       = -32603
)

// requestID is a JSON-RPC id: a string, a number, or absent. It is kept raw
// and echoed back exactly, since a client matches on it.
type requestID json.RawMessage

func (id requestID) isNull() bool { return len(id) == 0 || string(id) == "null" }

func (id requestID) MarshalJSON() ([]byte, error) {
	if id.isNull() {
		return []byte("null"), nil
	}
	return json.RawMessage(id), nil
}

func (id *requestID) UnmarshalJSON(b []byte) error {
	*id = append((*id)[:0], b...)
	return nil
}

// message is any JSON-RPC message a client might send: a request, a
// notification (no id), or a response to the server (no method).
type message struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      requestID       `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string { return fmt.Sprintf("%d: %s", e.Code, e.Message) }

// A success and a failure are separate shapes: result must be present on a
// success even when it is an empty object, which omitempty would drop, and
// absent on a failure.
type successResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      requestID `json:"id"`
	Result  any       `json:"result"`
}

type errorResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      requestID `json:"id"`
	Error   *rpcError `json:"error"`
}

func writeResult(w http.ResponseWriter, id requestID, result any) {
	writeJSON(w, http.StatusOK, successResponse{JSONRPC: "2.0", ID: id, Result: result})
}

func writeError(w http.ResponseWriter, status int, id requestID, code int, msg string) {
	writeJSON(w, status, errorResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: code, Message: msg}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Default().Debug("writing an MCP response", "err", err)
	}
}
