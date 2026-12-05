package main

import (
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

//go:embed web
var webFiles embed.FS

//go:embed openapi.yaml
var openAPISpec []byte

const (
	maxBodyBytes   = 64 << 10
	maxTextRunes   = 2000
	maxReasonRunes = 500
	pageSize       = 200
	usernameRegex  = `^[A-Za-z0-9_.-]{1,32}$`
)

var validUsername = regexp.MustCompile(usernameRegex)

// Server serves the chat API and the web client.
type Server struct {
	store *Store
	ttl   time.Duration
	mux   *http.ServeMux
}

// NewServer wires up the routes.
func NewServer(store *Store, ttl time.Duration) *Server {
	s := &Server{store: store, ttl: ttl, mux: http.NewServeMux()}

	s.mux.HandleFunc("POST /api/chat/hello", s.handleHello)
	s.mux.HandleFunc("POST /api/chat/bye", s.handleBye)
	s.mux.HandleFunc("POST /api/chat", s.handleChat)
	s.mux.HandleFunc("POST /api/action", s.handleAction)
	s.mux.HandleFunc("POST /api/chat/end", s.handleEnd)
	s.mux.HandleFunc("GET /api/openapi.yaml", s.handleOpenAPI)
	s.mux.HandleFunc("/api/", s.handleAPIFallback)

	web, err := fs.Sub(webFiles, "web")
	if err != nil {
		panic(err)
	}
	s.mux.Handle("/", http.FileServerFS(web))
	return s
}

// ServeHTTP logs every request and dispatches it.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	lw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	s.mux.ServeHTTP(lw, r)
	log.Printf("%s %s %s -> %d (%s)", r.RemoteAddr, r.Method, r.URL.Path, lw.status, time.Since(start).Round(time.Microsecond))
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

type helloRequest struct {
	Username string `json:"username"`
}

type helloResponse struct {
	Username string `json:"username"`
	Token    string `json:"token"`
	Room     Room   `json:"room"`
}

func (s *Server) handleHello(w http.ResponseWriter, r *http.Request) {
	var req helloRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	name := strings.TrimSpace(req.Username)
	if !validUsername.MatchString(name) {
		log.Printf("hello: rejected invalid username %q", req.Username)
		writeError(w, http.StatusBadRequest, "username must be 1-32 characters: letters, digits, '_', '.', '-'")
		return
	}
	if strings.EqualFold(name, SystemUser) {
		log.Printf("hello: rejected reserved username %q", name)
		writeError(w, http.StatusBadRequest, "username is reserved")
		return
	}

	token, err := s.store.Hello(r.Context(), name, s.ttl)
	switch {
	case errors.Is(err, ErrNameTaken):
		log.Printf("hello: denied %q (already in use)", name)
		writeError(w, http.StatusConflict, "username already in use")
		return
	case err != nil:
		log.Printf("hello: %q failed: %v", name, err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	room, err := s.store.RoomState(r.Context())
	if err != nil {
		log.Printf("hello: load room failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	log.Printf("hello: accepted %q", name)
	writeJSON(w, http.StatusOK, helloResponse{Username: name, Token: token, Room: room})
}

type sessionRequest struct {
	Username string `json:"username"`
	Token    string `json:"token"`
}

type chatRequest struct {
	sessionRequest
	Text  string `json:"text"`
	Since int64  `json:"since"`
}

type chatResponse struct {
	Messages []Message `json:"messages"`
	Users    []string  `json:"users"`
	Room     Room      `json:"room"`
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	var req chatRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if !s.authenticate(w, r, req.sessionRequest) {
		return
	}

	text := strings.TrimSpace(req.Text)
	if utf8.RuneCountInString(text) > maxTextRunes {
		writeError(w, http.StatusBadRequest, "message too long")
		return
	}
	if text != "" {
		if !s.requireOpen(w, r) {
			return
		}
		known, err := s.store.ActiveUsers(r.Context(), s.ttl)
		if err != nil {
			log.Printf("chat: load users failed: %v", err)
			writeError(w, http.StatusInternalServerError, "internal error")
			return
		}
		mentions := extractMentions(text, known)
		msg, err := s.store.PostMessage(r.Context(), req.Username, text, mentions)
		if err != nil {
			log.Printf("chat: store message from %q failed: %v", req.Username, err)
			writeError(w, http.StatusInternalServerError, "internal error")
			return
		}
		if len(msg.Mentions) > 0 {
			log.Printf("message #%d from %q to %v: %q", msg.ID, msg.Username, msg.Mentions, msg.Text)
		} else {
			log.Printf("message #%d from %q: %q", msg.ID, msg.Username, msg.Text)
		}
	}

	s.respondWithUpdates(w, r, req.Since)
}

type endRequest struct {
	sessionRequest
	Reason string `json:"reason"`
	Since  int64  `json:"since"`
}

// handleEnd lets any participant end the chat. The room is marked over, a
// final system notice is recorded, and further chat and actions are refused.
// Polling still works so everyone can read the outcome and the history.
func (s *Server) handleEnd(w http.ResponseWriter, r *http.Request) {
	var req endRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if !s.authenticate(w, r, req.sessionRequest) {
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if utf8.RuneCountInString(reason) > maxReasonRunes {
		writeError(w, http.StatusBadRequest, "reason too long")
		return
	}

	notice := req.Username + " ended the chat"
	if reason != "" {
		notice += ": " + reason
	}
	_, msg, err := s.store.EndRoom(r.Context(), req.Username, reason, notice)
	switch {
	case errors.Is(err, ErrEnded):
		log.Printf("end: refused %q (already ended)", req.Username)
		writeError(w, http.StatusConflict, "the chat has already ended")
		return
	case err != nil:
		log.Printf("end: by %q failed: %v", req.Username, err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	log.Printf("end #%d by %q: %q", msg.ID, msg.Actor, msg.Text)
	s.respondWithUpdates(w, r, req.Since)
}

// requireOpen refuses the request with 409 if the chat has ended.
func (s *Server) requireOpen(w http.ResponseWriter, r *http.Request) bool {
	room, err := s.store.RoomState(r.Context())
	if err != nil {
		log.Printf("load room failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return false
	}
	if room.Ended {
		writeError(w, http.StatusConflict, ErrEnded.Error())
		return false
	}
	return true
}

// respondWithUpdates writes the messages newer than since, the active users
// and the room state.
func (s *Server) respondWithUpdates(w http.ResponseWriter, r *http.Request, since int64) {
	msgs, err := s.store.MessagesSince(r.Context(), since, pageSize)
	if err != nil {
		log.Printf("load messages failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	users, err := s.store.ActiveUsers(r.Context(), s.ttl)
	if err != nil {
		log.Printf("load users failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	room, err := s.store.RoomState(r.Context())
	if err != nil {
		log.Printf("load room failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, chatResponse{Messages: msgs, Users: users, Room: room})
}

type actionRequest struct {
	sessionRequest
	Text      string `json:"text"`
	Recipient string `json:"recipient"`
	Since     int64  `json:"since"`
}

// handleAction records an action performed by the caller as a system notice,
// e.g. "alice waves @bob", and returns new messages like handleChat does.
func (s *Server) handleAction(w http.ResponseWriter, r *http.Request) {
	var req actionRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if !s.authenticate(w, r, req.sessionRequest) {
		return
	}

	text := strings.TrimSpace(req.Text)
	if text == "" {
		writeError(w, http.StatusBadRequest, "action text is required")
		return
	}
	if utf8.RuneCountInString(text) > maxTextRunes {
		writeError(w, http.StatusBadRequest, "action text too long")
		return
	}
	recipient := strings.TrimSpace(req.Recipient)
	if recipient != "" && !validUsername.MatchString(recipient) {
		writeError(w, http.StatusBadRequest, "recipient is not a valid username")
		return
	}
	if !s.requireOpen(w, r) {
		return
	}

	known, err := s.store.ActiveUsers(r.Context(), s.ttl)
	if err != nil {
		log.Printf("action: load users failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	notice, recipient, mentions := composeAction(req.Username, recipient, text, known)

	msg, err := s.store.PostAction(r.Context(), req.Username, recipient, notice, mentions)
	if err != nil {
		log.Printf("action: store from %q failed: %v", req.Username, err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if recipient != "" {
		log.Printf("action #%d by %q to %q: %q", msg.ID, msg.Actor, msg.Recipient, msg.Text)
	} else {
		log.Printf("action #%d by %q: %q", msg.ID, msg.Actor, msg.Text)
	}
	s.respondWithUpdates(w, r, req.Since)
}

// composeAction builds the public notice for an action. The notice reads
// "<actor> <text>", followed by " @<recipient>" unless the text already
// mentions the recipient. The recipient is resolved to its canonical spelling
// when online and always appears first in the mentions.
func composeAction(actor, recipient, text string, known []string) (notice, canonicalRecipient string, mentions []string) {
	notice = actor + " " + text
	if recipient == "" {
		return notice, "", extractMentions(notice, known)
	}
	canonicalRecipient = recipient
	for _, name := range known {
		if strings.EqualFold(name, recipient) {
			canonicalRecipient = name
			break
		}
	}
	mentioned := false
	for _, m := range extractMentions(text, known) {
		if strings.EqualFold(m, recipient) {
			mentioned = true
			break
		}
	}
	if !mentioned {
		notice += " @" + canonicalRecipient
	}
	mentions = []string{canonicalRecipient}
	for _, m := range extractMentions(notice, known) {
		if !strings.EqualFold(m, canonicalRecipient) {
			mentions = append(mentions, m)
		}
	}
	return notice, canonicalRecipient, mentions
}

func (s *Server) handleBye(w http.ResponseWriter, r *http.Request) {
	var req sessionRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	err := s.store.Bye(r.Context(), req.Username, req.Token)
	switch {
	case errors.Is(err, ErrUnauthorized):
		writeError(w, http.StatusUnauthorized, err.Error())
		return
	case err != nil:
		log.Printf("bye: %q failed: %v", req.Username, err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	log.Printf("bye: %q left", req.Username)
	w.WriteHeader(http.StatusNoContent)
}

// apiMethods lists the single method each API route accepts, so that a
// request with the wrong method gets a 405 rather than falling through to the
// static file server.
var apiMethods = map[string]string{
	"/api/chat/hello":   http.MethodPost,
	"/api/chat":         http.MethodPost,
	"/api/action":       http.MethodPost,
	"/api/chat/end":     http.MethodPost,
	"/api/chat/bye":     http.MethodPost,
	"/api/openapi.yaml": http.MethodGet,
}

// handleAPIFallback answers API requests that no route matched.
func (s *Server) handleAPIFallback(w http.ResponseWriter, r *http.Request) {
	if method, ok := apiMethods[r.URL.Path]; ok {
		w.Header().Set("Allow", method)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed; use "+method)
		return
	}
	writeError(w, http.StatusNotFound, "no such API endpoint; see /api/openapi.yaml")
}

// handleOpenAPI serves the embedded OpenAPI description of this API.
func (s *Server) handleOpenAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Write(openAPISpec)
}

// authenticate checks the session and bumps its last-seen time. It writes an
// error response and returns false if the session is not valid.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request, sess sessionRequest) bool {
	if sess.Username == "" || sess.Token == "" {
		writeError(w, http.StatusUnauthorized, "username and token are required")
		return false
	}
	err := s.store.Touch(r.Context(), sess.Username, sess.Token, s.ttl)
	switch {
	case errors.Is(err, ErrUnauthorized):
		log.Printf("auth: rejected %q", sess.Username)
		writeError(w, http.StatusUnauthorized, err.Error())
		return false
	case err != nil:
		log.Printf("auth: %q failed: %v", sess.Username, err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return false
	}
	return true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
