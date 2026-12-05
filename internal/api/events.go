package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
	"chatagents/internal/room"
)

const (
	// heartbeat keeps proxies and browsers from deciding an idle stream is
	// dead. It is a comment line, which SSE readers ignore.
	heartbeat = 20 * time.Second
	// reconnectMs is the delay the browser should wait before reconnecting.
	reconnectMs = 2000
)

// handleEvents streams a room's events as Server-Sent Events.
//
// SSE rather than WebSocket because the traffic is one-way — clients post over
// ordinary HTTP — and because browsers reconnect automatically and replay
// Last-Event-ID for us, which makes recovery from a dropped connection a
// property of the transport rather than something to hand-roll.
//
// The subscription is opened before the backfill is read, so a message posted
// midway through cannot fall into the gap between "history" and "live". That
// makes some overlap possible instead, which is resolved by remembering the
// furthest sequence number already sent for each origin node: a node's own
// stamps increase monotonically, so within one node's stream sequence order and
// stamp order are the same, and anything at or below that mark has been sent.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.svc.Room(r.Context(), id); err != nil {
		s.failErr(w, err)
		return
	}

	// A reconnecting browser replays its last event id; a fresh one may ask
	// for a position explicitly, and the default is the whole history.
	resume := r.Header.Get("Last-Event-ID")
	if resume == "" {
		resume = r.URL.Query().Get("after")
	}
	after, err := hlc.ParseStamp(resume)
	if err != nil {
		fail(w, http.StatusBadRequest, "invalid resume position: "+err.Error())
		return
	}

	sub := s.svc.Subscribe(id)
	defer sub.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	// Ask nginx and friends not to buffer, which would defeat the point.
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	if _, err := fmt.Fprintf(w, "retry: %d\n\n", reconnectMs); err != nil {
		return
	}
	rc.Flush()
	s.log.Debug("event stream opened", "room", id, "from", r.RemoteAddr, "after", after)

	sentSeq := map[string]int64{}
	cursor := after
	for {
		msgs, err := s.svc.Messages(r.Context(), id, cursor, chat.PageSize)
		if err != nil {
			s.log.Error("backfilling event stream", "room", id, "err", err)
			return
		}
		for _, m := range msgs {
			if !writeEvent(w, rc, room.Event{
				Kind: room.EventMessage, Room: id, Message: &m, Cursor: m.Cursor(),
			}) {
				return
			}
			sentSeq[m.Node] = max(sentSeq[m.Node], m.Seq)
			cursor = m.Stamp
		}
		if len(msgs) < chat.PageSize {
			break
		}
	}

	// A fresh client needs to know who is here; presence is published as a
	// whole list, so one snapshot is enough to be correct.
	if people, err := s.svc.Participants(r.Context(), id); err == nil {
		if !writeEvent(w, rc, room.Event{Kind: room.EventPresence, Room: id, Participants: people}) {
			return
		}
	}

	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			rc.Flush()
		case ev, ok := <-sub.Events():
			if !ok {
				// Closed because this reader could not keep up: tell it to
				// start again rather than let it believe it is current.
				if sub.Lagged() {
					writeRaw(w, rc, "resync", `{"kind":"resync"}`, "")
				}
				return
			}
			if m := ev.Message; m != nil {
				if m.Seq <= sentSeq[m.Node] {
					continue // already delivered during backfill
				}
				sentSeq[m.Node] = m.Seq
			}
			if !writeEvent(w, rc, ev) {
				return
			}
		}
	}
}

// writeEvent sends one event, reporting false if the connection has gone.
func writeEvent(w io.Writer, rc *http.ResponseController, ev room.Event) bool {
	body, err := json.Marshal(ev)
	if err != nil {
		return false
	}
	return writeRaw(w, rc, string(ev.Kind), string(body), ev.Cursor)
}

// writeRaw emits one SSE frame. The id field is what the browser replays as
// Last-Event-ID, so only events with a meaningful position carry one.
func writeRaw(w io.Writer, rc *http.ResponseController, event, data, id string) bool {
	if id != "" {
		if _, err := fmt.Fprintf(w, "id: %s\n", id); err != nil {
			return false
		}
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
		return false
	}
	rc.Flush()
	return true
}
