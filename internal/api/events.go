package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"chatagents/internal/chat"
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
// The resume position is this replica's arrival number, not the message stamp
// the transcript is ordered by. The distinction is the whole point: a message
// replicated from a node that was briefly unreachable carries a stamp older
// than messages already delivered, so a reader resuming from a stamp would step
// straight over it and never learn it existed. Arrival only ever grows, so
// resuming from it cannot skip anything, and the reader sorts by stamp to put
// the late message in its proper place.
//
// The subscription opens before the backfill is read, so a message posted
// midway cannot fall into the gap between history and live. That makes overlap
// possible instead, which the same arrival number resolves: anything at or
// below what has already been sent is dropped.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.svc.Room(r.Context(), id); err != nil {
		s.failErr(w, err)
		return
	}

	// A reconnecting browser replays its last event id; a fresh one may name a
	// position explicitly, and the default is the whole history.
	resume := r.Header.Get("Last-Event-ID")
	if resume == "" {
		resume = r.URL.Query().Get("after")
	}
	var after int64
	if resume != "" {
		var err error
		if after, err = strconv.ParseInt(resume, 10, 64); err != nil || after < 0 {
			fail(w, http.StatusBadRequest, "invalid resume position: want a non-negative arrival number")
			return
		}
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

	sent := after
	for {
		msgs, err := s.svc.MessagesByArrival(r.Context(), id, sent, chat.PageSize)
		if err != nil {
			s.log.Error("backfilling event stream", "room", id, "err", err)
			return
		}
		for _, m := range msgs {
			if !writeEvent(w, rc, room.Event{
				Kind: room.EventMessage, Room: id, Message: &m, Arrived: m.Arrived,
			}) {
				return
			}
			sent = m.Arrived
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
		case <-sub.Done():
			// Ended because this reader could not keep up: tell it to start
			// again rather than let it believe it is current.
			if sub.Lagged() {
				writeRaw(w, rc, "resync", `{"kind":"resync"}`, "")
			}
			return
		case ev := <-sub.Events():
			if ev.Message != nil {
				if ev.Arrived <= sent {
					continue // already delivered during backfill
				}
				sent = ev.Arrived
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
	var id string
	if ev.Arrived > 0 {
		id = strconv.FormatInt(ev.Arrived, 10)
	}
	return writeRaw(w, rc, string(ev.Kind), string(body), id)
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
