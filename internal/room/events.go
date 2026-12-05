package room

import (
	"context"
	"sync"
	"sync/atomic"

	"chatagents/internal/chat"
)

// EventKind is what happened.
type EventKind string

const (
	// EventMessage carries a newly appended message.
	EventMessage EventKind = "message"
	// EventRoom carries changed room metadata.
	EventRoom EventKind = "room"
	// EventPresence carries the room's current participant list.
	EventPresence EventKind = "presence"
	// EventAgent carries a changed agent record. The supervisor watches for
	// these so a configuration change takes effect at once rather than at the
	// next sweep — including one made on another node.
	EventAgent EventKind = "agent"
	// EventNode carries a changed node record: its name, address or local
	// model inventory. Without this, a node's models would only reach its
	// peers at the next greeting, and a model picker on another machine would
	// sit empty until something reconnected.
	EventNode EventKind = "node"
	// EventTemplate carries a changed agent template. It belongs to no room,
	// so only whole-service subscribers — peer links — hear it; a browser
	// re-reads the list when it opens the panel.
	EventTemplate EventKind = "template"
	// EventPrompt carries a changed saved system prompt. Like a template it
	// belongs to no room, so only peer links hear it.
	EventPrompt EventKind = "prompt"
	// EventDraft carries the text an agent has generated so far. It is
	// ephemeral: nothing is written, nothing is replicated, and a subscriber
	// that misses one has missed nothing, because the message it was a draft
	// of arrives as an ordinary EventMessage. It carries no arrival number,
	// so it never moves a reader's resume position. Peer links drop it, so a
	// remote agent is seen composing only on its own node.
	EventDraft EventKind = "draft"
)

// Event is one change, as delivered to browsers over SSE and to local agents.
type Event struct {
	Kind EventKind `json:"kind"`
	Room string    `json:"room,omitempty"`
	// Arrived is the position a reader resumes from, set on message events.
	//
	// It is this replica's arrival number rather than the message's stamp,
	// because a message replicated late carries an old stamp: a reader
	// resuming from a stamp would step over it and never see it. Arrival only
	// grows, so "everything since you last looked" always includes it. The
	// number means nothing on another node, so it travels as the SSE id rather
	// than in the event body.
	Arrived      int64               `json:"-"`
	Message      *chat.Message       `json:"message,omitempty"`
	RoomInfo     *chat.Room          `json:"room_info,omitempty"`
	AgentInfo    *chat.Agent         `json:"agent_info,omitempty"`
	NodeInfo     *chat.Node          `json:"node_info,omitempty"`
	TemplateInfo *chat.AgentTemplate `json:"template_info,omitempty"`
	PromptInfo   *chat.Prompt        `json:"prompt_info,omitempty"`
	Draft        *chat.Draft         `json:"draft,omitempty"`
	Participants []chat.Participant  `json:"participants,omitempty"`
	// From is the id of the peer node this change was learned from, empty when
	// it originated here. A peer link skips what it would be sending straight
	// back to its source, which stops every message bouncing once off each
	// peer before dedup quietly discards it.
	From string `json:"-"`
}

// subBuffer is how many events a slow subscriber may fall behind by before it
// is disconnected. A browser on a wedged connection is the usual cause; it
// reconnects with its cursor and backfills, so dropping it loses nothing.
const subBuffer = 64

// Subscriber is a live feed of events. Close it when done.
//
// The event channel is deliberately never closed. Closing it would race with
// delivery — publish copies the subscriber list, releases the lock and then
// sends, so a subscriber closed in between would be sent on after the close
// and panic, taking the whole node down because a browser tab shut at the
// wrong moment. Instead, done is closed and the channel is simply abandoned;
// sending to a buffered channel nobody will read is harmless.
type Subscriber struct {
	id   int64
	room string // "" watches every room
	ch   chan Event
	done chan struct{}
	svc  *Service

	closeOnce sync.Once
	// lagged records that the subscriber could not keep up and was cut off,
	// so the reader knows to resync from its cursor rather than assume it saw
	// everything.
	lagged atomic.Bool
}

// Subscribe returns a feed of events. Pass a room id to watch one room, or ""
// to watch them all.
func (s *Service) Subscribe(roomID string) *Subscriber {
	return s.SubscribeBuffered(roomID, subBuffer)
}

// SubscribeBuffered is Subscribe with an explicit buffer depth.
//
// A peer link wants a deeper buffer than a browser: being cut off costs it a
// full catch-up, and a node working through a backlog after a netsplit
// legitimately has a lot in flight. A browser, by contrast, is cheap to drop
// and tell to reload.
func (s *Service) SubscribeBuffered(roomID string, buffer int) *Subscriber {
	if buffer <= 0 {
		buffer = subBuffer
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextSub++
	sub := &Subscriber{
		id: s.nextSub, room: roomID,
		ch: make(chan Event, buffer), done: make(chan struct{}), svc: s,
	}
	s.subs[sub.id] = sub
	return sub
}

// Events is the channel to read from. A reader must also watch Done: the
// channel is never closed, so a read on it alone would block forever once the
// subscription ends.
func (sub *Subscriber) Events() <-chan Event { return sub.ch }

// Done is closed when the subscription ends, whether because the reader closed
// it or because it was cut off for lagging. Check Lagged to tell those apart.
func (sub *Subscriber) Done() <-chan struct{} { return sub.done }

// Lagged reports whether this subscriber was disconnected for falling behind.
// A reader whose Done channel closes should check it: true means events were
// missed and the position must be replayed, false means a clean shutdown.
func (sub *Subscriber) Lagged() bool { return sub.lagged.Load() }

// Close unsubscribes. It is safe to call more than once.
func (sub *Subscriber) Close() {
	sub.closeOnce.Do(func() {
		sub.svc.mu.Lock()
		delete(sub.svc.subs, sub.id)
		sub.svc.mu.Unlock()
		close(sub.done)
	})
}

// publish delivers an event to every interested subscriber. Delivery never
// blocks: a subscriber that has filled its buffer is cut off instead, because
// one stalled browser must not be able to hold up the room for everyone else.
func (s *Service) publish(ev Event) {
	s.mu.Lock()
	targets := make([]*Subscriber, 0, len(s.subs))
	for _, sub := range s.subs {
		if sub.room == "" || sub.room == ev.Room {
			targets = append(targets, sub)
		}
	}
	s.mu.Unlock()

	for _, sub := range targets {
		// Skip one that has already gone, so a dead subscriber's buffer is
		// not filled pointlessly. Losing this race is harmless: the channel
		// is never closed, so the send cannot fail.
		select {
		case <-sub.done:
			continue
		default:
		}
		select {
		case sub.ch <- ev:
		default:
			sub.lagged.Store(true)
			s.log.Warn("subscriber fell behind and was disconnected", "room", sub.room)
			sub.Close()
		}
	}
}

// publishPresence sends the room's current participant list. Presence is
// published as the whole list rather than as joins and departures so that a
// client which missed an event still converges on the right set.
func (s *Service) publishPresence(ctx context.Context, roomID string) {
	participants, err := s.store.Participants(ctx, roomID, s.ttl)
	if err != nil {
		s.log.Error("load participants for presence event", "room", roomID, "err", err)
		return
	}
	s.publish(Event{Kind: EventPresence, Room: roomID, Participants: participants})
}

// PublishDraft tells the room's subscribers what an agent has written so far.
//
// This is the one event that bypasses the log on purpose. A draft is not a
// message — it has no identity and may never be posted — so it is handed to
// subscribers and forgotten. Callers send an empty Text when the draft is
// abandoned, so a client can take the tentative line down.
func (s *Service) PublishDraft(d chat.Draft) {
	s.publish(Event{Kind: EventDraft, Room: d.Room, Draft: &d})
}
