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
)

// Event is one change, as delivered to browsers over SSE and to local agents.
type Event struct {
	Kind EventKind `json:"kind"`
	Room string    `json:"room,omitempty"`
	// Cursor is the position a client that has processed this event should
	// resume from. Set on message events only; it is what makes a dropped
	// connection recoverable without re-reading the whole room.
	Cursor       string             `json:"cursor,omitempty"`
	Message      *chat.Message      `json:"message,omitempty"`
	RoomInfo     *chat.Room         `json:"room_info,omitempty"`
	Participants []chat.Participant `json:"participants,omitempty"`
}

// subBuffer is how many events a slow subscriber may fall behind by before it
// is disconnected. A browser on a wedged connection is the usual cause; it
// reconnects with its cursor and backfills, so dropping it loses nothing.
const subBuffer = 64

// Subscriber is a live feed of events. Close it when done.
type Subscriber struct {
	id   int64
	room string // "" watches every room
	ch   chan Event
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
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextSub++
	sub := &Subscriber{id: s.nextSub, room: roomID, ch: make(chan Event, subBuffer), svc: s}
	s.subs[sub.id] = sub
	return sub
}

// Events is the channel to read from. It is closed when the subscriber is
// closed or cut off for lagging.
func (sub *Subscriber) Events() <-chan Event { return sub.ch }

// Lagged reports whether this subscriber was disconnected for falling behind.
// A reader that sees a closed channel should check it: true means events were
// missed and the cursor must be replayed, false means a clean shutdown.
func (sub *Subscriber) Lagged() bool { return sub.lagged.Load() }

// Close unsubscribes. It is safe to call more than once.
func (sub *Subscriber) Close() {
	sub.closeOnce.Do(func() {
		sub.svc.mu.Lock()
		delete(sub.svc.subs, sub.id)
		sub.svc.mu.Unlock()
		close(sub.ch)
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
