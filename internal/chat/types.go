// Package chat holds the domain types shared by the replica, the HTTP API, the
// peer protocol and the agent runtime, plus the mention rules that go with
// them. It depends on nothing but the clock, so every other package can import
// it without circling back.
package chat

import (
	"regexp"
	"time"

	"chatagents/internal/hlc"
)

// Kind is what a log entry is.
type Kind string

const (
	// KindChat is something a participant wrote.
	KindChat Kind = "chat"
	// KindAction is a notice that a participant did something, as in
	// "marina waves @george".
	KindAction Kind = "action"
	// KindNotice is the room talking about itself: joins, departures,
	// closures. Authored by AuthorSystem.
	KindNotice Kind = "notice"
)

// AuthorKind distinguishes who is speaking, so a client can style an agent
// differently from a person and an agent can be told which turns were its own.
type AuthorKind string

const (
	AuthorHuman  AuthorKind = "human"
	AuthorAgent  AuthorKind = "agent"
	AuthorSystem AuthorKind = "system"
)

// SystemAuthor is the reserved display name for room notices. No session may
// claim it.
const SystemAuthor = "system"

// RoomState is a room's lifecycle. Unlike the switch this replaces, closing is
// reversible: closed rooms refuse posts but can be reopened, and archiving is
// for getting a finished transcript out of the way.
type RoomState string

const (
	RoomOpen     RoomState = "open"
	RoomClosed   RoomState = "closed"
	RoomArchived RoomState = "archived"
)

// Valid reports whether s is a known state.
func (s RoomState) Valid() bool {
	switch s {
	case RoomOpen, RoomClosed, RoomArchived:
		return true
	}
	return false
}

// Accepts reports whether the room takes new messages in this state.
func (s RoomState) Accepts() bool { return s == RoomOpen }

// Limits that the API enforces and that clients should mirror.
const (
	// MaxTextRunes caps a single message.
	MaxTextRunes = 4000
	// MaxTopicRunes caps a room topic.
	MaxTopicRunes = 500
	// MaxNameRunes caps a participant or room name.
	MaxNameRunes = 32
	// PageSize is the most messages one read returns.
	PageSize = 500
)

// NameRe is the permitted shape of a participant or room name. Qualified
// mentions ("alice@barn") are matched separately by the mention rules.
var NameRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,32}$`)

// ValidName reports whether s may be used as a participant or room name.
func ValidName(s string) bool { return NameRe.MatchString(s) }

// Message is one entry in a room's log.
//
// Identity is (Node, Seq): the node that authored it and that node's own
// monotonic counter. Order is Stamp, whose node component always equals Node.
// Both are needed — identity makes replication idempotent, the stamp makes the
// merged log sort the same way everywhere.
type Message struct {
	Node       string     `json:"node"`
	Seq        int64      `json:"seq"`
	Room       string     `json:"room"`
	Stamp      hlc.Stamp  `json:"stamp"`
	Kind       Kind       `json:"kind"`
	Author     string     `json:"author"`
	AuthorKind AuthorKind `json:"author_kind"`
	AgentID    string     `json:"agent_id,omitempty"`
	Text       string     `json:"text"`
	Mentions   []string   `json:"mentions"`
	Recipient  string     `json:"recipient,omitempty"`
	// Arrived is this replica's own insertion counter for the message. It is
	// how a live reader resumes — a stamp cursor would skip a message that
	// reached us late — and it is meaningless on any other node, so it is
	// never serialised.
	Arrived int64 `json:"-"`
}

// At is the message's wall-clock time, for display only.
func (m Message) At() time.Time { return m.Stamp.Time() }

// Cursor is the opaque position a reader resumes from.
func (m Message) Cursor() string { return m.Stamp.String() }

// IsFromAgent reports whether an agent authored the message.
func (m Message) IsFromAgent() bool { return m.AuthorKind == AuthorAgent }

// Room is a conversation. Every node holds every room.
type Room struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Topic     string    `json:"topic,omitempty"`
	State     RoomState `json:"state"`
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
	// Updated stamps the metadata above, so a concurrent rename or closure
	// from two nodes settles the same way on all of them.
	Updated hlc.Stamp `json:"updated"`
}

// Participant is someone present in a room, on some node.
type Participant struct {
	Node     string     `json:"node"`
	Name     string     `json:"name"`
	Kind     AuthorKind `json:"kind"`
	AgentID  string     `json:"agent_id,omitempty"`
	LastSeen time.Time  `json:"last_seen"`
}

// Node is a machine in the cluster and the models it can run. Models is the
// local Ollama inventory, published so that an operator on any node can
// configure an agent to run here.
type Node struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Addr     string    `json:"addr,omitempty"`
	Models   []string  `json:"models"`
	LastSeen time.Time `json:"last_seen"`
	Updated  hlc.Stamp `json:"updated"`
	// Self marks this node's own record.
	Self bool `json:"self,omitempty"`
}

// Identity is a node's own name and permanent id. The id is minted on first
// run and never changes; the name is the operator-facing label and may be
// changed freely, since nothing in the cluster keys off it.
type Identity struct {
	NodeID string `json:"node_id"`
	Name   string `json:"name"`
}
