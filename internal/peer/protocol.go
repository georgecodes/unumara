// Package peer federates nodes into one cluster.
//
// The shape of it: every node dials every peer it knows about and keeps a
// full-duplex link open — it subscribes to that peer's event stream and pushes
// its own changes down the same link. Nothing elects a leader, nothing
// negotiates who owns a link, and both ends of a pair may dial each other.
// That is deliberate. Message identity is (node, seq), so a message delivered
// twice is stored once, which makes every redundant path in the mesh free and
// every missing one survivable: point node C at node A and it will learn about
// B without anyone configuring it.
//
// What stops a message circling forever is the same dedup: a node publishes
// only what was new to it, so the second lap finds nothing to forward. Links
// also decline to send an envelope back to the peer they learned it from,
// which keeps the common case from making a wasted round trip.
package peer

import (
	"chatagents/internal/chat"
	"chatagents/internal/store"
)

// EnvelopeKind is what a replicated envelope carries.
type EnvelopeKind string

const (
	// KindMessage is one entry in a room's log.
	KindMessage EnvelopeKind = "message"
	// KindRoom is a room record, settled last-writer-wins on its stamp.
	KindRoom EnvelopeKind = "room"
	// KindNode is a node record: its name, address and local models.
	KindNode EnvelopeKind = "node"
	// KindPresence is the complete set of participants one node has in one
	// room, which replaces rather than merges.
	KindPresence EnvelopeKind = "presence"
	// KindAgent is an agent's configuration, settled like a room. Only its
	// home node writes one, so the rule only ever discards a stale copy.
	KindAgent EnvelopeKind = "agent"
	// KindTemplate is a saved agent description, settled like a room: any
	// node may write one, last writer wins.
	KindTemplate EnvelopeKind = "template"
	// KindPrompt is a saved system prompt, settled like a template.
	KindPrompt EnvelopeKind = "prompt"
)

// Envelope is one unit of replicated state. Exactly one field is set.
type Envelope struct {
	Kind     EnvelopeKind        `json:"kind"`
	Message  *chat.Message       `json:"message,omitempty"`
	Room     *chat.Room          `json:"room,omitempty"`
	Node     *chat.Node          `json:"node,omitempty"`
	Presence *PresenceState      `json:"presence,omitempty"`
	Agent    *chat.Agent         `json:"agent,omitempty"`
	Template *chat.AgentTemplate `json:"template,omitempty"`
	Prompt   *chat.Prompt        `json:"prompt,omitempty"`
}

// PresenceState is who a node has in a room, as that node sees it.
type PresenceState struct {
	Node         string             `json:"node"`
	Room         string             `json:"room"`
	Participants []chat.Participant `json:"participants"`
}

// Hello is the greeting both ends of a link exchange. It is deliberately
// chatty: identity, the peers each side knows, every room, and replication
// watermarks all arrive in one round trip, so a link is useful immediately
// rather than after several negotiating steps.
type Hello struct {
	// Node is the greeter's own record.
	Node chat.Node `json:"node"`
	// Peers are addresses the greeter knows of, so the other end can learn
	// about nodes it was never told about. This is the whole of the discovery
	// mechanism.
	Peers []string `json:"peers"`
	// Rooms is every room the greeter holds.
	Rooms []chat.Room `json:"rooms"`
	// Streams is how far the greeter has got with each origin node, so the
	// other end knows what to send without being asked twice.
	Streams map[string]store.Stream `json:"streams"`
}

// SyncRequest asks a peer for everything it holds beyond the given watermarks.
type SyncRequest struct {
	// Have maps an origin node id to the highest contiguous sequence number
	// the requester holds for it. A peer answers with what comes after.
	//
	// Contiguous, not highest: if sequence 2 was lost in flight and 3 and 4
	// arrived, resuming from 4 would leave the hole in place forever.
	Have map[string]int64 `json:"have"`
	// Limit bounds messages in the reply; metadata is additional. Zero means
	// the server's default.
	Limit int `json:"limit"`
}

// SyncResponse is metadata plus a bounded batch of missing messages.
type SyncResponse struct {
	Envelopes []Envelope `json:"envelopes"`
	// More is true when the batch hit its limit, so the requester should ask
	// again rather than assume it has caught up.
	More bool `json:"more"`
}
