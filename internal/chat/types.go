// Package chat holds the domain types shared by the replica, the HTTP API, the
// peer protocol and the agent runtime, plus the mention rules that go with
// them. It depends on nothing but the clock, so every other package can import
// it without circling back.
package chat

import (
	"errors"
	"regexp"
	"runtime/debug"
	"time"

	"unumara/internal/hlc"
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
	// KindPurged is a message whose content has been destroyed because its
	// room was deleted. The row survives because its (node, seq) is a slot in
	// its origin's stream, and catch-up assumes every stream is gapless; what
	// it said and who said it are gone. No read of a room returns one — only
	// replication ever sees them. See store.DeleteRoom.
	KindPurged Kind = "purged"
)

// AuthorKind distinguishes who is speaking, so a client can style an agent
// differently from a person and an agent can be told which turns were its own.
type AuthorKind string

const (
	// AuthorHuman is a person with a browser session.
	AuthorHuman AuthorKind = "human"
	// AuthorAgent is an LLM participant this cluster runs: it has an agent
	// record, a home node and a supervisor, and takes its turns by the floor
	// rules.
	AuthorAgent AuthorKind = "agent"
	// AuthorSystem is the room talking about itself.
	AuthorSystem AuthorKind = "system"
	// AuthorExternal is a participant that joined over MCP — a coding agent,
	// most likely — bringing its own loop. It holds a session exactly as a
	// browser does, but it is not a person, and calling it one would mislead
	// anyone watching a room whose point is how people and models interact.
	// Nor is it an agent in this cluster's sense: nothing here runs it, it
	// has no home node, and the floor does not queue it. It is stored as
	// free text, so a build from before the kind existed takes the record and
	// shows it as it would a person.
	AuthorExternal AuthorKind = "external"
)

// SystemAuthor is the reserved display name for room notices. No session may
// claim it.
const SystemAuthor = "system"

// RoomState is a room's lifecycle. Unlike the switch this replaces, closing is
// reversible: closed rooms refuse posts but can be reopened, and archiving is
// for getting a finished transcript out of the way. Deleting is the one
// irreversible step, and takes the room out of every list on every node.
type RoomState string

const (
	RoomOpen     RoomState = "open"
	RoomClosed   RoomState = "closed"
	RoomArchived RoomState = "archived"
	// RoomDeleted is a tombstone. A room is replicated to every node, so a
	// removed row would be handed straight back by the next peer that still
	// held it; instead the record stays, marked, and settles on its stamp
	// like any other room change. It is a state rather than a separate flag
	// so that a node running an older build still takes the record and, at
	// worst, shows a room it cannot post to.
	RoomDeleted RoomState = "deleted"
)

// Valid reports whether s is a known state.
func (s RoomState) Valid() bool {
	switch s {
	case RoomOpen, RoomClosed, RoomArchived, RoomDeleted:
		return true
	}
	return false
}

// Accepts reports whether the room takes new messages in this state.
func (s RoomState) Accepts() bool { return s == RoomOpen }

// Gone reports whether the room has been deleted. Nothing is read from or
// written to a room in this state; it exists only to be replicated.
func (s RoomState) Gone() bool { return s == RoomDeleted }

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

// Draft is the text an agent has generated so far for a message it has not
// yet posted. It is not a message: it has no (node, seq) identity, no stamp,
// and is neither stored nor replicated. It exists so a reader on the agent's
// own node can watch the reply being composed instead of waiting out the
// silence. An empty Text means the draft was abandoned — the agent passed,
// failed, or only acted — and whatever was shown for it should be removed.
type Draft struct {
	Room    string `json:"room"`
	AgentID string `json:"agent_id"`
	Author  string `json:"author"`
	Text    string `json:"text"`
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
	// Purged is the stamp of the room's most recent deletion. Every message
	// stamped before it has been destroyed on every replica (see
	// store.DeleteRoom), and a recreated room carries it forward so that a
	// node which only ever hears of the new room still erases the old one's
	// transcript. It only advances: a record without one, from a build that
	// predates the field, cannot move it back. Zero for a room never deleted.
	Purged hlc.Stamp `json:"purged,omitzero"`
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
	ID     string   `json:"id"`
	Name   string   `json:"name"`
	Addr   string   `json:"addr,omitempty"`
	Models []string `json:"models"`
	// Loaded is the subset of Models held in memory right now. It is
	// published so an operator can warm a model up on the machine with the
	// GPU and see from any node that it took, or drop one to get the memory
	// back. Only the names travel: how long each has left changes with every
	// use, and republishing a node record for that would be chatter.
	Loaded []string `json:"loaded"`
	// ContextSize is the context window, in tokens, that every agent this
	// node runs asks Ollama for (`num_ctx`). Zero sends nothing and leaves
	// the size to Ollama, which is what happened before the field existed.
	//
	// It is a property of the machine, not of an agent: the memory the window
	// costs is this node's, and one operator tunes it for the hardware they
	// have. Only the node itself writes it, like the rest of its record; a
	// change made elsewhere is carried here, as a model load is.
	ContextSize int       `json:"context_size,omitempty"`
	LastSeen    time.Time `json:"last_seen"`
	Updated     hlc.Stamp `json:"updated"`
	// Schema is the replica schema version the node is running.
	//
	// Nodes are separate machines updated by hand, so they will sometimes run
	// different builds. A difference here predicts exactly the failures that
	// are otherwise baffling — a peer rejecting records it has no column for,
	// or enforcing a constraint the other end has dropped — so it is published
	// and compared rather than left to be inferred from odd behaviour.
	Schema int `json:"schema,omitempty"`
	// Version identifies the build, for an operator to compare.
	Version string `json:"version,omitempty"`
	// Self marks this node's own record.
	Self bool `json:"self,omitempty"`
}

// ErrUnknownModel reports a model a node does not have installed. It lives
// here so the agent layer, which detects it, and the peer layer, which maps it
// to a status, need not import each other.
var ErrUnknownModel = errors.New("no such model on this node")

// MinContextSize is the smallest context window a node may be set to. The
// built-in system prompt alone is some 2,500 tokens, so a window below this
// cannot hold a turn and the number is a slip of the finger, not a choice;
// Ollama would take it and silently truncate the prompt from the front, which
// is to say drop the instructions and keep the chatter.
const MinContextSize = 1024

// ValidContextSize reports whether n is an acceptable ContextSize: zero for
// Ollama's default, or a window large enough to be meant.
func ValidContextSize(n int) bool { return n == 0 || n >= MinContextSize }

// Identity is a node's own name and permanent id. The id is minted on first
// run and never changes; the name is the operator-facing label and may be
// changed freely, since nothing in the cluster keys off it.
type Identity struct {
	NodeID string `json:"node_id"`
	Name   string `json:"name"`
}

// AgentMode is how an agent behaves when the room goes quiet.
type AgentMode string

const (
	// ModePassive lets conversations end: the agent speaks only in response.
	ModePassive AgentMode = "passive"
	// ModeAssertive pursues a point and may follow up unprompted after a
	// stretch of silence.
	ModeAssertive AgentMode = "assertive"
)

// Valid reports whether m is a known mode.
func (m AgentMode) Valid() bool { return m == ModePassive || m == ModeAssertive }

// AgentParams are the knobs on an agent's behaviour. Durations are seconds so
// that the value a client sends is the value stored, with no unit to misread.
type AgentParams struct {
	// Temperature is the model's sampling temperature.
	Temperature float64 `json:"temperature"`
	// CooldownSeconds is the least time between the agent's own messages.
	CooldownSeconds int `json:"cooldown_seconds"`
	// History is how many recent messages are given to the model as context.
	History int `json:"history"`
	// SilenceSeconds is how long an assertive agent waits before following up
	// unprompted.
	SilenceSeconds int `json:"silence_seconds"`
	// MaxFollowups caps consecutive unprompted turns before the agent waits
	// for somebody else to speak.
	MaxFollowups int `json:"max_followups"`
	// Greet makes the agent say hello when it joins.
	Greet bool `json:"greet"`
}

// DefaultAgentParams are sensible starting values.
func DefaultAgentParams() AgentParams {
	return AgentParams{
		Temperature:     0.8,
		CooldownSeconds: 4,
		History:         40,
		SilenceSeconds:  45,
		MaxFollowups:    2,
		Greet:           true,
	}
}

// Cooldown, Silence and friends convert the stored seconds to durations.
func (p AgentParams) Cooldown() time.Duration {
	return time.Duration(max(p.CooldownSeconds, 0)) * time.Second
}

func (p AgentParams) Silence() time.Duration {
	return time.Duration(max(p.SilenceSeconds, 1)) * time.Second
}

// Agent is an LLM participant: configuration, replicated across the cluster.
//
// Home is the node that runs it, and the only node that writes this record.
// Everything else about an agent — which room it is in, which model it uses,
// how it behaves — can be changed from any node, with the write proxied to its
// home.
type Agent struct {
	ID   string `json:"id"`
	Home string `json:"home"`
	// Room is where the agent takes part, or "" for nowhere: an agent is
	// created and configured apart from any room and seated in one when it
	// is wanted there. One with no room is held as configuration alone and
	// is not run.
	Room    string `json:"room"`
	Name    string `json:"name"`
	Model   string `json:"model"`
	Persona string `json:"persona,omitempty"`
	// Prompt is the id of a saved system prompt that replaces the built-in
	// one, or empty for the built-in. A reference rather than a copy, so an
	// operator can tune the wording while agents run and see the effect on
	// their next turn; the runner reads the text afresh each time.
	Prompt  string      `json:"prompt,omitempty"`
	Mode    AgentMode   `json:"mode"`
	Enabled bool        `json:"enabled"`
	Params  AgentParams `json:"params"`
	// Deleted is a tombstone. Removing the row outright would let the next
	// peer that still held it resurrect the agent.
	Deleted   bool      `json:"deleted,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	Updated   hlc.Stamp `json:"updated"`
}

// AgentTemplate is a saved description of an agent: everything about one
// except where it lives. It carries no room and no home node, so the same
// description can be used to start an agent in any room on any machine, and
// an agent can be deleted and rebuilt later from the description it was made
// from rather than from memory.
//
// Templates are not tied to hardware the way agents are, so any node may
// write one; replicas settle last-writer-wins on Updated, as rooms do. Model
// is kept because it is usually what the operator wants again, but it is a
// preference rather than a requirement: a node that lacks it leaves the
// choice to whoever is creating the agent.
type AgentTemplate struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Model   string `json:"model,omitempty"`
	Persona string `json:"persona,omitempty"`
	// Prompt is the saved system prompt an agent built from the template
	// uses, by id; empty for the built-in.
	Prompt string      `json:"prompt,omitempty"`
	Mode   AgentMode   `json:"mode"`
	Params AgentParams `json:"params"`
	// Deleted is a tombstone, for the same reason an agent's is.
	Deleted bool `json:"deleted,omitempty"`
	// CreatedBy is the node the template was first saved on.
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
	Updated   hlc.Stamp `json:"updated"`
}

// Prompt is a saved system prompt: the text that tells a model how the room
// works, offered by an operator in place of the one built into the binary.
//
// It is kept apart from the persona on purpose. The persona is who an agent
// is; the system prompt is the protocol every agent follows — how messages
// are shown, how to address people, when to stay silent — and the wording
// that suits one model family confuses another. Keeping the protocol text as
// its own record lets one wording serve many agents and be tuned in one place.
//
// Text may use placeholders, which the agent runtime fills in: {{name}},
// {{here}}, {{max_chars}}, {{pass}}, {{mode}}, {{actions}} and {{persona}}.
// The actions and persona sections are appended if their placeholders are
// absent, so a prompt that forgets them still produces a working agent.
//
// Like a template, a prompt describes no hardware, so any node may write one
// and copies settle last-writer-wins on Updated.
type Prompt struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Text string `json:"text"`
	// Deleted is a tombstone, for the same reason a template's is.
	Deleted bool `json:"deleted,omitempty"`
	// CreatedBy is the node the prompt was first saved on.
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
	Updated   hlc.Stamp `json:"updated"`
}

// AgentRunState is what a running agent is doing right now. It is live status
// rather than configuration, so it is reported by the node running the agent
// and is not replicated.
type AgentRunState string

const (
	// RunStopped means the agent is configured but not running.
	RunStopped AgentRunState = "stopped"
	// RunIdle means it is listening and has nothing to say.
	RunIdle AgentRunState = "idle"
	// RunThinking means the model is generating.
	RunThinking AgentRunState = "thinking"
	// RunError means the last attempt failed; the agent keeps trying.
	RunError AgentRunState = "error"
	// RunRemote means this node does not run the agent, so cannot say.
	RunRemote AgentRunState = "remote"
)

// AgentStatus pairs an agent's configuration with what it is doing.
type AgentStatus struct {
	Agent Agent         `json:"agent"`
	State AgentRunState `json:"state"`
	// LastError is the most recent failure, if any. Kept so a misconfigured
	// model or an unreachable Ollama is visible in the UI rather than only in
	// a log on another machine.
	LastError string     `json:"last_error,omitempty"`
	LastSpoke *time.Time `json:"last_spoke,omitempty"`
	// Turns counts how many times the agent has spoken since it started.
	Turns int `json:"turns"`
	// Waiting is why the agent is holding back, when it is — waiting its turn,
	// or for a person to break up an exchange that has gone on too long. An
	// agent being quiet on purpose should not look like one that has stalled.
	Waiting string `json:"waiting,omitempty"`
}

// release is the tag a release build was made from, set by the Makefile with
// -ldflags -X. Empty in a plain `go build`, which is then described by its
// revision alone.
var release string

// Version reports this build, taken from the version control stamp the Go
// toolchain embeds and, in a release build, the tag. It is for an operator to
// compare between machines; nothing behaves differently because of it.
func Version() string {
	v := revision()
	if release != "" {
		v = release + " (" + v + ")"
	}
	return v
}

func revision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	var revision, modified string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			revision = s.Value
		case "vcs.modified":
			if s.Value == "true" {
				modified = "-dirty"
			}
		}
	}
	if revision == "" {
		return "devel"
	}
	if len(revision) > 12 {
		revision = revision[:12]
	}
	return revision + modified
}
