package store

// SchemaVersion is the replica schema this build expects. It is published to
// peers so a mismatched pair of machines is visible rather than merely
// puzzling.
func SchemaVersion() int { return len(migrations) }

// PromptsSchema is the first schema version with saved system prompts. A node
// publishing an older one has no prompts table and silently drops the field
// from an agent record it is asked to write, so a write that names a prompt is
// refused for such a node rather than quietly honoured without it.
const PromptsSchema = 8

// ContextSizeSchema is the first schema version whose node record carries a
// context size. A node publishing an older one has no column for it and no
// peer endpoint to set it through, so a request to tune that node is refused
// with a reason rather than answered by a 404 from the far end.
const ContextSizeSchema = 10

// migrations are applied in order, once each, tracked by user_version. Append
// to this list; never edit or reorder an entry that has shipped.
//
// The shape to keep in mind while reading: every node holds a full replica of
// every room, and a message's identity is (node_id, seq) — the node that
// authored it and that node's own monotonic counter. Nothing is ever written on
// behalf of another node, so these tables only ever grow by local append or by
// idempotent insert of a replicated row.
var migrations = []string{
	// 1 — core replica
	`
-- This node's own identity, written once on first run.
CREATE TABLE local (
	id         INTEGER PRIMARY KEY CHECK (id = 1),
	node_id    TEXT NOT NULL,
	node_name  TEXT NOT NULL,
	created_at INTEGER NOT NULL
);

-- Every node known to the cluster, ourselves included. Last-writer-wins on
-- the record's own stamp, since a node is the only author of its own row.
CREATE TABLE nodes (
	node_id   TEXT PRIMARY KEY,
	name      TEXT NOT NULL,
	addr      TEXT NOT NULL DEFAULT '',
	models    TEXT NOT NULL DEFAULT '[]',
	last_seen INTEGER NOT NULL DEFAULT 0,
	updated   TEXT NOT NULL DEFAULT ''
);

CREATE TABLE rooms (
	room_id    TEXT PRIMARY KEY,
	name       TEXT NOT NULL,
	topic      TEXT NOT NULL DEFAULT '',
	state      TEXT NOT NULL DEFAULT 'open',
	created_by TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	updated    TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX rooms_by_name ON rooms (name COLLATE NOCASE);

-- wall and logical are the hybrid logical clock; the stamp's node component is
-- node_id, so it is not stored twice.
CREATE TABLE messages (
	node_id     TEXT NOT NULL,
	seq         INTEGER NOT NULL,
	room_id     TEXT NOT NULL,
	wall        INTEGER NOT NULL,
	logical     INTEGER NOT NULL,
	kind        TEXT NOT NULL DEFAULT 'chat',
	author      TEXT NOT NULL,
	author_kind TEXT NOT NULL DEFAULT 'human',
	agent_id    TEXT NOT NULL DEFAULT '',
	text        TEXT NOT NULL,
	mentions    TEXT NOT NULL DEFAULT '[]',
	recipient   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (node_id, seq)
);
-- The one read path that matters: a room's log in cluster order.
CREATE INDEX messages_in_order ON messages (room_id, wall, logical, node_id);

-- Per-origin replication progress. highest is the furthest seq held; contiguous
-- is the furthest with no gap beneath it, which is what a peer must be asked to
-- resume from. They differ whenever rows arrive out of order.
CREATE TABLE streams (
	node_id    TEXT PRIMARY KEY,
	contiguous INTEGER NOT NULL DEFAULT 0,
	highest    INTEGER NOT NULL DEFAULT 0
);

-- Who is in which room, across all nodes. Presence, not authorisation.
CREATE TABLE participants (
	room_id   TEXT NOT NULL,
	node_id   TEXT NOT NULL,
	name      TEXT NOT NULL,
	kind      TEXT NOT NULL DEFAULT 'human',
	agent_id  TEXT NOT NULL DEFAULT '',
	last_seen INTEGER NOT NULL,
	PRIMARY KEY (room_id, node_id, name)
);

-- Browser sessions. Node-local and deliberately not replicated: a token is a
-- credential for one node, and a name is unique only within the node that
-- issued it. Cluster-wide collisions are disambiguated on display.
CREATE TABLE sessions (
	token      TEXT PRIMARY KEY,
	name       TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	last_seen  INTEGER NOT NULL
);
CREATE UNIQUE INDEX sessions_by_name ON sessions (name COLLATE NOCASE);
`,
	// 2 — local arrival order
	//
	// Ordering by stamp is right for reading history, but wrong for resuming a
	// live stream: a message replicated from a node that was briefly
	// unreachable carries an older stamp than messages already delivered, so a
	// client resuming from a stamp cursor would step straight over it. Arrival
	// is this replica's own insertion counter, which only ever grows, so
	// "everything since you last looked" is expressible however late a message
	// turns up. Clients still sort by stamp; they just resume by arrival.
	`
ALTER TABLE messages ADD COLUMN arrived INTEGER NOT NULL DEFAULT 0;
UPDATE messages SET arrived = rowid;
CREATE INDEX messages_by_arrival ON messages (room_id, arrived);
CREATE INDEX messages_arrival ON messages (arrived);
`,
	// 3 — agents
	//
	// An agent is configuration, replicated like a room so that an operator on
	// any node can see and edit the whole fleet. Only the agent's home node
	// writes its row; edits from elsewhere are proxied there. That keeps the
	// authority where the hardware is and makes a write fail loudly when the
	// machine is unreachable, which is the honest answer — you cannot start a
	// model on a box you cannot reach.
	//
	// Deletion is a tombstone rather than a DELETE. A removed row would simply
	// be resurrected by the next peer that still held it.
	`
CREATE TABLE agents (
	agent_id   TEXT PRIMARY KEY,
	home_node  TEXT NOT NULL,
	room_id    TEXT NOT NULL,
	name       TEXT NOT NULL,
	model      TEXT NOT NULL,
	persona    TEXT NOT NULL DEFAULT '',
	mode       TEXT NOT NULL DEFAULT 'passive',
	enabled    INTEGER NOT NULL DEFAULT 0,
	params     TEXT NOT NULL DEFAULT '{}',
	deleted    INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	updated    TEXT NOT NULL DEFAULT ''
);
CREATE INDEX agents_by_home ON agents (home_node);
CREATE INDEX agents_by_room ON agents (room_id);
`,
	// 4 — room names are a label, not an identity
	//
	// A unique index on the name made replication impossible whenever two
	// nodes happened to hold a room of the same name: every node seeds a
	// "lounge" on first run, so two nodes started independently could never
	// exchange rooms at all, and their messages arrived for a room the other
	// end had never heard of.
	//
	// Names are a human label, exactly like a participant's. Uniqueness is now
	// enforced per node when somebody creates a room — so nobody ends up with
	// two identically named rooms of their own — and never against what a peer
	// sends, which must always be accepted.
	`
DROP INDEX rooms_by_name;
CREATE INDEX rooms_by_name ON rooms (name COLLATE NOCASE);
`,
	// 5 — what each node is running
	//
	// Machines are updated by hand, so builds drift apart. Publishing the
	// schema version turns the resulting confusion — a peer refusing records
	// for reasons that make no sense from the other end — into something an
	// operator can see and act on.
	`
ALTER TABLE nodes ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE nodes ADD COLUMN build_version TEXT NOT NULL DEFAULT '';
`,
	// 6 — saved agent descriptions
	//
	// A template is an agent without a room or a home: a name, a model, a
	// persona and the behaviour knobs, kept so an agent can be deleted and
	// rebuilt, or the same character started elsewhere, without retyping it.
	//
	// Unlike an agent it is bound to no hardware, so any node may write one
	// and copies settle last-writer-wins on the stamp, exactly as rooms do.
	// Deletion is a tombstone for the same reason an agent's is: a removed row
	// would be handed straight back by the next peer that still held it.
	`
CREATE TABLE agent_templates (
	template_id TEXT PRIMARY KEY,
	name        TEXT NOT NULL,
	model       TEXT NOT NULL DEFAULT '',
	persona     TEXT NOT NULL DEFAULT '',
	mode        TEXT NOT NULL DEFAULT 'passive',
	params      TEXT NOT NULL DEFAULT '{}',
	deleted     INTEGER NOT NULL DEFAULT 0,
	created_by  TEXT NOT NULL DEFAULT '',
	created_at  INTEGER NOT NULL,
	updated     TEXT NOT NULL DEFAULT ''
);
CREATE INDEX agent_templates_by_name ON agent_templates (name COLLATE NOCASE);
`,
	// 7 — what each node holds in memory
	//
	// Which models a machine has loaded, alongside which it has installed. An
	// operator warms a model up before starting an agent on it, or drops it
	// to get the memory back, and wants to see from any node that it took.
	`
ALTER TABLE nodes ADD COLUMN loaded TEXT NOT NULL DEFAULT '[]';
`,
	// 8 — saved system prompts
	//
	// The text that tells a model how the room works was built into the
	// binary. Wording that suits one model family confuses another, so an
	// operator may now save their own and point agents at it by id. A prompt
	// is a reference, not a copy: editing it changes every agent using it on
	// their next turn, which is the point of keeping it in one place.
	//
	// Any node writes one and copies settle last-writer-wins on the stamp,
	// as templates do; deletion is a tombstone for the same reason. Agents
	// and templates gain a column naming the prompt they use, empty for the
	// built-in, so an older build that lacks the column still takes the
	// record and simply runs the agent on the built-in text.
	`
CREATE TABLE prompts (
	prompt_id  TEXT PRIMARY KEY,
	name       TEXT NOT NULL,
	text       TEXT NOT NULL DEFAULT '',
	deleted    INTEGER NOT NULL DEFAULT 0,
	created_by TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated    TEXT NOT NULL DEFAULT ''
);
CREATE INDEX prompts_by_name ON prompts (name COLLATE NOCASE);
ALTER TABLE agents ADD COLUMN prompt TEXT NOT NULL DEFAULT '';
ALTER TABLE agent_templates ADD COLUMN prompt TEXT NOT NULL DEFAULT '';
`,
	// 9 — deleting a room destroys its transcript
	//
	// A deletion used to leave the room's messages in place, unreadable, and
	// recreating the name brought every one of them back. They cannot simply
	// be removed: a message's (node, seq) is a slot in its origin's stream,
	// and catch-up walks each stream by a single contiguous watermark that
	// assumes no gaps, so a peer that found a hole would ask for it forever.
	// Instead the rows are kept and emptied — kind 'purged', no text, no
	// author — and the room record carries the stamp of the deletion as its
	// purge boundary, so every replica erases the same history whenever it
	// hears of it: one that was offline at the time, and one that only ever
	// sees the recreated room. See store.DeleteRoom.
	`
ALTER TABLE rooms ADD COLUMN purged TEXT NOT NULL DEFAULT '';
`,
	// 10 — how much context a node's agents ask for
	//
	// The Ollama request never named a context size, so every agent ran on
	// whatever Ollama's default happened to be on that machine: the model's
	// whole window on a recent build, a fixed 4,096 tokens on older ones,
	// which the system prompt and forty messages overflow without a word.
	// The size is a property of the machine, since the memory it costs is
	// that machine's, so it lives on the node record: written only by the
	// node itself, like the rest of the record, and tuned from any node by a
	// write carried there as a model load is. Zero means "not set", which
	// keeps the old behaviour and is what every existing row reads as.
	`
ALTER TABLE nodes ADD COLUMN context_size INTEGER NOT NULL DEFAULT 0;
`,
}
