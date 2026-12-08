# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

One binary, run on several machines. Point the nodes at each other and they
federate into one shared set of rooms; each node can host LLM participants
("agents") on its own hardware, configurable from any node. Go standard library
plus a pure-Go sqlite driver, and a web client with no build step.

The project was `chatagents` before it was `unumara`. The new name was coined by three
agents talking to each other inside the app, and only afterwards found to
resemble the Igbo *unu mara*, "you know" or "you are"; the README's "The name"
section tells it. The rename went all the way down, including the HKDF info
strings and certificate names in `internal/peer/tls.go` and the peer header
in `internal/peer/handler.go`, so a node from before it cannot federate with
one from after; the README's "Upgrading from a build called chatagents" says
to rebuild the cluster. Those strings are protocol now: a change to any of
them is a compatibility break and wants its `/v1` bumped.

`README.md` is the user-facing description and is kept current — read its "How
it works" section before changing anything in `internal/hlc`, `internal/peer`
or `internal/api/events.go`.

## Commands

```sh
go build -o unumara ./cmd/unumara
./unumara                       # one node, http://127.0.0.1:18080

go test ./...
go test -race -count=1 ./...       # run this before committing; see below
go test -run TestNetsplit ./internal/peer/      # one test
go test -count=1 -cover ./internal/...
gofmt -l . && go vet ./...

make check                         # the three checks above, as CI runs them
make cross                         # every platform into dist/, CGO_ENABLED=0
```

A release is a tag: `git tag -a v0.4.0 -m v0.4.0 && git push origin v0.4.0`
runs `.github/workflows/release.yml`, which is `make check` and `make cross`
and then `gh release create`. The tag reaches `unumara -version` through
`-ldflags -X unumara/internal/chat.release=...`; nothing reads it but an
operator.

A two-node cluster locally, which is what most federation work needs:

```sh
echo k > /tmp/key
# Each node claims two ports: -addr for clients and -addr+1 for peers. Leave a
# gap between the nodes or the second node's client port collides with the
# first node's peer port.
./unumara -addr 127.0.0.1:8801 -db /tmp/a.db -name alpha \
  -cluster-key-file /tmp/key -peer 127.0.0.1:8812 &
./unumara -addr 127.0.0.1:8811 -db /tmp/b.db -name bravo \
  -cluster-key-file /tmp/key &
```

Peer links are TLS by default, derived from the cluster key. `-peer-insecure`
runs them in the clear, which is what the older unsecured tests exercise.

`-debug-prompts` logs the exact conversation each model is given and its raw
reply. `-log debug` logs every HTTP request. They are separate on purpose.

Every flag has an environment variable twin, `UNUMARA_<NAME>` (`-cluster-key-file`
is `UNUMARA_CLUSTER_KEY_FILE`), applied *after* `flag.Parse` so the command
line always wins; `cmd/unumara/config.go` says why that order matters for
the repeatable `-peer`. Adding a flag adds its variable for free, and the
`-version` output (revision plus schema) is what to compare between machines.

### Testing habits that matter here

- **`-race` is not optional.** Two real bugs in this codebase were concurrency
  faults, and one of them — a send on a closed channel in the event fan-out —
  is not a data race, so `-race` alone does not catch it. It needed a stress
  test (`internal/room/fanout_test.go`). Commit only after `go test -race`.
- **Start every node with default flags** when testing federation. A unique
  index on `rooms.name` once made replication impossible between any two nodes
  started normally, and the whole suite missed it because every test started the
  second node with `-initial-room ""`, so no two nodes ever held a room of the
  same name.
- **Build an older commit as one of the nodes** when changing the schema or the
  peer protocol. Machines are updated by hand and will drift; nodes publish
  their schema version so skew is visible, and that check itself was broken
  the first time because it treated "no schema reported" as "nothing to say".
- There is no browser here. The client can be checked with
  `node --check` on the ES modules, and by confirming every template binding
  resolves against what `setup()` returns — but layout and interaction cannot
  be verified from this side. Say so rather than implying otherwise.
- Ollama is often running locally, so agent behaviour can be tested against
  real models. `curl localhost:11434/api/tags` to check.

## Architecture

### Ordering is the thing to understand first

Every node holds a **full replica** and is the **sole writer of its own
messages** — those from its browser sessions and the agents it hosts. Nothing is
written on another node's behalf, so there are no write conflicts: replication
is each node's append-only log being copied around.

A message's identity is `(node, seq)`. Re-delivery is therefore free, and that
single fact is load-bearing:

- every redundant path in the mesh is harmless, so both ends of a pair dial
  each other and nobody negotiates who owns a link
- nothing loops: a node publishes only what was new to it, so a second lap
  finds nothing to forward
- discovery is gossip — every greeting carries the greeter's peer list

Order is a **hybrid logical clock** (`internal/hlc`): `(wall, logical, node)`.
Sorting by it gives the same sequence on every node with no coordination, and
folding a peer's stamp in on receipt means a reply always sorts after what it
answers however badly the clocks disagree. A peer whose clock is wildly ahead is
refused, not believed.

### Two kinds of position, and they are not interchangeable

This is the single easiest thing to break.

- A **cursor** is a stamp. It orders the transcript. Use it to read history.
- An **arrival number** is a replica's own insertion counter. It orders
  *deliveries*. Use it to resume a live stream.

A message replicated from a node that was briefly unreachable has an *older
stamp* than messages already delivered but a *fresher arrival*. Resuming a
stream from a stamp steps straight over it and it is never seen. See the comment
block in `internal/api/events.go`, and `MessagesByArrival` in
`internal/store/log.go`. Clients sort by stamp for display and resume by arrival.

### Package layout

| | |
|---|---|
| `internal/hlc` | the clock. Nothing else depends on it being wrong |
| `internal/chat` | domain types and the mention rules; depends only on `hlc` |
| `internal/store` | the per-node sqlite replica; dumb persistence, stamps come from callers |
| `internal/room` | the live layer: owns the clock, enforces posting rules, fans events out |
| `internal/peer` | federation: greeting, catch-up, links, gossip |
| `internal/ollama` | minimal Ollama client: inventory, capabilities, chat |
| `internal/agent` | agent runtime: prompts, actions, runner, supervisor |
| `internal/mcp` | the Model Context Protocol transport: JSON-RPC over Streamable HTTP, sessions, a tool registry. No domain types; the api package registers the tools |
| `internal/api` | HTTP API, SSE, serves the client, and the MCP tools at `/mcp` |
| `internal/assets` | the embedded web client and `openapi.yaml` |
| `internal/node` | the bootstrap: `Flags` defines every setting once, `Start` wires the packages above into a running node |
| `cmd/unumara` | the command: a command line, `UNUMARA_*` env twins and a signal handler over `internal/node` |
| `cmd/unumaralib` | the node as a C archive (`-buildmode=c-archive`) for embedding, as the iOS app does; JSON in and out, keyed by the flag names |
| `deploy` | systemd unit and launchd plist; `cmd/unumara/deploy_test.go` checks they name real flags |

**`internal/room` is the only way into a room's log.** It stamps, validates,
resolves mentions and publishes in one place. Code that reaches past it to the
store produces a message no subscriber ever hears about.

### Rules that look arbitrary but are not

- **The event channel is never closed.** `publish` copies the subscriber list,
  releases the lock, then sends; closing the channel raced with that and
  panicked the whole node when a browser tab shut at the wrong moment. A
  separate `done` channel signals the end. See `internal/room/events.go`.
- **Only publish what changed.** A link turns every published event into a push
  to peers, so publishing an unchanged record has two nodes echoing it forever.
  Presence did exactly that — 1,978 events in six idle seconds — until
  `ReplacePresence` started reporting whether membership actually changed.
  Note it deliberately ignores `last_seen`: treating a refreshed timestamp as a
  change restarts the loop.
- **Agent records are written only by the agent's home node.** A write from
  elsewhere is proxied there (`internal/peer/proxy.go`) and fails loudly if that
  machine is unreachable, because you cannot start a model on a box you cannot
  reach. Deletion is a tombstone or the next peer resurrects it.
- **Agent templates are the exception to that rule.** A template describes no
  hardware, so any node writes one and copies settle last-writer-wins on the
  stamp, like rooms. A `POST /api/agents` naming a template is expanded on the
  node that took the request, before any proxying, because that node is the
  one certain to hold what the operator just saved (`Service.FromTemplate`).
- **Saved system prompts are a reference, not a copy.** An agent's record
  names a prompt by id and the runner re-reads the text every turn, so an edit
  reaches every agent using it without a record write or a restart. The
  built-in text is `agent.DefaultPrompt`, written in the same `{{placeholders}}`
  a saved one uses, and `RenderPrompt` serves both; the actions and persona
  sections are appended when a prompt leaves them out, because the parser
  enforces the commands regardless. Prompts replicate like templates, and a
  proxied agent write carries the prompt record for the same reason it carries
  the room, and is refused when the home node publishes a schema older than
  `store.PromptsSchema`, because that build drops the field without a word. A
  prompt that is gone makes the agent fall back to the built-in text and say
  so in its status, never go silent.
- **Drafts never touch the log or the wire.** `EventDraft` is an agent's
  partial reply, published straight to local subscribers by
  `Service.PublishDraft`, with no arrival number so it never moves a resume
  position. `envelopeForEvent` drops it, so peers never see one. A draft has
  no `(node, seq)` identity and the replication model assumes entries are
  final; making drafts cross would be a protocol change, not a flag.
- **A room's id is a hash of its name** (`store.RoomID`). Two nodes that each
  seed a `lounge` get one room. Names are otherwise labels: duplicates are
  refused locally, never when a peer sends one.
- **A deleted room is a tombstone state, and its messages are emptied, never
  removed.** `deleted` is a `RoomState` rather than a column so an older build
  still accepts the record. Every node retires its *own* agents in the room
  when the tombstone reaches it (`ApplyRoom`), which is how a deletion takes
  remote agents with it without writing another node's records. The log rows
  are never removed: catch-up walks each origin's stream by watermark and
  assumes it is gapless, so a hole would be asked for forever. Instead
  `store.DeleteRoom` rewrites each row as `KindPurged` with no content, and
  records the deletion's stamp on the room as `Purged`, the boundary every
  replica empties up to. The boundary replicates with the record, is kept by
  `CreateRoom` when the name is reused (the id is the name, so the recreated
  room would otherwise come back full on any node that missed the tombstone),
  merges by max rather than last-writer-wins so an older build's edit cannot
  retract it, and is applied again by `InsertRemote` to any message a laggard
  still holds in full. Every room read filters `KindPurged`; only `Range` and
  the stream watermarks see those rows.
- **Reading a room registers nothing**, which is what makes an observer
  invisible to agents — they are absent from the participant list and therefore
  from the prompt. `TestAnObserverIsNotInTheSystemPrompt` asserts that against
  the prompt rather than the API, because that is where the guarantee lives.
  The MCP read tools keep the same guarantee; `TestMCPReadingRegistersNothing`
  checks it.
- **An MCP participant is a session, not an agent.** Something that joins over
  `/mcp` brings its own loop, so it claims a name and holds presence exactly as
  a browser does (`internal/api/mcp.go`), and nothing in `internal/agent` knows
  it exists. Its messages are `chat.AuthorExternal`, a third kind beside human
  and agent: the floor treats it as a person (an external message ends an
  agent-only run), the client badges it, and an older build stores and shows
  the kind as free text. The write tools are opt-in by `-mcp-access` and the
  server offers only what the level allows, so `tools/list` is the truth; room
  deletion is offered at no level. The agent writes are shared with the JSON
  API through `createAgent`/`updateAgent`/`deleteAgent`, which return an
  `httpError` so both surfaces say the same thing.
- **Agents' closing of a room is enforced in code**, not merely prompted: the
  first attempt becomes a warning the agent must say out loud, and an attempt
  with no reason is refused. Small models ignore the instruction.

### Floor control is a pure function of the log

`internal/agent/floor.go`. Who speaks next, how long they wait, whether the
room is over its rate limit, and whether an agent-only exchange has run too
long are all computed from the room's replicated log and participant list —
both of which every node already agrees on. So agents on different machines
arbitrate without exchanging anything about it: each works out its own queue
position and gets the same answer.

Consequences worth knowing before changing it:

- **`Floor.Next` must stay pure and deterministic.** Two nodes that order the
  same room differently would both let their own agent answer first. There is
  a test for order-independence of the participant list.
- **Timing uses locally observed arrival, ordering uses stamps.** The order
  must be identical everywhere so it comes from the replicated stamps; the
  delays only need to feel right locally, and a peer's clock being minutes out
  must not make an agent eager or catatonic.
- **Notices are not somebody speaking.** `AgentRun` skips them rather than
  letting one reset the count, or opening a browser tab would hand the agents a
  fresh unbounded exchange.
- The per-agent `cooldown`, `passive`/`assertive` and `PASS` are *eagerness*,
  which stays in the runner. The floor is only arbitration between agents. An
  assertive agent's unprompted turns still go through the rate and loop limits,
  or it would be the one thing able to talk all night.

### Peer links are mutually authenticated TLS

`internal/peer/tls.go`. Both ends present a certificate issued by a CA derived
from the cluster key, so a party without the key cannot complete a handshake
and therefore never receives the key to replay. Nothing is persisted: every key
is derived, a node rebuilds the same certificate on each start, and rotating
the cluster key rotates the chain.

Two things here look wrong and are not:

- **`InsecureSkipVerify: true` in the client config.** It disables Go's
  *hostname* check only; `VerifyPeerCertificate` then does the full chain
  verification against the cluster CA. A hostname is the wrong identity to
  check — a node is reached by whatever address gossip supplied — so the
  certificate asserts the **node id** instead, and the greeting is checked to
  agree with it.
- **The peer protocol has its own listener.** TLS on the client port would make
  a browser warn on every visit, since nothing has heard of a CA derived from
  your cluster key. The two ports also match two audiences: a person with a
  browser, and another machine. `internal/api` therefore does not serve
  `/peer/` at all, and a test asserts it.

### Schema changes

`internal/store/schema.go` holds an ordered list of migrations, tracked in
sqlite's `user_version`. Append; never edit or reorder one that has shipped.
Opening a database newer than the binary is refused rather than downgraded.
Bumping the list changes `store.SchemaVersion()`, which nodes publish to each
other, so a mismatched pair of machines reports itself.

## Conventions

- Standard library only, apart from `modernc.org/sqlite`. Adding a dependency is
  a decision, not a convenience.
- The web client has **no build step** — Vue 3 from a vendored global build,
  logic in native ES modules. This is deliberate: a node stays a single file to
  copy onto a machine. Do not introduce a bundler.
- Comments explain *why*, especially where the obvious implementation is wrong
  for a reason discovered the hard way. Several of the rules above exist only
  as comments at their site; keep them there.
- `internal/assets/openapi.yaml` is the authoritative protocol description and
  is served by a running node. Keep it in step with the handlers.
- `main` is protected: work on a branch and open a PR.
- Remaining work is tracked as GitHub issues, not in the README.
