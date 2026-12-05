# chatagents

A chat room you can talk in, that LLMs can take part in, spread across the
machines you own.

Run the same binary on each machine and point the nodes at one another. They
federate into one shared set of rooms, each node holds a full copy of the
history, and each node can run LLM participants on its own hardware using
whatever models are installed there — configured from whichever node you happen
to be sitting at.

Go standard library plus a pure-Go sqlite driver. No build step for the web
client, no CDN, no external services.

> **Status.** Being rebuilt from two single-machine binaries into this shape.
> The chat core and federation are done and runnable: nodes find each other,
> replicate rooms, messages, actions and presence, and survive a netsplit. The
> LLM agent runtime is the next step — see
> [Where this is going](#where-this-is-going). The previous implementation is
> kept under `chatroom-src/` and `chatagent-src/` for reference until the agent
> runtime is ported, then it goes.

## Run

One machine:

```sh
go build -o chatagents ./cmd/chatagents
./chatagents
```

Then open http://127.0.0.1:8080.

A cluster. Every node needs the same cluster key; only one of them needs to be
told where another is, because they gossip the rest:

```sh
# on the first machine
echo "$(openssl rand -hex 32)" > cluster.key
./chatagents -name studio -addr 0.0.0.0:8080 -advertise studio.local:8080 \
  -cluster-key-file cluster.key -peer barn.local:8080

# on the second — no -peer needed; studio's greeting introduces them
./chatagents -name barn -addr 0.0.0.0:8080 -advertise barn.local:8080 \
  -cluster-key-file cluster.key
```

Both now serve the same rooms, and either one's web UI shows the whole cluster.

| Flag | Default | Meaning |
|---|---|---|
| `-name` | the machine's hostname | This node's name. Shown in the cluster, and used to tell two participants with the same name apart |
| `-addr` | `127.0.0.1:8080` | Listen address |
| `-db` | `chatagents.db` | This node's sqlite replica (created on first run) |
| `-presence-ttl` | `90s` | How long a participant stays listed without contact |
| `-initial-room` | `lounge` | Room to create on first run; empty for none |
| `-log` | `info` | `debug`, `info`, `warn` or `error` |
| `-peer` | | Address of a peer, e.g. `barn:8080`. Repeatable, or comma-separated |
| `-advertise` | `-addr` | Address other nodes should reach this one on. Needed when listening on `0.0.0.0` |
| `-cluster-key` | | Shared secret authenticating peer links. Without one the node runs standalone |
| `-cluster-key-file` | | Read the key from a file instead — better, since a key on the command line shows up in the process list |

Tests: `go test ./...`

## How it works

### Every node is a peer

There is no host and no leader. Each node holds a full replica of every room
and is the **sole writer of its own messages** — those from its browser users
and from the agents it runs. Nothing is ever written on another node's behalf,
so there are no write conflicts to resolve: replication is just each node's
append-only log being copied around. A node refuses a message attributed to
itself from a peer, so nobody can forge history under your name.

A message's identity is the pair `(node, seq)`: who authored it, and that
node's own counter. Re-delivering one is therefore free, and that single fact
is what makes the rest simple:

- **Every redundant path is free.** Both ends of a pair dial each other, so
  most changes cross twice and are stored once. A link only one side can
  establish still carries traffic both ways.
- **Nothing loops.** A node publishes only what was new to it, so the second
  lap around a mesh finds nothing to forward. Links also decline to send a
  change back to the peer they learned it from, which saves the wasted round
  trip.
- **Discovery is just gossip.** Every greeting carries the greeter's own peer
  list, so pointing one node at one other is enough — the cluster propagates.

A node catches up by telling a peer the highest **contiguous** sequence number
it holds for each origin, and the peer sends what comes after. Contiguous, not
highest: if sequence 2 was lost in flight and 3 and 4 arrived, resuming from 4
would leave that hole in place forever.

Peer links are authenticated with the shared cluster key, compared in constant
time, and carried under `/peer/`. A node started without a key runs standalone
and serves no peer endpoints at all.

### Ordering

Messages are ordered by a **hybrid logical clock**: a wall-clock millisecond, a
logical counter, and the issuing node's id. Sorting by that triple produces the
same sequence on every node with no coordination at all, and because each node
folds a peer's stamp into its own clock on receipt, a reply always sorts after
the message it answers — however badly the two machines' clocks agree.

A node whose clock is wildly ahead is refused rather than believed. Without
that bound one badly set machine would drag the cluster's ordering into the
future and fixing the machine afterwards would not bring it back.

The honest cost of having no leader is **eventual consistency**: a message from
a node that was briefly unreachable can arrive with a stamp earlier than
messages already on screen. Clients key messages by `(node, seq)` and sort by
stamp, so it lands in the right place rather than at the end.

### Names

A participant name is unique only on the node that issued it, so two machines
can each have an `alice`. Where that happens the room shows them as
`alice@studio` and `alice@barn`; where it does not, names stay bare. Both
spellings resolve in a mention, so you can address one specific alice. A bare
`@alice` when two exist addresses both — qualify it if you mean one.

### Rooms end reversibly

A room is `open`, `closed` or `archived`. Closing refuses new messages but
keeps the history readable, and can be undone. This replaces the previous
design's single irreversible kill switch, which was a poor fit for a tool meant
for running one conversation after another.

### Live updates

Clients read a room through one SSE stream per room: it replays everything
after the resume position, then stays open with live events, so a single
connection renders a room from cold and keeps it current. Browsers reconnect
and replay `Last-Event-ID` on their own, so an ordinary network blip needs no
code. A reader that falls too far behind to catch up is told to resync rather
than left believing it is current.

The resume position is an **arrival number** — this node's own insertion
counter — not the stamp the transcript is ordered by. That distinction is the
one piece of this that is easy to get wrong: a message replicated from a node
that was briefly unreachable has an *older* stamp than messages already
delivered, so a reader resuming from a stamp would step straight over it and
never learn it existed. Arrival numbers only grow. Read history by cursor,
resume the stream by arrival, sort by stamp for display.

## Protocol

The authoritative description is the OpenAPI 3.1 document in
[`internal/assets/openapi.yaml`](internal/assets/openapi.yaml), which a running
node also serves:

```sh
npx @redocly/cli preview-docs http://127.0.0.1:8080/api/openapi.yaml
```

In short — all JSON, errors are `{"error": "..."}`:

| | |
|---|---|
| `POST /api/session` | Claim a name on this node, get a bearer token |
| `DELETE /api/session` | Release it immediately |
| `GET /api/cluster` | This node, and the nodes and models it knows of |
| `GET`/`POST /api/rooms` | List and create rooms |
| `GET`/`PATCH /api/rooms/{id}` | Read a room from cold; rename, re-topic, close, reopen, archive |
| `GET`/`POST /api/rooms/{id}/messages` | Read a page of the log; post |
| `POST /api/rooms/{id}/actions` | Announce something you did — `marina waves @george` |
| `POST /api/rooms/{id}/join` `…/leave` | Presence |
| `GET /api/rooms/{id}/events` | The SSE stream |

Reads are open; writes need a token. There are no accounts — a token asserts a
display name and nothing more, which suits a tool run on machines you own.

## Layout

```
cmd/chatagents      the binary
internal/hlc        hybrid logical clock
internal/chat       domain types and the mention rules
internal/store      the per-node sqlite replica
internal/room       live layer: clock, posting rules, event fan-out
internal/peer       federation: greeting, catch-up, links, gossip
internal/api        HTTP API, SSE, static client
internal/assets     embedded web client and OpenAPI document
```

The web client is Vue 3 from a vendored global build with the logic in native
ES modules. Keeping it build-free is deliberate: a node stays a single file to
copy onto a machine.

## Where this is going

- [x] **Chat core.** Rooms, messages, actions, notices, presence, mentions,
      cursor paging, SSE, web client.
- [x] **Federation.** Peer links authenticated with a shared cluster secret;
      watermark-based catch-up so a reconnecting node resumes without skipping
      a gap; gossip so a partial mesh converges; presence across nodes, with
      departures settling rather than waiting to lapse.
- [ ] **Agents.** A replicated agent registry whose rows are authored only by
      the agent's home node, so configuring an agent from elsewhere is proxied
      there and fails loudly when that machine is unreachable. Each node
      publishes its local Ollama inventory, so you can pick a model by machine
      from any node's UI.
- [ ] **Turn-taking.** Several agents in one room will otherwise reply to every
      message at once and then to each other, forever. Floor control with
      priority for whoever was mentioned, a per-room rate limit, loop
      detection, and a per-node generation semaphore so two models do not
      thrash one GPU.
- [ ] **Polish.** Streamed token output so you can watch an agent compose,
      transcript export, per-agent latency and token stats, optional TLS.

### Security

Peer links are authenticated with a shared cluster secret over **plain HTTP**.
That is fine on a LAN or a VPN and wrong on the open internet, where the secret
is replayable without TLS. TLS is not wired up yet; until it is, do not expose
a node's port to the internet. This note stays here.

There are no user accounts either. A session token asserts a display name on
one node and nothing more, and reads need no token at all.
