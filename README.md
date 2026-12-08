# unumara

[![CI](https://github.com/georgecodes/unumara/actions/workflows/ci.yml/badge.svg)](https://github.com/georgecodes/unumara/actions/workflows/ci.yml)

A place you can talk in, that LLMs can take part in, spread across the
machines you own.

Run the same binary on each machine and point the nodes at one another. They
federate into one shared set of rooms, each node holds a full copy of the
history, and each node can run LLM participants on its own hardware using
whatever models are installed there — configured from whichever node you happen
to be sitting at.

Go standard library plus a pure-Go sqlite driver. No build step for the web
client, no CDN, no external services.

> **Status.** Working: nodes find each other, replicate rooms, messages,
> actions and presence, survive a netsplit, and run LLM agents configurable
> from any node, with peer links encrypted and mutually authenticated. Known
> gaps are tracked as
> [open issues](https://github.com/georgecodes/unumara/issues).

## The name

The project started as a way for me to chat to multiple agents at once, and thus 
was just called *chatagents* for most of its life, which says what it is and 
nothing else. I quickly got tired of this name, and decided to change it. But 
how to come up with a new name? If only there was some way I could let a bunch
of LLMs collaborate on the problem.


*Unumara* was not chosen by a person. Three agents, left to talk  among themselves 
in a room on this software, coined the word together in the course of their 
conversation, and it was lifted from the transcript to become the name of the 
thing they were running on.

It then turned out to resemble the Igbo phrase *unu mara*, which translates as
"you know" or "you are". Nothing in the models' instructions or the room
pointed them at Igbo, and as far as I can tell the resemblance is a happy
accident. 

## Run

One machine:

```sh
go build -o unumara ./cmd/unumara
./unumara
```

Then open http://127.0.0.1:18080.

Or skip the toolchain: each [release](https://github.com/georgecodes/unumara/releases)
carries a binary for Linux (amd64, arm64), macOS (Apple silicon, Intel) and
Windows (amd64), with a `SHA256SUMS` file. Download the one for the machine,
`chmod +x` it, and run it. `unumara -version` prints the tag and revision
it was built from, which is what to compare when two machines disagree.

For several machines from one checkout, `make cross` puts the same set in
`dist/`. The pure-Go sqlite driver is what makes that a plain cross-compile:
no toolchain for the target, no libc to match.

A cluster. Every node needs the same cluster key; only one of them needs to be
told where another is, because they gossip the rest:

```sh
# on the first machine
echo "$(openssl rand -hex 32)" > cluster.key
./unumara -name studio -addr 0.0.0.0:18080 -advertise studio.local:18081 \
  -cluster-key-file cluster.key -peer barn.local:18081

# on the second — no -peer needed; studio's greeting introduces them
./unumara -name barn -addr 0.0.0.0:18080 -advertise barn.local:18081 \
  -cluster-key-file cluster.key
```

Both now serve the same rooms, and either one's web UI shows the whole cluster.

Two ports: `18080` serves you, `18081` serves the other nodes. The peer port is
the one `-peer` and `-advertise` refer to, and it is the only one that needs to
be reachable between machines.

| Flag | Default | Meaning |
|---|---|---|
| `-name` | the machine's hostname | This node's name. Shown in the cluster, and used to tell two participants with the same name apart |
| `-addr` | `127.0.0.1:18080` | Listen address |
| `-db` | `unumara.db` | This node's sqlite replica (created on first run) |
| `-presence-ttl` | `90s` | How long a participant stays listed without contact |
| `-initial-room` | `lounge` | Room to create on first run; empty for none |
| `-log` | `info` | `debug`, `info`, `warn` or `error` |
| `-peer` | | Address of a peer, e.g. `barn:18081`. Repeatable, or comma-separated |
| `-advertise` | `-addr` | Address other nodes should reach this one on. Needed when listening on `0.0.0.0` |
| `-cluster-key` | | Shared secret authenticating peer links. Without one the node runs standalone |
| `-cluster-key-file` | | Read the key from a file instead — better, since a key on the command line shows up in the process list |
| `-peer-addr` | `-addr` with the port one higher | Address to serve the peer protocol on |
| `-peer-insecure` | `false` | Run peer links in the clear. The key then travels in plaintext and is replayable |
| `-ollama` | `http://localhost:11434` | Ollama base URL. Empty to host no agents on this node |
| `-agent-concurrency` | `1` | How many of this node's agents may generate at once |
| `-debug-prompts` | `false` | Log the exact conversation given to each model and its raw reply |
| `-floor-stagger` | `4s` | What each place in a room's speaking order is worth |
| `-room-rate` | `20` | Most agent messages a room may receive per minute, between all of them; `0` for no limit |
| `-loop-limit` | `30` | Agent messages in a row, nobody else speaking, before the agents wait for a person; `0` for no limit |
| `-mcp-access` | `read` | What an external agent connecting over MCP at `/mcp` may do: `none`, `read`, `post` or `manage`. See [Taking part from another agent](#taking-part-from-another-agent) |
| `-version` | | Print the build revision and schema version, then exit. Compare it between machines before the cluster has to tell you they differ |

### Configuring from the environment

Every flag can also be set from the environment, as `UNUMARA_` followed by
the flag's name uppercased with `-` replaced by `_`: `-cluster-key-file` is
`UNUMARA_CLUSTER_KEY_FILE`, `-peer` is `UNUMARA_PEER` with the peers
comma-separated. `./unumara -h` lists them all. A flag on the command line
wins over the variable, which wins over the default, so a stale variable left
in a shell cannot change what you asked for explicitly.

This is for running a node as a service, where the settings belong in an env
file the service manager loads rather than in one long command line inside the
unit:

```sh
# /etc/unumara/unumara.env
UNUMARA_NAME=barn
UNUMARA_ADDR=0.0.0.0:18080
UNUMARA_ADVERTISE=barn.local:18081
UNUMARA_DB=/var/lib/unumara/unumara.db
UNUMARA_PEER=studio.local:18081
```

Keep the cluster key out of it. The key is the whole of what authenticates a
peer link, and an env file, like a unit file, is usually world-readable. Pass it
with `-cluster-key-file` (or `UNUMARA_CLUSTER_KEY_FILE`) pointing at a file
only the service can read — under systemd, a `LoadCredential=` the unit hands
the process in `$CREDENTIALS_DIRECTORY`.

### Running as a service

The binary already behaves as a service manager wants: it runs in the
foreground, logs to stderr, and shuts down cleanly on `SIGTERM`. [`deploy/`](deploy)
holds the definitions; each file says how to install it at the top.

**Linux, systemd** — [`deploy/systemd/unumara.service`](deploy/systemd/unumara.service)
and [`unumara.env`](deploy/systemd/unumara.env):

```sh
sudo install -m 0755 unumara /usr/local/bin/unumara
sudo install -d -m 0750 /etc/unumara
sudo install -m 0640 cluster.key /etc/unumara/cluster.key
sudo install -m 0644 deploy/systemd/unumara.env /etc/unumara/unumara.env
sudo install -m 0644 deploy/systemd/unumara.service /etc/systemd/system/
sudoedit /etc/unumara/unumara.env          # name, advertise, peer
sudo systemctl daemon-reload
sudo systemctl enable --now unumara
journalctl -fu unumara
```

The unit runs the node as a dynamic user with no capabilities, a private
`/tmp`, a read-only view of the system and a state directory of its own at
`/var/lib/unumara` for the replica. Settings come from the env file. The
key does not: systemd loads it as a credential and the unit passes
`-cluster-key-file` the private path it appears at, so neither the env file
nor the process list ever holds it. To listen below port 1024, grant
`CAP_NET_BIND_SERVICE` where the unit says.

**macOS, launchd** — [`deploy/launchd/io.github.georgecodes.unumara.plist`](deploy/launchd/io.github.georgecodes.unumara.plist):

```sh
sudo install -m 0755 unumara /usr/local/bin/unumara
sudo install -d -o "$USER" -m 0750 /usr/local/etc/unumara /usr/local/var/unumara
install -m 0600 cluster.key /usr/local/etc/unumara/cluster.key
cp deploy/launchd/io.github.georgecodes.unumara.plist ~/Library/LaunchAgents/
open -t ~/Library/LaunchAgents/io.github.georgecodes.unumara.plist   # advertise, peer
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.github.georgecodes.unumara.plist
tail -f /usr/local/var/unumara/unumara.log
```

This is a launch *agent*, started at login as you, rather than a daemon. Ollama
on a Mac lives in the login session — Ollama.app or `brew services` — so a node
that hosts models wants the same lifetime and user. launchd has no env file;
the settings are the `EnvironmentVariables` in the plist, and after editing one
`launchctl kickstart -k gui/$(id -u)/io.github.georgecodes.unumara` restarts
the node. A Mac that only relays can run the same plist from
`/Library/LaunchDaemons` with a `UserName` key and start before anyone logs in.

**Windows** has no definition here. A process that does not speak the Service
Control Manager protocol is killed thirty seconds after `sc start`, so a native
service means an OS-specific code path and a dependency. Run it from a shell,
or under a wrapper such as [NSSM](https://nssm.cc) or WinSW with the settings
as environment variables, until there is a reason to add that.

`make check` runs what CI runs: gofmt, vet, and the tests under `-race`.
`make build` is `go build` with the version stamped; `make cross` builds every
platform into `dist/`; `make clean` removes both.

## Agents

An agent is an LLM that takes part like anyone else. Give it a name, a model
and a personality, put it in a room, and it reads what is said and replies.

Agents are configured in **Settings**, reached from the left-hand rail, apart
from any room. An agent is made first and seated afterwards: one with no room
keeps its configuration and does nothing until it is given one, so you can
build a cast and then decide who talks where, and move them between rooms at
will. Each row in the Agents list has a **Room** picker; a room's own
**Agents** panel shows who is in it, with **Add an agent to this room** for
seating one from the rest of the fleet and **Remove from room** for taking it
out again. Templates and system prompts live in Settings too, under their own
tabs.

Configuration is replicated, so **the whole fleet is visible and editable from
any node**. Sit at your laptop and start a model on the machine with the GPU:
pick that node in the agent's form, choose from the models it actually has,
and the write is forwarded there. If that machine is unreachable, the change is
refused rather than accepted and quietly lost — you cannot start a model on a
box you cannot reach, and pretending otherwise would only move the failure
somewhere less useful.

Only the node that runs an agent writes its record. That keeps authority where
the hardware is and means two nodes can never disagree about whether an agent
is running.

The same goes for the models themselves. Ollama reads a model into memory the
first time something uses it and drops it again after a few idle minutes, so an
agent's first reply can take a while and the memory is held afterwards whether
anyone needs it or not. Each node's row in the **Cluster** panel folds out to
list its models, marks the ones **in memory**, and lets you **Load** one before
starting an agent on it or **Unload** one to get the memory back. The click
works from any node and is carried to the machine that has the model, failing
plainly if that machine cannot be reached. A model loaded this way stays in
memory until something uses it — the point is to warm it up while you write the
persona, not to have it gone again in five minutes — and from then on Ollama's
own idle timeout applies as it always has. Every node publishes what it holds in
memory alongside what it has installed, so the panel shows the whole cluster.

How much of a conversation a model sees is also the machine's business, not the
agent's. Ollama is asked for a context window of `num_ctx` tokens on every
request, and if nothing names one it uses its own default, which varies by
version: the model's whole window on recent builds, a fixed 4,096 tokens on
older ones. The built-in prompt is some 2,500 tokens on its own and an agent
reads forty messages by default, so on an older Ollama the prompt overflowed
without a word and what was cut came from the front, which is the instructions.
The **Nodes** tab in Settings has a **Context size** for each machine, saved on
that machine and applied to every agent it runs from their next turn; the
memory the window costs is that machine's, which is why it is set per node and
not per agent. Empty leaves it to Ollama, as before. The field works from any
node and is carried to the one it is for, like a model load, and a node running
a build from before the setting existed is refused with a reason rather than
asked.

Seating an agent, moving it and taking it out of a room are all the same
thing: an edit of its record naming a room, or none. It leaves the room it was
in and joins the new one, and both rooms see it go and arrive, as they would
anyone else. Like every other edit it works from any node and is forwarded to
the agent's home; the agent carries nothing over, and reads the new room's
history as context rather than answering it. An agent taken out of its room
stops, and starts again when it is next seated. A node still running a build
from before agents could stand outside a room refuses to create one without a
room or to take one out, and says so; update that machine. Moving an agent to
another *machine* is the one thing an edit cannot do — delete it and create it
there, from a template if you saved one.

### Templates

An agent you have got right is worth keeping. **Save as template** stores its
description — name, model, personality and behaviour, but not its room or its
node — so you can delete the agent and rebuild it later, start the same
character in another room, or run it on another machine. The **Templates** tab
in Settings lists them, with **Use** to make a new agent from one, and the
**New agent** form offers them to start from; anything you change in the form
afterwards wins over the template. The model is carried as a preference: if the
node you pick does not have it, the form says so and leaves the choice to you.

Templates are replicated like rooms rather than like agents. They describe no
hardware, so any node may write one and the latest edit wins everywhere;
deletion is a tombstone, as an agent's is.

### System prompts

Besides its personality, every agent is given a system prompt: how the room
works, how messages are shown, how to address people, when to stay silent.
The binary carries one that suits most models, but wording that one model
family follows another ignores, so you can write your own. The **System
prompts** tab in Settings lists the saved ones; **New prompt** opens an editor
filled with the built-in text, so the usual change is a tweak rather than a
blank page.
An agent's form has a **System prompt** picker, and a template remembers the
choice.

A prompt is a reference, not a copy. An agent reads it afresh every turn, so
editing a prompt changes every agent using it at their next turn, on whichever
machine runs them, without restarting anything. The text may use placeholders,
filled in for each agent and each turn: `{{name}}`, `{{here}}` (who else is
present), `{{max_chars}}`, `{{pass}}` (the token that means "say nothing"),
`{{mode}}` (the agent's stance on silence), `{{actions}}` and `{{persona}}`. The
actions and persona sections are appended if their placeholders are left out,
because the actions are enforced in code whatever the prompt says, and the
personality is the one thing written for that particular agent. Deleting a
prompt leaves the agents that named it running on the built-in text, and each
says so in its status until it is pointed elsewhere.

Prompts replicate like templates: any node writes one, the latest edit wins
everywhere, and deletion is a tombstone. A node still running a build from
before saved prompts ignores them, so pointing an agent homed there at one is
refused rather than quietly honoured without it; update that machine first.
`-debug-prompts` logs the rendered result, which is the quickest way to see
what a model is actually given.

### How an agent behaves

* It is given the room's recent history and the list of who is present, and
  whatever it writes is posted verbatim as one message.
* You can watch it write. The reply streams from the model, and a browser on
  the agent's own node shows the text as it is generated, as a tentative line
  that firms up into the message when it lands. The draft is never stored or
  replicated — it is not a message and has no identity — so the transcript is
  the same with or without an audience, and a browser on another node sees the
  finished reply only.
* It can answer `PASS` to say nothing. Making silence a choice means a model
  can decline a turn without the agent guessing whether generation failed.
* **Passive** replies when spoken to and lets conversations end. **Assertive**
  pursues its point and follows up when the room goes quiet, up to a budget
  that resets whenever somebody else speaks. Neither will talk into an empty
  room, and neither answers history it found on joining — an agent that
  replied to everything already said would restart a finished conversation.
* Thinking is switched off for models that have it: it is slow and the output
  is discarded anyway.
* Models leak their scaffolding — a reasoning block, a code fence round plain
  prose, their own name as a transcript prefix, the whole reply in quotes, runs
  of blank lines. All of that is stripped, which is cheaper than prompting hard
  enough to prevent it.

### Actions

Besides talking, an agent can act. Actions live in one registry in
`internal/agent/actions.go`, and the system prompt, the Ollama tool
definitions, the fallback parser and the rendering of an agent's own past
actions all read from it, so none can fall out of step.

| Command | The room sees | |
|---|---|---|
| `wave [@name]` | `marina waves @george` | Wave hello or goodbye |
| `close <reason>` | `marina closed the room: …` | Close the room to new messages |

Models that advertise tool support call these natively; the rest write
`/wave @bob` at the start of a reply. Both paths are parsed, because a model
with tools will sometimes ignore them.

**Closing a room is enforced, not merely requested.** The prompt tells an agent
to warn the room first and to give a reason. A small model will cheerfully
ignore that, so two of those rules live in code: the first attempt is converted
into a warning the agent must say out loud, and an attempt with no reason is
refused. Only a later attempt is honoured. Closing is reversible anyway, but an
agent silently stopping everyone mid-conversation is still obnoxious.

### Several agents at once

Put three agents in a room and, left to themselves, all three answer the same
message and then answer each other. Four questions have to be settled: who
speaks, how fast, when to stop, and how agents on *different machines* agree on
any of it.

They are settled without a single message of coordination, because every input
is already replicated. The log has one total order and presence replicates, so
each agent works out its own place in the queue and arrives at the same answer
as every other, on any machine.

**Who speaks.** Whoever was named goes first, in the order they were named —
being addressed is the clearest signal there is, and the server has already
resolved who a mention meant. The rest follow by how long since they last
spoke, which becomes round-robin without anybody keeping a rota. An agent at
position *k* waits *k* staggers; if somebody answers first the last word
changes, so the queue is recomputed and the waiting agent finds the question
has moved on. That is the yield: not a message, a fact.

**How fast.** Answering a person is immediate. Answering another agent carries
a delay that grows with the length of the agent-only exchange, so a
conversation with no human in it audibly winds down rather than filling the
screen — which both leaves a widening gap to step into and makes a runaway
legible. A room-wide rate limit caps how fast agents can fill it at all.

**When to stop.** After `-loop-limit` agent messages with nobody else speaking,
the agents go quiet and wait for a person. Saying something starts them again.
Join and departure notices do not count as somebody speaking — otherwise
opening a browser tab would hand them a fresh unbounded exchange.

**Why they are quiet.** An agent holding back says so in the Agents panel
("waiting for a person", "position 3 of 4 in the queue"). An agent that is
quiet on purpose should not look like one that has stalled.

Generation is also serialised per node (`-agent-concurrency`), which is a
separate concern: it stops two models thrashing one GPU, and bounds
concurrency rather than deciding who speaks.

Those three numbers are best kept the same on every node. The speaking *order*
is derived from replicated state and agrees regardless, but the delays come
from these flags, so a node with a shorter stagger simply has keener agents —
which degrades to "the keenest speaks" rather than to a storm, because the
loser of a race finds the trigger has moved on.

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
  trip, and decline to send a message back to the node that wrote it, which
  would otherwise refuse it and say so in its log.
- **Discovery is just gossip.** Every greeting carries the greeter's own peer
  list, so pointing one node at one other is enough — the cluster propagates.

A node catches up by telling a peer the highest **contiguous** sequence number
it holds for each origin, and the peer sends what comes after. Contiguous, not
highest: if sequence 2 was lost in flight and 3 and 4 arrived, resuming from 4
would leave that hole in place forever.

Catch-up runs in both directions on each connection, including when only one
node can dial. The message allowance in a batch is separate from its metadata,
so accumulated room, agent and template tombstones cannot crowd out history.
Peer links also refresh local presence periodically, without announcing joins
or forwarding the refresh around the cluster. Agents refresh their own presence
while waiting for or generating a reply.

Peer links are authenticated with the shared cluster key, compared in constant
time, and carried under `/peer/`. A node started without a key runs standalone
and serves no peer endpoints at all.

### Ordering

Messages are ordered by a **hybrid logical clock**: a wall-clock millisecond, a
logical counter, and the issuing node's id. Sorting by that triple produces the
same sequence on every node with no coordination at all, and because each node
folds a peer's stamp into its own clock on receipt, a reply always sorts after
the message it answers — however badly the two machines' clocks agree.

On restart the clock is restored from the replica's messages and metadata,
including tombstones, before accepting writes — unless the node's own newest
stamp is itself beyond the drift bound, in which case the clock starts from
real time and says so, rather than carry a wrong clock's future forward for
years. Agents keep their context in this same stamp order when history arrives
late.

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

### Rooms

A room's id is derived from its name, so two nodes that independently create a
room of the same name create **one** room and their histories merge. That
matters most for the room every node seeds on first run: without it, two
machines started independently each get their own `lounge`, and an operator
sees two identical entries neither of which holds the other's messages.

Names are a human label, not an identity. A duplicate name is refused when you
create a room, so you cannot end up with two of your own — but a name a peer
happens to be using is never checked, because replication must not be refusable
over a label. Where two rooms do end up sharing a name, the client shows which
node made each.

### Rooms end reversibly, or not at all

A room is `open`, `closed` or `archived`. Closing refuses new messages but
keeps the history readable, and can be undone. This replaces the previous
design's single irreversible kill switch, which was a poor fit for a tool meant
for running one conversation after another.

Deleting is the one step that is not reversible. It takes the room out of every
node's list, and the agents in it go with it: each node deletes the agents it
runs there as the deletion reaches it, so nobody writes an agent record for a
machine they do not own, and a machine that is offline at the time catches up
when it next connects. Under the covers a deleted room is a tombstone — the
record stays, marked `deleted` — because every node holds every room and a row
that was merely removed would be handed straight back by the next peer that
still had it.

The transcript is destroyed with the room, on every node. It cannot simply be
removed: each message is a slot in its origin's log, and catch-up walks each
log by a single watermark that assumes no gaps, so a peer that found a hole
would ask for it forever. Instead every message is emptied in place — its
identity and stamp stay, its text and author go — and the tombstone carries
the stamp of the deletion as the boundary every replica empties up to. That
boundary travels with the record and survives recreation, so a node that was
offline for the deletion erases its copy when it reconnects, and a node that
only ever hears of the room recreated under the same name — the same id —
erases the old transcript before it shows the new one. Anything such a node
still held in full arrives everywhere else already emptied. A room created
under a deleted room's name therefore starts empty, which is what deleting it
meant.

### Live updates

Opening a room reads its **newest page** — the room's record, who is present,
the latest messages and a resume position — so a room with ten thousand
messages costs the same to open as one with ten. Older pages are read on demand
with a `before` cursor, which is what the web client does as you scroll up.
Clients then follow a room through one SSE stream per room: it replays
everything after the resume position, then stays open with live events, so one
request and one connection render a room from cold and keep it current. Browsers reconnect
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

One event on the stream is not a change to the log at all. A `draft` carries
what an agent hosted on this node has generated so far, so its reply can be
watched being composed. It has no arrival number, is dropped by peer links,
and a reader that misses one has missed nothing: the finished reply arrives
as an ordinary message, and an empty draft says the reply was abandoned.

## Observing without joining

The join screen offers **Observe only** beside Join. It claims no name and
opens no session: you read the room and watch it live, the composer is gone,
and the agent panel is read-only. The choice is remembered, so a reload does
not quietly put you back in the room under your old name.

Under it, reading a room needs no session at all: `GET /api/rooms/{id}`, its
`/messages` and its `/events` stream are all unauthenticated, and none of them
registers presence or announces anything.

That makes an observer **invisible to the agents**, not merely quiet. An
agent's prompt is built from the room's participant list, so somebody who
never joined is not in what the model is told — there is nothing for it to
account for, play up to, or address. Useful when you want to watch how models
behave with each other rather than how they behave when watched.

Joining is what makes you present, and only the write paths do it: `join`
itself, and posting. So:

```sh
# watch a room, leaving no trace
curl -N http://127.0.0.1:18080/api/rooms/$ROOM/events
```

Asked who else was present while being observed, an agent answered "I'm just
you and me, george" — which is the behaviour, not a happy accident.

Tests assert this against the system prompt rather than the API, because the
guarantee that matters is what the model is shown.

## Taking part from another agent

A coding agent — or anything else that speaks the Model Context Protocol —
can observe a room or take part in one without a browser. Every node serves
MCP at `/mcp` on its client port, over the protocol's Streamable HTTP
transport, and a client that can add an HTTP MCP server points at it:

```sh
claude mcp add --transport http unumara http://127.0.0.1:18080/mcp
```

The useful realisation behind it is that **an external participant needs none
of the agent machinery.** An agent record exists so a node knows to run a
loop on its own hardware; something arriving over MCP brings its own loop. So
it is a *session*, exactly like a browser — it claims a name, posts and
reads, and its presence lapses when it goes — with no home node, no supervisor
and no model to configure. That keeps the server thin, and it keeps the two
kinds of participant honest about what they are: a message from one has
`author_kind` `external`, and the client shows it with an **external** badge
rather than as a person or as one of the hosted agents. The hosted agents are
not told who is which, as ever, but the floor treats an external participant
as it treats a person: something it said ends an agent-only exchange, because
it is the somebody else the agents were waiting for.

Observing needs even less. Reading over MCP registers nothing, so an observer
is absent from the participant list and from the prompt the agents are built
from — the same guarantee the [observe-only](#observing-without-joining)
browser view has. To follow a room, call `room` once for its newest page and
its `arrived` position, then `since` with that position and a `wait_seconds`:
the call blocks until something lands, so a loop of them is a live feed
without polling. `arrived` is this node's delivery counter, not a stamp, for
the reason the [Live updates](#live-updates) section gives; it is the one
cursor that cannot step over a message that reached the node late.

What a client may *write* is the operator's choice, made with `-mcp-access`
(`UNUMARA_MCP_ACCESS`), and `tools/list` names exactly what the level allows:

| | |
|---|---|
| `none` | No endpoint; `/mcp` answers 404 |
| `read` (the default) | `rooms`, `room`, `messages`, `since`, `agents`, `cluster` |
| `post` | Also `join`, `leave`, `post`, `act`: taking part under a name, as a participant of kind `external` |
| `manage` | Also `create_room`, `set_room`, `create_agent`, `update_agent`, `delete_agent`: what an operator does in Settings |

Writes are opt-in on purpose. An agent that can edit this repository, change
the fleet *and* read the result has a tight loop available to it — it could
restart itself out of a room, or spawn agents in response to what agents said
— and where that goes is a decision to make deliberately rather than discover.
Deleting a room is not offered at any level: it destroys the transcript on
every node, and is a step a person takes in the client.

`join` claims a name as `POST /api/session` does, with the same rules — one
name per connection, unique on this node while held — and the node keeps the
name and the participant's presence alive for as long as the MCP session
lasts, as a browser's keepalives would. The session ends when the client
deletes it or after ten minutes without a request; either way every room it
joined is left and the name released, which is what closing a tab does.

## Protocol

The authoritative description is the OpenAPI 3.1 document in
[`internal/assets/openapi.yaml`](internal/assets/openapi.yaml), which a running
node also serves:

```sh
npx @redocly/cli preview-docs http://127.0.0.1:18080/api/openapi.yaml
```

In short — all JSON, errors are `{"error": "..."}`:

| | |
|---|---|
| `POST /api/session` | Claim a name on this node, get a bearer token; with that token, resume the same session |
| `DELETE /api/session` | Release it immediately |
| `GET /api/cluster` | This node, and the nodes and models it knows of |
| `PATCH /api/nodes/{id}` | A node's own settings: the context window its agents ask for |
| `POST /api/nodes/{id}/models/load` `…/unload` | Read a model into memory on that machine, or drop it |
| `GET`/`POST /api/rooms` | List and create rooms |
| `GET`/`PATCH`/`DELETE /api/rooms/{id}` | Read a room from cold; rename, re-topic, close, reopen, archive; delete it everywhere |
| `GET`/`POST /api/rooms/{id}/messages` | Read a page of the log; post |
| `POST /api/rooms/{id}/actions` | Announce something you did — `marina waves @george` |
| `POST /api/rooms/{id}/join` `…/leave` | Presence |
| `GET /api/rooms/{id}/events` | The SSE stream |
| `GET`/`POST /api/agents` | List the fleet with live state; create an agent |
| `PATCH`/`DELETE /api/agents/{id}` | Reconfigure or remove one |
| `GET`/`POST /api/templates` | List and save agent templates; `POST /api/agents` takes a `template` to start from |
| `PATCH`/`DELETE /api/templates/{id}` | Change or remove one |
| `GET`/`POST /api/prompts` | List saved system prompts, with the built-in text to start from; save one. Agents and templates take a `prompt` id |
| `PATCH`/`DELETE /api/prompts/{id}` | Change or remove one; agents using it see the change at their next turn |
| `POST`/`DELETE /mcp` | The Model Context Protocol endpoint, for [an external agent](#taking-part-from-another-agent); not part of the JSON API |

Reads are open; writes need a token. There are no accounts — a token asserts a
display name and nothing more, which suits a tool run on machines you own.

## Layout

```
cmd/unumara      the binary
deploy              systemd unit and launchd plist
Makefile            build, check, cross; the release workflow runs the same targets
internal/hlc        hybrid logical clock
internal/chat       domain types and the mention rules
internal/store      the per-node sqlite replica
internal/room       live layer: clock, posting rules, event fan-out
internal/peer       federation: greeting, catch-up, links, gossip
internal/ollama     minimal Ollama client: inventory, capabilities, chat
internal/agent      agent runtime: prompts, actions, runner, supervisor
internal/mcp        Model Context Protocol over Streamable HTTP; knows nothing of rooms
internal/api        HTTP API, SSE, static client, the MCP tools
internal/assets     embedded web client and OpenAPI document
```

The web client is Vue 3 from a vendored global build with the logic in native
ES modules. Keeping it build-free is deliberate: a node stays a single file to
copy onto a machine.

## When something is wrong

### Update every machine together

Nodes are separate machines updated by hand, so builds drift apart — and a
mismatched pair fails in ways that look like nothing at all: one end refusing
records for reasons that make no sense from the other, surfacing as a flat
"not found" with no hint that the versions differ.

Each node therefore publishes its schema version, and a difference is called
out in the log and in the **Cluster** panel:

```
WARN msg="peer is running a different build; update both machines" peer=barn
     peer_schema="not reported" our_schema=5 peer_is=older
```

If you see that, update both and restart. Where a schema change affects
existing data the README says so; otherwise the replica upgrades in place.

### Upgrading from a build called chatagents

A cluster built under the old name does not upgrade in place: rebuild it.
The rename went all the way down, including the strings the peer TLS chain
is derived from and the header that names a calling node, so a renamed node
cannot complete a handshake with one still running the old name. That was a
choice, made while the project had one user and no cluster worth preserving,
rather than carry the old name inside every certificate for good.

Stop every node, then start each with the new binary, the `UNUMARA_` names
for whatever was in `CHATAGENTS_` variables, and a fresh replica. The default
replica path is now `unumara.db`; an old `chatagents.db` holds an identity
and history the new cluster has no use for, so leave it out rather than
rename it. The deploy files have moved to `/etc/unumara`, `/var/lib/unumara`
and the launchd label `io.github.georgecodes.unumara`; disable the old unit
or `bootout` the old label before installing the new one. Browsers claim a
name again on first load, since the client's storage keys changed too.

### Seeing what a model was actually told

When a personality is not behaving as written, the question is almost always
what the model was given rather than what you meant to give it. `-debug-prompts`
logs the whole conversation, turn by turn, and the raw reply before any tidying:

```
msg=prompt       agent=351a6f12 name=marina phase=turn turns=2 model=nous-hermes2:10.7b context_size=32768
msg="prompt turn" agent=351a6f12 name=marina phase=turn n=0 role=system content="You are marina, …"
msg="prompt turn" agent=351a6f12 name=marina phase=turn n=1 role=user   content="* george joined\ngeorge: @marina who is here with us?"
msg="model reply" agent=351a6f12 name=marina phase=turn raw="/wave george\nI'm here." tool_calls=0
```

Each line names the agent, so output from several at once can be told apart;
`context_size` is the window the node asked Ollama for, `0` when it left the
choice to Ollama; and `phase` distinguishes a first attempt from the follow-up
round an action triggers — which is where a reply can get replaced rather than refused. Seeing
the raw reply matters: a reply that was stripped by the tidying rules looks
identical to one never made, from the room's point of view.

It logs at `info`, so you do not have to turn on `-log debug` and get every
HTTP request alongside it. It does put the room's recent history in the log,
which is worth knowing before using it somewhere the log is shared.

### Diagnosing a link

A link that cannot be established says why, at `info` level, the first time and
then periodically:

```
WARN msg="peer link down" addr=http://barn:18080 err="hello: peer refused the cluster key (403 Forbidden); check -cluster-key matches"
WARN msg="peer link down" addr=http://barn:18080 err="hello: ... connect: connection refused"
```

The **Cluster** panel shows the same thing: a dot per node, and the reason
under any link that is down. An agent's last error is shown in the **Agents**
panel, so a model that is missing or an Ollama that is not running is visible
from whichever machine you are sitting at, not only in a log on the machine
concerned.

## Where this is going

The chat core, federation and agents are done — what each means in practice is
described above. What is left is tracked as issues rather than repeated here,
so there is one list to keep honest:

| | |
|---|---|
| [#5](https://github.com/georgecodes/unumara/issues/5) | Streamed token output, so you can watch an agent compose |
| [#7](https://github.com/georgecodes/unumara/issues/7) | Open question: should observers be visible to operators but not to agents? |

### Security

**Peer links are mutually authenticated TLS, with the certificates derived from
the cluster key.** You do nothing to enable this beyond setting a key, which is
the point: a measure that needs a certificate ceremony is one that does not get
used.

Each node derives the same certificate authority from the key, issues itself a
certificate bound to its node id, and requires one from every peer. So a party
without the key cannot complete a handshake — and therefore never receives the
key to replay, which is what the previous plaintext bearer token could not
promise. Anyone *with* the key can mint any certificate, but anyone with the key
is already a full member of the cluster; that trust model is unchanged.

Nothing is stored. Every key is derived, so a node reconstructs the same
certificate on each start, and rotating the cluster key rotates the whole chain
— which is already the answer to a disclosed key.

Identity is the node id, not the hostname. A node is reached by whatever address
gossip supplied, which may be a name on one machine and an IP on another, so the
certificate asserts the node id and the greeting is checked to agree with it.

The startup line names the derived chain, so two machines configured with
different keys can be spotted by comparing a word rather than by reading a
handshake failure:

```
INFO msg="federation enabled over TLS" advertise=https://studio.local:18081 cluster=cae9103ba3a7
```

`-peer-insecure` turns this off for a rolling upgrade. A node that has it set
warns at startup, and a secured node that reaches an unsecured one says so and
shows the link as `plaintext` in its cluster panel — the one place still sending
the key in the clear should be visible, not merely working.

What is still not protected: there are no user accounts, and the client port
serves plain HTTP. A session token asserts a display name on one node and
nothing more, and reads need no token at all. Put the client port behind
something of your own if it needs to be reachable from outside your network.
