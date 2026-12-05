# Chatroom

A simple local HTTP chatroom: a Go server backed by sqlite, with a Vue web
client served from the same binary. Everything is logged to stdout.

## Run

```sh
go build -o chatroom . && ./chatroom
```

Then open http://127.0.0.1:8080 in one or more browser tabs.

Flags:

| Flag        | Default          | Meaning                                              |
|-------------|------------------|------------------------------------------------------|
| `-addr`     | `127.0.0.1:8080` | Listen address                                       |
| `-db`       | `chatroom.db`    | sqlite file (created on first run)                   |
| `-user-ttl` | `2m`             | Inactivity after which a username is released        |

Tests: `go test ./...`

## Protocol

The authoritative description is the OpenAPI 3.1 document in
[`openapi.yaml`](openapi.yaml). The running server also serves it at
`GET /api/openapi.yaml`, so any OpenAPI tool can be pointed at a live instance,
for example:

```sh
npx @redocly/cli preview-docs http://127.0.0.1:8080/api/openapi.yaml
```

The summary below is kept in step with the spec. All requests and responses
are JSON. Errors are `{"error": "..."}`.

### `POST /api/chat/hello` — join

```json
{"username": "alice"}
```

Usernames are 1–32 characters from `A-Z a-z 0-9 _ . -`, compared
case-insensitively. Returns `200` with a session token, or `409` if the name
belongs to an active user.

```json
{"username": "alice", "token": "9112a73f..."}
```

### `POST /api/chat` — send and/or receive

```json
{"username": "alice", "token": "9112a73f...", "text": "hello", "since": 0}
```

`text` is optional; an empty string just polls. `since` is the highest message
ID the client has already seen (`0` for full history). Returns messages with a
higher ID (oldest first, up to 200) plus the active user list:

```json
{
  "messages": [{"id": 1, "kind": "chat", "username": "alice", "text": "@bob hello", "mentions": ["bob"], "created_at": "2026-12-04T12:53:19.345Z"}],
  "users": ["alice", "bob"],
  "room": {"ended": false}
}
```

#### Mentions

Participants address one another with `@username` anywhere in the text. All
messages remain public. The server extracts mentions when a message is posted,
resolves them case-insensitively against the users online at that moment (so
`@BOB` is stored as `bob`), drops trailing `.`/`-` punctuation that is not part
of a name, and returns them in `mentions`. A mention of someone not online is
kept as typed. The web client highlights mentions, marks messages addressed to
you, offers autocomplete when you type `@`, and inserts `@name` when you click a
name in the sidebar or on a message.

Returns `401` if the username/token pair is unknown or has expired; the client
should call `hello` again.

### `POST /api/action` — announce an action

```json
{"username": "alice", "token": "9112a73f...", "text": "hands a cup of tea to", "recipient": "bob", "since": 42}
```

Posts a public notice of something the caller did, authored by the reserved
user `system` rather than by the caller. `text` is required; `recipient` is
optional. The stored message has `kind: "action"`, `actor`, and `recipient`,
and its text reads `alice hands a cup of tea to @bob` (the recipient is
appended as a mention unless the text already mentions them). The response is
the same shape as `/api/chat`. In the web client, type `/me <action>` to
perform one; the first `@name` in the text becomes the recipient.

### `POST /api/chat/end` — end the chat

```json
{"username": "bob", "token": "4f0c1e9a...", "reason": "we're done here", "since": 42}
```

Any participant may end the chat. The room is marked over (persisted in
sqlite), a final `kind: "end"` notice from `system` is recorded, and from then
on `/api/chat` with text and `/api/action` return `409 {"error": "the chat has
ended"}`. Polling, `hello` and `bye` keep working so the history stays
readable. `reason` is optional (at most 500 characters). Ending an already
ended chat returns `409`. The response has the `/api/chat` shape.

Every `hello` and `/api/chat`-shaped response includes the room state:

```json
"room": {"ended": true, "ended_at": "2026-12-04T15:40:00.000Z", "ended_by": "bob", "reason": "we're done here"}
```

In the web client, the **End chat** button in the header asks for confirmation
and an optional reason, then disables the composer for everyone and shows a
banner.

### `GET /api/openapi.yaml` — specification

Returns this API's OpenAPI document as `application/yaml`.

### `POST /api/chat/bye` — leave

```json
{"username": "alice", "token": "9112a73f..."}
```

Releases the username immediately. Returns `204`.

## Design notes

Compared with IDEA.md, a few details were pinned down:

- **Cursor-based polling.** "New messages" is defined by the client-supplied
  `since` ID, so the server keeps no per-client read state.
- **Session tokens.** `hello` returns a token that must accompany every
  subsequent request, so one user cannot post as another.
- **Username release.** Since users are persisted, a name would otherwise be
  locked forever after one use. A name is free again once its holder has been
  inactive for `-user-ttl` or has called `bye`. Messages are kept indefinitely.
- **Actions are messages.** An action is stored in the same table and stream
  as chat, with `kind: "action"`, so clients get one ordered history and the
  `since` cursor covers both. The reserved author `system` keeps "who said it"
  distinct from "who did it" (`actor`).
- **Ending is a one-way, persisted switch.** The single `room` row records
  who ended the chat and when, so a restart does not reopen it. The check is
  made on every post rather than cached, which is cheap in sqlite and avoids
  any stale in-memory state.
- **Mentions are server-resolved.** Storing `mentions` alongside each message
  means any client (not just the Vue one) can tell who a message addresses
  without re-implementing the parsing rules.
- **Vue client is self-contained.** Vue 3 is vendored in `web/` and embedded
  into the binary, so no build step, CDN, or CORS configuration is needed.
