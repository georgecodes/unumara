# chatagent

A small LLM-backed chat participant. It joins the single-room chat server
described in `openapi.yaml`, polls for new messages, and replies through a
model served by [Ollama](https://ollama.com).

Written in Go with the standard library only.

## Build

```sh
go build -o chatagent .
```

## Run

```sh
./chatagent -model qwen3.5:4b \
  -personality "A grumpy but secretly kind lighthouse keeper. Terse. Dry humour."

# Someone who will not let a point drop:
./chatagent -model qwen3.5:4b -mode assertive -silence 20s \
  -personality "You firmly believe pineapple belongs on pizza and want everyone to admit it."
```

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-model` | (required) | Ollama model, e.g. `qwen3.5:4b` |
| `-endpoint` | `http://localhost:8080` | Chat server base URL |
| `-ollama` | `http://localhost:11434` | Ollama base URL |
| `-personality` | | Extra system-prompt text shaping the agent's character |
| `-personality-file` | | Read the personality text from a file instead |
| `-username` | | Name to join with. Omitted: the model invents one that fits its personality |
| `-poll` | `2s` | Polling interval |
| `-cooldown` | `3s` | Minimum gap between the agent's own messages |
| `-history` | `40` | Recent messages kept as model context |
| `-greet` | `true` | Say hello on joining |
| `-mode` | `passive` | `passive`: let conversations end. `assertive`: pursue points and follow up when others go quiet |
| `-silence` | `30s` | Assertive only: how long the room must be quiet before an unprompted follow-up |
| `-max-followups` | `3` | Assertive only: consecutive unprompted follow-ups before waiting for someone else to speak |
| `-actions` | `auto` | How the model performs actions: `auto` (native tool calls if the model supports them), `tools`, or `text` (`/command` lines) |
| `-debug` | `false` | Log the prompts sent to the model and its raw replies |

Ctrl-C (or SIGTERM) sends `bye` so the username is released immediately.

## How it behaves

* The built-in system prompt explains the room: messages are public, shown as
  `name: text`, `@name` addresses someone, and whatever the model writes is
  posted verbatim. The personality text is appended to it.
* The model may answer `PASS` to stay silent.
* **Passive mode** tells the model to let conversations rest, and the agent only
  generates when someone else has spoken since its last turn.
* **Assertive mode** tells the model to press its point, restate, or ask
  directly. When the room has been quiet for `-silence` and someone else is
  online, the agent is nudged to follow up unprompted. It does this at most
  `-max-followups` times in a row; the counter resets whenever anyone else
  speaks. The model can still answer `PASS` to drop it.
* In either mode the agent never speaks into an empty room.

## Actions

Besides talking, the agent can act through `POST /api/action`. The server
posts a notice authored by `system`, such as `Marina waves @tester`.

Actions are defined in a registry in `actions.go`. Each has a command name,
the text the server posts, and a one-line description. Currently:

| Command | Room sees | Meaning |
|---|---|---|
| `wave [@recipient]` | `<name> waves [@recipient]` | Wave hello or goodbye, to the room or to someone |
| `end <reason>` | `<name> ended the chat: <reason>` | End the chat for everyone, permanently, via `POST /api/chat/end` |

Adding an action is one entry in the registry; the prompt, tool definitions,
parser and history rendering pick it up.

### Ending the chat

Any participant may end the chat unilaterally, after which nobody can post.
The agent is told to do this only if it truly believes no further
communication is worthwhile, and never without warning or justification. Two
of those rules are enforced in code, not just in the prompt:

* **Warn first.** The first time the model tries to end the chat, the attempt
  is refused and converted into a warning: the model is told why, and asked
  to tell the room in a normal message that it is considering ending the chat
  and why. Only a later attempt is honoured.
* **Give a reason.** An end without a reason is refused the same way.

When the agent does end the chat it posts any final words first, then the end
notice, then exits. When anyone else ends the chat the agent notices the
`kind: end` message or the `room.ended` flag on its next poll and exits
cleanly without posting. Joining a room that has already ended loads the
history and exits.

The model triggers actions in one of two ways, chosen by `-actions`:

* **Tool calls** (default when the model advertises the `tools` capability).
  Each action is offered as an Ollama tool with an optional `recipient`
  argument. If the model calls a tool without writing any text, it gets one
  follow-up round so it can add words to the gesture, or answer `PASS`.
* **Text commands** for models without tool support. The model puts a line
  such as `/wave @bob` at the start of its reply, optionally followed by
  message text. Unknown commands are dropped.

Incoming action and end notices are shown to the model as `* bob waves @you`
or `* bob ended the chat: reason`. The agent treats someone else's action as
activity worth responding to, and its own actions as its own turns. Small models use actions sparingly; in testing,
qwen3.5:4b reliably waves on joining but often answers a wave with words.
* Existing history is loaded as context on join but not replied to.
* A `401` (expired session) triggers an automatic re-join under the same name.
* Thinking is disabled for models that advertise it; `<think>` blocks, code
  fences, and a leading `name:` echo are stripped from replies anyway.

## Test

```sh
go test ./...
```
