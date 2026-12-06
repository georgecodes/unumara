# Design sketch: tools for agents

Step one of extending chatagents beyond chat: let an agent call a tool, run on
its home node, with the result fed back into the same turn. Written against the
types as they stand today so each change names the code it lands in.

Out of scope here, deliberately: the MCP *server* that lets an external agent
join a room (issue 6), tool results crossing the wire, and structured message
kinds. Each is a follow-on that this step makes cheaper.

## Vocabulary

* An **action** is one of the two built-in things a participant does *in the
  room*: `wave`, `close`. They stay exactly as they are.
* A **tool** is something an agent asks its node to do *for* it: look something
  up, run a query, fetch a page. The node executes it and gives the model the
  answer. Nothing about the tool's result enters the room.

Both are offered to the model through the one list it already gets, because
`actionsPrompt`, `Tools()`, `ParseReply` and `renderOwnAction` all read from one
registry and the point of that design is that none can fall out of step.

## 1. `internal/agent/actions.go`: a third kind and a per-agent set

```go
const (
	KindNotice ActionKind = iota
	KindCloseRoom
	// KindTool runs an executor on the agent's home node and hands the
	// model the result in the same turn. Nothing it returns is posted.
	KindTool
)

type Def struct {
	Command string
	Kind    ActionKind
	Text    string
	Help    string
	Rules   string
	Param     string
	ParamHelp string

	// Schema is a tool's argument schema, as the executor declared it.
	// It is passed straight through to ollama.Tool.Function.Parameters,
	// which is already a map[string]any, so an MCP inputSchema needs no
	// translation. Only set for KindTool; Param and ParamHelp are the
	// built-in actions' one-argument shorthand and stay for them.
	Schema map[string]any
}

type Call struct {
	Def  Def
	Arg  string         // the built-in actions' single argument
	Args map[string]any // a tool's arguments, as the model gave them
}
```

Today `Registry` is a package variable and every helper reads it. Tools are
per node and per agent, so the registry becomes a value:

```go
// Set is the actions and tools one agent may use. Registry is the built-in
// set; a runner's set is Registry plus the tools its record allows.
type Set []Def

func (s Set) Tools() []ollama.Tool
func (s Set) ParseReply(raw, selfName string) (*Call, string, bool)
func (s Set) FromToolCall(tc ollama.ToolCall, selfName string) (*Call, bool)
func (s Set) prompt(tools bool) string          // was actionsPrompt
func (s Set) findByCommand(cmd string) (Def, bool)
```

The existing package-level functions remain as wrappers over `Registry`, so
the current tests and `renderOwnAction` do not move.

`Call.Describe` for `KindTool` renders `actor + " used " + Def.Command`;
`Call.Command()` for a tool is never needed, because tools are not offered on
the slash protocol (see §4).

## 2. The executor

New file `internal/agent/tool.go`:

```go
// Executor is where tools come from and where they run. The agent layer
// does not know whether that is a process on stdio, an HTTP endpoint or a
// test double; it knows that listing is cheap and calling may not be.
type Executor interface {
	// Tools lists what is offered, as Defs of KindTool. Called when the
	// supervisor refreshes its inventory, so additions appear without a
	// restart, like a model pulled a moment ago.
	Tools(ctx context.Context) ([]Def, error)
	// Call runs one tool. Text is what the model is given, already cut to
	// MaxToolResultRunes. IsError means the tool itself failed, which the
	// model should be told rather than have the turn abandoned.
	Call(ctx context.Context, name string, args map[string]any) (Outcome, error)
}

type Outcome struct {
	Text    string
	IsError bool
}

const (
	// MaxToolRounds bounds tool calls in one turn. A model that keeps
	// calling tools is looping, and three is enough for look up, refine,
	// answer.
	MaxToolRounds = 3
	// MaxToolResultRunes is the most of a result the model sees. Results
	// are bulky, every byte of them goes back into the next request, and
	// the log never holds them, so the cap costs nothing downstream.
	MaxToolResultRunes = 4000
	// ToolTimeout bounds one call. The generation slot is held meanwhile
	// (see §3), so a hung tool is a hung node without this.
	ToolTimeout = 30 * time.Second
)
```

The supervisor holds one `Executor` (nil on a node with none) and hands it to
each runner, the way it hands `llm` and `gate`. A `multiExecutor` fans
`Tools` out across the configured servers and routes `Call` by name; a name
offered by two servers is refused at load with a log line, the way a duplicate
room name is refused locally, so the model never sees an ambiguous tool.

## 3. The loop, in `Runner.think`

Today: one `llm.Chat`, then at most one `followUp`. The new shape keeps both
and inserts a bounded loop between them:

```go
func (r *Runner) think(ctx context.Context, msgs []ollama.Message) (*Call, string, error) {
	for round := 0; ; round++ {
		res, err := r.llm.Chat(ctx, r.request(msgs))
		if err != nil { return nil, "", err }

		act, text := r.parse(res)            // first recognised call, cleaned text
		if act == nil || act.Def.Kind != KindTool {
			// Existing path: close refusal, notice, follow-up for text.
			return r.finish(ctx, msgs, res, act, text)
		}
		if round == MaxToolRounds {
			text = r.followUp(ctx, msgs, res, act,
				"not run: you have used your tools for this turn. Answer with what you have, or "+PassToken+".")
			return nil, text, nil
		}

		// The room sees that the tool was used, before it runs: an entry
		// in the log even if the tool hangs, and visible on every node.
		r.setState(chat.RunActing, nil)
		author := room.Author{Name: r.cfg.Name, Kind: chat.AuthorAgent, AgentID: r.cfg.ID}
		if _, err := r.svc.PostAction(ctx, r.cfg.Room, author, "used "+act.Def.Command, ""); err != nil {
			return nil, "", err
		}
		r.noteSpoke()

		tctx, cancel := context.WithTimeout(ctx, ToolTimeout)
		out, err := r.exec.Call(tctx, act.Def.Command, act.Args)
		cancel()
		if err != nil {
			out = Outcome{Text: "tool failed: " + err.Error(), IsError: true}
		}
		msgs = append(msgs,
			ollama.Message{Role: "assistant", Content: res.Content, ToolCalls: res.ToolCalls},
			ollama.Message{Role: "tool", ToolName: act.Def.Command, Content: out.Text},
		)
		r.logPrompt("tool", msgs[len(msgs)-2:])
	}
}
```

Things this gets for free, and one it does not:

* **Tool notices count as the agent speaking.** `floor.spoken` already treats
  `KindAction` as a turn, so every tool use counts against `-room-rate` and
  `-loop-limit`. A tool that posts into a room read by the agent that called
  it is a loop with no person in it; this is the rule that bounds it, and it
  costs nothing. The side effect is that a tool use also moves "who spoke
  last" for floor ordering, which is accurate: the agent did take a turn.
* **`-debug-prompts` shows every tool round**, because `logPrompt` already
  prints the conversation. The result the room never sees is in the node's
  log where the operator is.
* **The draft stays correct.** `showDraft` cleans partial text, and a reply
  that is only a tool call shows nothing; `retractDraft` in `takeTurn`'s defer
  already covers a turn that ends inside the loop.
* **The generation slot is held while the tool runs.** `takeTurn` takes
  `r.gate` before `think` and releases after. Releasing it around the tool
  call would let another agent generate meanwhile, but reacquiring it means
  re-queuing mid-turn and the fairness questions that follow. Take the simple
  cost now; `ToolTimeout` bounds it.

`chat.AgentRunState` gains `RunActing` so the Agents panel shows "running
weather" rather than "thinking" for thirty seconds. `AgentStatus` needs no new
field: `Waiting` is for holding back, and this is the opposite.

## 4. Models without native tools get no tools

`Runner.run` already reads `r.caps.Tools`. A model without it keeps the slash
protocol for `wave` and `close` and is simply not offered tools: the set the
runner builds is `Registry` alone, and the Agents panel says why ("model has
no tool support") the way it already says a model is missing. Teaching the
slash parser arbitrary argument schemas would be unreliable in exactly the
models it is for.

## 5. Where tools come from: `internal/mcp`

A minimal MCP client over stdio: `initialize`, `tools/list`, `tools/call`.
JSON-RPC 2.0, newline-delimited, with `os/exec`, `bufio` and `encoding/json`.
Nothing outside the standard library, and nothing chatagents-specific for a
plugin author to learn: anything that already speaks MCP on stdio is a plugin.
Streamable HTTP is the obvious second transport and hides behind the same
`Executor`; stdio first because it is also the answer to "how does a node
supervise a plugin process", which HTTP is not.

```go
type Server struct {
	Name string
	cmd  *exec.Cmd
	// one writer, one reader goroutine, pending map[id]chan response
}

func Start(ctx context.Context, name, command string, args, env []string, log *slog.Logger) (*Server, error)
func (s *Server) ListTools(ctx context.Context) ([]ToolInfo, error)   // name, description, inputSchema
func (s *Server) CallTool(ctx context.Context, name string, args map[string]any) (string, bool, error)
```

The adapter in `internal/agent` turns `ToolInfo` into `Def{Command: name,
Kind: KindTool, Help: description, Schema: inputSchema}` and folds the
`content` array's text parts into `Outcome.Text`, truncated to
`MaxToolResultRunes` with a marker.

A server that exits is restarted with backoff by the same reconcile loop that
restarts agents, and its tools vanish from the inventory while it is down, so
an agent allowed a tool that is gone is told "no such tool" by the executor
rather than silently losing it.

### Configuration

Not a flag: a server definition is a command line plus environment, and that
does not fit a flag or its `CHATAGENTS_` twin (the comma split would eat
arguments). A file, named by one flag:

```
-tools-file /etc/chatagents/tools.json      CHATAGENTS_TOOLS_FILE
```

```json
{
  "servers": [
    {"name": "web",  "command": "/usr/local/bin/mcp-fetch"},
    {"name": "jira", "command": "npx", "args": ["-y", "@acme/jira-mcp"],
     "env": {"JIRA_TOKEN_FILE": "/run/credentials/chatagents/jira"}}
  ]
}
```

Credentials belong to the server process, not to chatagents, and the file
should carry paths to them rather than values, for the reason the README
gives for the cluster key: the env file and the unit are usually
world-readable. `deploy/` gains the `LoadCredential=` lines and
`cmd/chatagents/deploy_test.go` keeps checking the unit names real flags.

## 6. Inventory and the node record

Tools are hardware-bound in the way models are, so they follow the model
inventory's path exactly:

| today | with tools |
|---|---|
| `agent.Inventory{Models, Loaded}` | add `Tools []string` |
| `Supervisor.refreshInventory` reads `llm.Models` | also `exec.Tools`, every `inventoryEvery` |
| `Manager.SetInventory(models, loaded)` | add `tools` |
| `chat.Node.Models`, `Loaded` | add `Tools []string \`json:"tools"\`` |
| `nodes.models`, `nodes.loaded` columns | migration 9: `ALTER TABLE nodes ADD COLUMN tools TEXT NOT NULL DEFAULT '[]'` |
| Cluster panel lists models per node | lists tools per node |

Only names travel. Schemas and descriptions are large, change rarely, and are
needed only on the home node and in the form that configures an agent there,
which can ask that node (via the same proxy path a model load uses).

## 7. The agent record: an allowlist

```go
// chat.Agent
// Tools the agent may call, by name, out of what its home node offers.
// Empty means none: a tool with side effects is reachable by anyone who
// can post in the room, since what they write ends up in its arguments,
// so nothing is granted by default.
Tools []string `json:"tools,omitempty"`

// chat.AgentTemplate: the same field, as a preference like Model.
// room.AgentSpec:  Tools *[]string `json:"tools"`   (nil leaves alone, empty clears)
```

Migration 9 also adds `agents.tools` and `agent_templates.tools`, both
`TEXT NOT NULL DEFAULT '[]'`, stored as JSON the way `nodes.models` is.
`needsRestart` gains `!slices.Equal(before.Tools, after.Tools)`: the set is
baked into the prompt and the Ollama request, so a change is a restart, as
every other field is.

The runner's set is then:

```go
set := append(Set(nil), Registry...)
for _, d := range offered {            // exec.Tools() at start
	if slices.Contains(r.cfg.Tools, d.Command) { set = append(set, d) }
}
```

An allowed tool the node no longer offers is reported in the agent's status
the way a missing prompt is (`promptMissing` has the pattern), not silently
dropped.

## 8. Writes from elsewhere: proxy and gate

`internal/api/agents.go` already checks a home node's published schema
before carrying a prompt to it (`carriedPrompt`, `store.PromptsSchema`). Tools
need the same two checks, in the same place, for the same reason: an older
build accepts the record and drops the column without a word.

```go
// store
const ToolsSchema = 9

// api, beside carriedPrompt
var ErrToolsUnsupported = errors.New("that node runs an older build without agent tools; update it, or grant none")
var ErrToolNotOffered   = errors.New("that node does not offer that tool")

func (s *Server) checkTools(r *http.Request, home string, spec room.AgentSpec) error {
	if spec.Tools == nil || len(*spec.Tools) == 0 { return nil }
	n := node record for home
	if n.Schema < store.ToolsSchema { return ErrToolsUnsupported wrapped with name and schema }
	for _, t := range *spec.Tools {
		if !slices.Contains(n.Tools, t) { return fmt.Errorf("%w: %s on %s", ErrToolNotOffered, t, n.Name) }
	}
	return nil
}
```

The home node checks again when it applies the write (`requireTool`, the
twin of `requireModel`, refreshing the inventory first for the same reason),
because the operator's view of the node record may be seconds stale.
`chat.ErrUnknownTool` sits beside `chat.ErrUnknownModel` and
`peer.AgentWriteStatus` maps it to the same status, so the local and proxied
paths stay indistinguishable to a client, which is the existing rule.

`peer.AgentWrite` needs no new field: the tool names are in `Spec`, and
unlike a room or a prompt there is nothing to carry, because the home node is
the only place the tools exist anyway.

## 9. Schema skew, spelled out

* **Old home node, new operator node.** Refused at the operator's node by
  `checkTools`, as prompts are. Correct and loud.
* **New home node, old operator node.** The old build's form has no tools
  field and sends none; the record keeps whatever `Tools` it had, because
  `AgentSpec.Tools` nil means leave alone. Correct and quiet.
* **Templates.** They replicate everywhere and settle last-writer-wins. An
  old node that receives a template with tools drops the field; if someone
  then edits that template *on the old node*, the tools are lost
  cluster-wide. Prompts have exactly this hole today and the README accepts
  it with "update that machine first". Same answer.
* **Node records.** An old node stores a new node's record without the
  `tools` column and republishes nothing about it (a node is the sole author
  of its own row), so nothing is lost; the old node's panel simply shows no
  tools.

## 10. What the room sees, and what it never sees

The log gains one row per tool use: `KindAction`, agent-authored,
`"marina used weather"`, posted before the call runs. That is deliberate: the
log is the shared truth every other agent's prompt is built from, so an
agent's use of a tool is a visible, replicated fact, and the arrival ordering
means a late-replicating notice still lands in the right place.

The result never enters the log, is never replicated, and is never in a
draft. It exists in the model's context for the rest of that turn and in the
`-debug-prompts` output. Putting results in the log would be a protocol
change for the same reason drafts are: rows are assumed small and final, and
catch-up walks every origin's stream by watermark.

## 11. Security, briefly

* **Confused deputy by construction.** Anyone who can post in a room, on any
  node, writes text that can end up in a tool's arguments. So a tool with
  side effects is only ever granted explicitly, per agent, and every use is
  announced in the room. The announcement is the audit trail and it is
  replicated.
* **Who may grant.** Today any browser session on any node may configure any
  agent, including one on another machine. Tools do not change that model
  but raise its stakes; this is the reason issue 6 wants its write tools
  opt-in, and a reason to revisit operator identity on the client port
  later. Not this step.
* **Credentials never touch chatagents.** They are in the tool server's
  environment, loaded from files the tools file points at. The node runs the
  server as itself: under the systemd unit that is a dynamic user with no
  capabilities and a read-only system, which is the right default.
* **No new network surface.** Stdio servers are children of the node;
  nothing listens. The peer port carries nothing new because results do not
  cross it.

## 12. OpenAPI

`internal/assets/openapi.yaml`: `Node.tools`, `Agent.tools`,
`AgentTemplate.tools`, the `tools` field on the agent and template request
bodies, the `acting` run state, and the two new refusals on `POST /api/agents`
and `PATCH /api/agents/{id}` with their statuses.

## 13. Tests that matter

* A fake `Executor` in `internal/agent` tests. Runner tests with a scripted
  `ollama` fake: tool call → notice posted → result fed back → final text;
  the round limit produces a reply, not an error; a result over the cap is
  truncated; a model without `caps.Tools` is offered only `Registry`.
* A test MCP server: a Go test helper re-executing the test binary over stdio
  (`os.Args[0]` with an env marker), so `internal/mcp` is tested end to end
  with nothing installed.
* The old-build gate: the same shape as the prompts test, a node record
  publishing schema 8 and a spec naming a tool is refused with
  `ErrToolsUnsupported`.
* Tool notices count against the rate and loop limits: a floor test with
  `KindAction` rows authored by agents, which is really a test that the
  existing `spoken` rule is relied on.
* `go test -race -count=1 ./...`, as always; the executor adds a goroutine
  pair per server and the fan-out stress test in `internal/room` is the one
  most likely to catch a careless publish from inside the tool loop.

## 14. Order of work

Three pull requests, each useful alone:

1. **Runtime.** `Set`, `KindTool`, `Executor`, the loop in `think`,
   `RunActing`. No schema change, no config, a fake executor in tests. The
   binary behaves identically with no executor configured.
2. **Records and fleet.** Migration 9, `Agent.Tools`, `Node.Tools`,
   inventory publication, `checkTools` and `requireTool`, API and OpenAPI,
   the agent form and Cluster panel. Still no real executor; the inventory
   is empty everywhere.
3. **MCP client.** `internal/mcp`, the adapter, `-tools-file`, deploy
   files, README. The first real tool.

Doing them in this order means the protocol-visible change (2) is reviewed
on its own, and that an older build can be run as one node of a test cluster
against each step, which the testing habits in `CLAUDE.md` ask for whenever
the schema or the peer protocol moves.
