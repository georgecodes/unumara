package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"unumara/internal/chat"
	"unumara/internal/room"
	"unumara/internal/store"
)

// Agent writes are proxied rather than replicated both ways.
//
// An agent's record is only ever written by the node that runs it, which keeps
// authority where the hardware is: there is no model to start on a machine you
// cannot reach, and no sense in letting two nodes disagree about whether an
// agent is enabled. So configuring an agent from elsewhere is a request to its
// home node, and if that node is unreachable the request fails plainly instead
// of being accepted and quietly lost.

// AgentOp is which change a proxied write makes.
type AgentOp string

const (
	OpCreate AgentOp = "create"
	OpUpdate AgentOp = "update"
	OpDelete AgentOp = "delete"
)

// AgentWrite is a request to change an agent, carried to its home node.
type AgentWrite struct {
	Op   AgentOp        `json:"op"`
	ID   string         `json:"id,omitempty"`
	Spec room.AgentSpec `json:"spec"`
	// Room is the record for Spec.Room, sent along so the home node can
	// act on a room it has not heard of yet.
	//
	// Rooms replicate asynchronously, so creating a room and immediately
	// putting an agent in it on another machine is a race the operator did
	// nothing wrong to lose. The node taking the request has the room in
	// hand; carrying it removes the race rather than reporting it.
	Room *chat.Room `json:"room,omitempty"`
	// Prompt is the saved prompt Spec.Prompt names, carried for the same
	// reason as Room: it was saved a moment ago on the node taking the
	// request, and the home node may not have it yet.
	Prompt *chat.Prompt `json:"prompt,omitempty"`
}

// agentWriteResult is the home node's answer. The status is carried so the
// node that took the original request can mirror it back to its own client
// rather than flatten every failure into one code.
type agentWriteResult struct {
	Agent  *chat.Agent `json:"agent,omitempty"`
	Error  string      `json:"error,omitempty"`
	Status int         `json:"status,omitempty"`
}

// ErrNoRoute is returned when the agent's home node is not currently linked.
var ErrNoRoute = errors.New("that node is not reachable from here")

// RemoteError is a failure reported by the home node, carrying the status it
// used so the caller can answer its own client faithfully.
type RemoteError struct {
	Status  int
	Message string
}

func (e *RemoteError) Error() string { return e.Message }

// WriteAgentAt asks the node that runs an agent to make a change, and returns
// the record it wrote.
func (m *Manager) WriteAgentAt(ctx context.Context, nodeID string, req AgentWrite) (chat.Agent, error) {
	var res agentWriteResult
	if err := m.postTo(ctx, nodeID, "/peer/agents", req, &res); err != nil {
		return chat.Agent{}, err
	}
	if res.Error != "" {
		return chat.Agent{}, remoteError(res.Status, res.Error)
	}
	if res.Agent == nil {
		return chat.Agent{}, nil // a delete returns no record
	}
	return *res.Agent, nil
}

// Models in memory are managed the same way as agent records, and for the
// same reason: only the machine with the hardware can load a model into it.
// A request to warm a model up on another node, or drop it, is carried to
// that node and fails plainly if it cannot be reached.

// ModelOp is which change a proxied model write makes.
type ModelOp string

const (
	OpLoad   ModelOp = "load"
	OpUnload ModelOp = "unload"
)

// ModelWrite is a request to load or unload a model, carried to the node
// whose Ollama holds it.
type ModelWrite struct {
	Op    ModelOp `json:"op"`
	Model string  `json:"model"`
}

// modelWriteResult is the home node's answer: its node record as it stands
// after the change, so the requesting node can show what is now in memory
// without waiting for the record to replicate.
type modelWriteResult struct {
	Node   *chat.Node `json:"node,omitempty"`
	Error  string     `json:"error,omitempty"`
	Status int        `json:"status,omitempty"`
}

// ModelHost loads and unloads models on this machine's Ollama. The agent
// supervisor implements it; the peer layer only carries requests to it.
type ModelHost interface {
	LoadModel(ctx context.Context, model string) error
	UnloadModel(ctx context.Context, model string) error
	// NodeRecord is this node's record after the change, for the answer.
	NodeRecord(ctx context.Context) (chat.Node, error)
}

// ErrNoModelHost is returned for a model write on a node that hosts none.
var ErrNoModelHost = errors.New("this node hosts no models")

// WriteModelAt asks the node whose Ollama holds a model to load or unload it,
// and returns that node's record afterwards.
func (m *Manager) WriteModelAt(ctx context.Context, nodeID string, req ModelWrite) (chat.Node, error) {
	var res modelWriteResult
	if err := m.postTo(ctx, nodeID, "/peer/models", req, &res); err != nil {
		return chat.Node{}, err
	}
	if res.Error != "" {
		return chat.Node{}, remoteError(res.Status, res.Error)
	}
	if res.Node == nil {
		return chat.Node{}, fmt.Errorf("node %s answered without its record", nodeID)
	}
	return *res.Node, nil
}

// A node's own settings — so far the context window its agents ask for — are
// carried to that node for the same reason models are: the memory a window
// costs belongs to that machine, and only that machine writes its record.

// NodeWrite is a request to change a node's settings, carried to that node.
// Each field is a pointer so that a write names only what it changes.
type NodeWrite struct {
	// ContextSize is the window, in tokens, every agent on the node is to
	// ask Ollama for; zero leaves it to Ollama.
	ContextSize *int `json:"context_size,omitempty"`
}

// WriteNodeAt asks a node to change its own settings, and returns its record
// afterwards. The answer has the same shape as a model write's, since both
// are "the node as it now stands".
func (m *Manager) WriteNodeAt(ctx context.Context, nodeID string, req NodeWrite) (chat.Node, error) {
	var res modelWriteResult
	if err := m.postTo(ctx, nodeID, "/peer/nodes", req, &res); err != nil {
		return chat.Node{}, err
	}
	if res.Error != "" {
		return chat.Node{}, remoteError(res.Status, res.Error)
	}
	if res.Node == nil {
		return chat.Node{}, fmt.Errorf("node %s answered without its record", nodeID)
	}
	return *res.Node, nil
}

// postTo sends a proxied write to the link serving a node and decodes the
// answer into res. It is the transport the proxied writes share: the same
// mutually authenticated connection as everything else, the same errors for a
// node that is not linked or refuses the key.
func (m *Manager) postTo(ctx context.Context, nodeID, path string, req, res any) error {
	if m == nil {
		return fmt.Errorf("%w: this node is running standalone", ErrNoRoute)
	}
	addr, ok := m.addrFor(nodeID)
	if !ok {
		return fmt.Errorf("%w: no link to node %s", ErrNoRoute, nodeID)
	}

	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+path, strings.NewReader(string(raw)))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+m.key)
	httpReq.Header.Set(HeaderNode, m.svc.Identity().NodeID)

	// The manager's client, so a proxied write travels over the same mutually
	// authenticated connection as everything else rather than in the clear.
	resp, err := m.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("reaching node %s at %s: %w", nodeID, addr, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("node %s refused the cluster key", nodeID)
	}
	if err := json.Unmarshal(data, res); err != nil {
		return fmt.Errorf("node %s: %s: %s", nodeID, resp.Status, strings.TrimSpace(string(data)))
	}
	return nil
}

// remoteError wraps a failure the home node reported, defaulting the status
// when an older build sent none.
func remoteError(status int, msg string) error {
	if status == 0 {
		status = http.StatusBadGateway
	}
	return &RemoteError{Status: status, Message: msg}
}

// addrFor returns the address of the link serving a node.
func (m *Manager) addrFor(nodeID string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	addr, ok := m.owner[nodeID]
	return addr, ok
}

// handleAgentWrite applies a change to an agent this node runs. The node that
// took the operator's request has already decided we are the home.
func (h *Handler) handleAgentWrite(w http.ResponseWriter, r *http.Request) {
	var req AgentWrite
	if !decode(w, r, &req) {
		return
	}
	from := peerID(r)
	h.log.Info("agent write from peer", "op", req.Op, "agent", req.ID, "peer", from)

	var (
		agent chat.Agent
		err   error
	)
	// Learn the room before acting on it. Applying it is idempotent and
	// settles like any replicated copy, so this cannot overwrite anything
	// newer we already hold.
	if req.Room != nil {
		if _, err := h.svc.ApplyRoom(r.Context(), *req.Room, from); err != nil {
			h.log.Warn("applying the room carried with an agent write",
				"room", req.Room.ID, "peer", from, "err", err)
		}
	}
	if req.Prompt != nil {
		if _, err := h.svc.ApplyPrompt(r.Context(), *req.Prompt, from); err != nil {
			h.log.Warn("applying the prompt carried with an agent write",
				"prompt", req.Prompt.ID, "peer", from, "err", err)
		}
	}

	switch req.Op {
	case OpCreate:
		req.Spec.Home = h.svc.Identity().NodeID
		agent, err = h.svc.CreateAgent(r.Context(), req.Spec)
	case OpUpdate:
		agent, err = h.svc.UpdateAgent(r.Context(), req.ID, req.Spec)
	case OpDelete:
		err = h.svc.DeleteAgent(r.Context(), req.ID)
	default:
		writeJSON(w, agentWriteResult{
			Error: fmt.Sprintf("unknown agent operation %q", req.Op), Status: http.StatusBadRequest,
		})
		return
	}
	if err != nil {
		writeJSON(w, agentWriteResult{Error: err.Error(), Status: AgentWriteStatus(err)})
		return
	}
	if req.Op == OpDelete {
		writeJSON(w, agentWriteResult{})
		return
	}
	writeJSON(w, agentWriteResult{Agent: &agent})
}

// handleModelWrite loads or unloads a model on this node's Ollama. The node
// that took the operator's request has already decided the model lives here.
func (h *Handler) handleModelWrite(w http.ResponseWriter, r *http.Request) {
	var req ModelWrite
	if !decode(w, r, &req) {
		return
	}
	h.log.Info("model write from peer", "op", req.Op, "model", req.Model, "peer", peerID(r))

	host := h.peers.modelHost()
	if host == nil {
		writeJSON(w, modelWriteResult{Error: ErrNoModelHost.Error(), Status: ModelWriteStatus(ErrNoModelHost)})
		return
	}
	var err error
	switch req.Op {
	case OpLoad:
		err = host.LoadModel(r.Context(), req.Model)
	case OpUnload:
		err = host.UnloadModel(r.Context(), req.Model)
	default:
		writeJSON(w, modelWriteResult{
			Error: fmt.Sprintf("unknown model operation %q", req.Op), Status: http.StatusBadRequest,
		})
		return
	}
	if err != nil {
		writeJSON(w, modelWriteResult{Error: err.Error(), Status: ModelWriteStatus(err)})
		return
	}
	node, err := host.NodeRecord(r.Context())
	if err != nil {
		writeJSON(w, modelWriteResult{Error: err.Error(), Status: http.StatusInternalServerError})
		return
	}
	// Self is meaningful only to whoever is reading; the requesting node
	// must not be told that our record is its own.
	node.Self = false
	writeJSON(w, modelWriteResult{Node: &node})
}

// handleNodeWrite changes this node's own settings on another node's behalf.
// Refused on a node that hosts no agents, as a model write is: a context size
// means nothing on a machine with no Ollama, and accepting it would show an
// operator a setting that does nothing.
func (h *Handler) handleNodeWrite(w http.ResponseWriter, r *http.Request) {
	var req NodeWrite
	if !decode(w, r, &req) {
		return
	}
	h.log.Info("node settings write from peer", "peer", peerID(r))

	if h.peers.modelHost() == nil {
		writeJSON(w, modelWriteResult{Error: ErrNoModelHost.Error(), Status: NodeWriteStatus(ErrNoModelHost)})
		return
	}
	if req.ContextSize == nil {
		writeJSON(w, modelWriteResult{Error: "a node write must name a setting to change", Status: http.StatusBadRequest})
		return
	}
	node, err := h.svc.SetContextSize(r.Context(), *req.ContextSize)
	if err != nil {
		writeJSON(w, modelWriteResult{Error: err.Error(), Status: NodeWriteStatus(err)})
		return
	}
	// Self is meaningful only to whoever is reading; the requesting node
	// must not be told that our record is its own.
	node.Self = false
	writeJSON(w, modelWriteResult{Node: &node})
}

// NodeWriteStatus maps a node-settings error to the status a client should
// see, so the local and the proxied path answer alike.
func NodeWriteStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, ErrNoModelHost):
		return http.StatusConflict
	case errors.Is(err, room.ErrInvalid):
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

// ModelWriteStatus maps a model-write error to the status a client should see,
// so the local and the proxied path answer alike. A failure from Ollama
// itself is the one case left unmapped: it is reported as a bad gateway, with
// Ollama's message, because the operator's next step is on that machine.
func ModelWriteStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, ErrNoModelHost):
		return http.StatusConflict
	case errors.Is(err, chat.ErrUnknownModel):
		return http.StatusNotFound
	}
	return http.StatusBadGateway
}

// AgentWriteStatus maps a room-service error to the status a client should
// see. It lives here so both the local and the proxied path answer alike.
func AgentWriteStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, room.ErrNotHome):
		return http.StatusConflict
	case errors.Is(err, room.ErrAgentDeleted), errors.Is(err, room.ErrTemplateDeleted),
		errors.Is(err, room.ErrPromptDeleted), errors.Is(err, room.ErrRoomDeleted):
		return http.StatusGone
	case errors.Is(err, room.ErrBadName), errors.Is(err, room.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, store.ErrAgentNameTaken), errors.Is(err, store.ErrTemplateNameTaken),
		errors.Is(err, store.ErrPromptNameTaken):
		return http.StatusConflict
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}
