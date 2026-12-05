package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"chatagents/internal/chat"
	"chatagents/internal/room"
	"chatagents/internal/store"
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
	if m == nil {
		return chat.Agent{}, fmt.Errorf("%w: this node is running standalone", ErrNoRoute)
	}
	addr, ok := m.addrFor(nodeID)
	if !ok {
		return chat.Agent{}, fmt.Errorf("%w: no link to node %s", ErrNoRoute, nodeID)
	}

	raw, err := json.Marshal(req)
	if err != nil {
		return chat.Agent{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/peer/agents", strings.NewReader(string(raw)))
	if err != nil {
		return chat.Agent{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+m.key)
	httpReq.Header.Set(HeaderNode, m.svc.Identity().NodeID)

	// The manager's client, so a proxied write travels over the same mutually
	// authenticated connection as everything else rather than in the clear.
	resp, err := m.client.Do(httpReq)
	if err != nil {
		return chat.Agent{}, fmt.Errorf("reaching node %s at %s: %w", nodeID, addr, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return chat.Agent{}, err
	}
	if resp.StatusCode == http.StatusForbidden {
		return chat.Agent{}, fmt.Errorf("node %s refused the cluster key", nodeID)
	}

	var res agentWriteResult
	if err := json.Unmarshal(data, &res); err != nil {
		return chat.Agent{}, fmt.Errorf("node %s: %s: %s", nodeID, resp.Status, strings.TrimSpace(string(data)))
	}
	if res.Error != "" {
		status := res.Status
		if status == 0 {
			status = http.StatusBadGateway
		}
		return chat.Agent{}, &RemoteError{Status: status, Message: res.Error}
	}
	if res.Agent == nil {
		return chat.Agent{}, nil // a delete returns no record
	}
	return *res.Agent, nil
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

// AgentWriteStatus maps a room-service error to the status a client should
// see. It lives here so both the local and the proxied path answer alike.
func AgentWriteStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, room.ErrNotHome):
		return http.StatusConflict
	case errors.Is(err, room.ErrAgentDeleted), errors.Is(err, room.ErrTemplateDeleted):
		return http.StatusGone
	case errors.Is(err, room.ErrBadName), errors.Is(err, room.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, store.ErrAgentNameTaken), errors.Is(err, store.ErrTemplateNameTaken):
		return http.StatusConflict
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}
