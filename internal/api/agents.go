package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"unumara/internal/chat"
	"unumara/internal/peer"
	"unumara/internal/room"
	"unumara/internal/store"
)

// Agent endpoints read from the local replica and write through the agent's
// home node.
//
// Reading is local because every node holds the whole fleet's configuration.
// Writing is not: only the node that runs an agent writes its record, so a
// request about an agent elsewhere is forwarded there. The alternative —
// letting any node write any record and settling the conflict — would mean
// accepting "start this model" on a machine that has neither the model nor the
// GPU, and discovering the problem later or never.
//
// The writes are shared with the MCP tools, so each is a function of a
// context and a spec that reports its failure as an httpError: every step has
// its own wording — "no such room", a prompt the home node cannot hold, a
// machine that cannot be reached — and both surfaces relay it as it stands.

func (s *Server) handleListAgents(w http.ResponseWriter, r *http.Request) {
	statuses, err := s.agentStatuses(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"agents": statuses})
}

// agentStatuses is the fleet with live state where this node knows it. With
// no supervisor here the configuration is reported without live state rather
// than pretending to know what is running.
func (s *Server) agentStatuses(ctx context.Context) ([]chat.AgentStatus, error) {
	if s.agents != nil {
		return s.agents.Status(ctx)
	}
	agents, err := s.svc.Agents(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]chat.AgentStatus, 0, len(agents))
	for _, a := range agents {
		out = append(out, chat.AgentStatus{Agent: a, State: chat.RunRemote})
	}
	return out, nil
}

func (s *Server) handleCreateAgent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.AgentSpec
	if !decode(w, r, &spec) {
		return
	}
	agent, err := s.createAgent(r.Context(), spec)
	if err != nil {
		s.failWith(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, agent)
}

// createAgent writes a new agent here or, for one homed elsewhere, forwards
// the write there.
func (s *Server) createAgent(ctx context.Context, spec room.AgentSpec) (chat.Agent, error) {
	self := s.svc.Identity().NodeID
	if spec.Home == "" {
		spec.Home = self
	}
	// Expand a template here, where the operator is, before the spec goes
	// anywhere: this node is the one certain to hold what they just saved.
	spec, err := s.svc.FromTemplate(ctx, spec)
	if err != nil {
		return chat.Agent{}, s.templateError(err)
	}

	if spec.Home != self {
		write := peer.AgentWrite{Op: peer.OpCreate, Spec: spec}
		// Check the room here, where the operator is, so a mistyped id is a
		// clear local error rather than a puzzling one from another machine —
		// and carry the record so the home node need not already know it.
		if write.Room, err = s.carriedRoom(ctx, spec); err != nil {
			return chat.Agent{}, s.roomError(*spec.Room, err)
		}
		if write.Prompt, err = s.carriedPrompt(ctx, spec.Home, spec); err != nil {
			return chat.Agent{}, s.promptError(err)
		}
		agent, err := s.proxy(ctx, spec.Home, write)
		if err != nil {
			return chat.Agent{}, s.proxyError(spec.Home, roomlessOnOldBuild(spec, err))
		}
		return agent, nil
	}
	agent, err := s.svc.CreateAgent(ctx, spec)
	if err != nil {
		return chat.Agent{}, s.agentError(err)
	}
	return agent, nil
}

func (s *Server) handlePatchAgent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.AgentSpec
	if !decode(w, r, &spec) {
		return
	}
	agent, err := s.updateAgent(r.Context(), r.PathValue("id"), spec)
	if err != nil {
		s.failWith(w, err)
		return
	}
	writeJSON(w, http.StatusOK, agent)
}

// updateAgent changes an agent here or through its home node.
func (s *Server) updateAgent(ctx context.Context, id string, spec room.AgentSpec) (chat.Agent, error) {
	existing, err := s.svc.Agent(ctx, id)
	if err != nil {
		return chat.Agent{}, s.agentError(err)
	}

	if existing.Home != s.svc.Identity().NodeID {
		write := peer.AgentWrite{Op: peer.OpUpdate, ID: id, Spec: spec}
		if spec.Room != nil && *spec.Room != existing.Room {
			if write.Room, err = s.carriedRoom(ctx, spec); err != nil {
				return chat.Agent{}, s.roomError(*spec.Room, err)
			}
		}
		if write.Prompt, err = s.carriedPrompt(ctx, existing.Home, spec); err != nil {
			return chat.Agent{}, s.promptError(err)
		}
		agent, err := s.proxy(ctx, existing.Home, write)
		if err != nil {
			return chat.Agent{}, s.proxyError(existing.Home, err)
		}
		// A build from before agents could stand outside a room reads "" as
		// "leave the room alone" and answers with the agent still seated.
		// Say so, rather than let the operator take the unchanged record for
		// a success.
		if spec.Room != nil && *spec.Room == "" && agent.Room != "" {
			return chat.Agent{}, &httpError{http.StatusConflict,
				"node " + existing.Home + " runs an older build that cannot take an agent out of its room; update it"}
		}
		return agent, nil
	}
	agent, err := s.svc.UpdateAgent(ctx, id, spec)
	if err != nil {
		return chat.Agent{}, s.agentError(err)
	}
	return agent, nil
}

func (s *Server) handleDeleteAgent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if err := s.deleteAgent(r.Context(), r.PathValue("id")); err != nil {
		s.failWith(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// deleteAgent tombstones an agent here or through its home node. Deleting
// twice is a no-op, not an error: a client that double-clicks has nothing to
// be told off about.
func (s *Server) deleteAgent(ctx context.Context, id string) error {
	// Tombstones included, so a repeat delete can still be routed.
	existing, err := s.svc.AgentRecord(ctx, id)
	if err != nil {
		return s.agentError(err)
	}
	if existing.Deleted {
		return nil
	}
	if existing.Home != s.svc.Identity().NodeID {
		if _, err := s.proxy(ctx, existing.Home, peer.AgentWrite{Op: peer.OpDelete, ID: id}); err != nil {
			return s.proxyError(existing.Home, err)
		}
		return nil
	}
	if err := s.svc.DeleteAgent(ctx, id); err != nil {
		return s.agentError(err)
	}
	return nil
}

// proxy forwards an agent write to its home node.
func (s *Server) proxy(ctx context.Context, home string, write peer.AgentWrite) (chat.Agent, error) {
	if s.links == nil {
		return chat.Agent{}, peer.ErrNoRoute
	}
	s.log.Info("forwarding an agent write to its home node", "op", write.Op, "home", home)
	return s.links.WriteAgentAt(ctx, home, write)
}

// proxyError explains a failed forward. A home node that cannot be reached is
// a 503 and says so plainly, because the operator's next question is "is that
// machine up?" and no other code answers it.
func (s *Server) proxyError(home string, err error) error {
	var remote *peer.RemoteError
	switch {
	case errors.As(err, &remote):
		return &httpError{remote.Status, remote.Message}
	case errors.Is(err, peer.ErrNoRoute):
		return &httpError{http.StatusServiceUnavailable,
			"node " + home + " runs that agent and is not reachable from here, so the change was not made"}
	default:
		s.log.Error("forwarding an agent write", "home", home, "err", err)
		return &httpError{http.StatusBadGateway, "could not reach node " + home + ": " + err.Error()}
	}
}

// carriedRoom fetches the room a spec names, to travel with a proxied write.
// Nil when the spec names none: an agent may be created in no room, and
// taking one out of its room needs nothing carried.
func (s *Server) carriedRoom(ctx context.Context, spec room.AgentSpec) (*chat.Room, error) {
	if spec.Room == nil || *spec.Room == "" {
		return nil, nil
	}
	rm, err := s.svc.Room(ctx, *spec.Room)
	if err != nil {
		return nil, err
	}
	return &rm, nil
}

// roomlessOnOldBuild explains a home node's refusal to create an agent in no
// room. A build from before that was allowed answers that it has no room "",
// which is true and no help; the operator's remedy is to update that machine
// or pick a room.
func roomlessOnOldBuild(spec room.AgentSpec, err error) error {
	var remote *peer.RemoteError
	if (spec.Room == nil || *spec.Room == "") && errors.As(err, &remote) && remote.Status == http.StatusNotFound {
		return &peer.RemoteError{Status: http.StatusConflict,
			Message: "node " + spec.Home + " runs an older build that needs a room for every agent; update it, or choose a room"}
	}
	return err
}

// roomError explains a request naming a room that does not exist here, saying
// which room rather than a bare "not found".
func (s *Server) roomError(id string, err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return &httpError{http.StatusNotFound, "no such room: " + id}
	}
	return s.statusError(err)
}

// ErrPromptUnsupported reports a home node too old to hold a saved prompt.
var ErrPromptUnsupported = errors.New("that node runs an older build without saved prompts; update it, or use the built-in prompt")

// carriedPrompt fetches the saved prompt a spec names, to travel with a
// proxied write. Checked here, where the operator is, for the same reason the
// room is: they may have saved it a moment ago, and this node is the one
// certain to hold it. Nil when the spec leaves the prompt alone or clears it.
//
// It also refuses a home node whose published schema predates prompts. Such a
// node accepts the write and drops the field, and an agent that quietly runs on
// the built-in text when the operator chose otherwise is worse than a refusal.
func (s *Server) carriedPrompt(ctx context.Context, home string, spec room.AgentSpec) (*chat.Prompt, error) {
	if spec.Prompt == nil || *spec.Prompt == "" {
		return nil, nil
	}
	p, err := s.svc.Prompt(ctx, *spec.Prompt)
	if err != nil {
		return nil, err
	}
	nodes, err := s.svc.Store().Nodes(ctx)
	if err != nil {
		return nil, err
	}
	for _, n := range nodes {
		if n.ID == home && n.Schema < store.PromptsSchema {
			return nil, fmt.Errorf("%w (%s publishes schema %d)", ErrPromptUnsupported, n.Name, n.Schema)
		}
	}
	return &p, nil
}

// agentError maps an agent-write error to a status, using the same mapping
// the proxied path uses so a client cannot tell which path it took.
func (s *Server) agentError(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		// Say what was not found: on this path it is always the agent, and a
		// model reading the message is more likely to give a wrong id than
		// a wrong anything else.
		return &httpError{http.StatusNotFound, "no such agent: " + err.Error()}
	}
	status := peer.AgentWriteStatus(err)
	if status == http.StatusInternalServerError {
		// Anything unmapped is a bug rather than a bad request.
		s.log.Error("agent write failed", "err", err)
		return &httpError{http.StatusInternalServerError, "internal error"}
	}
	return &httpError{status, err.Error()}
}
