package api

import (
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

func (s *Server) handleListAgents(w http.ResponseWriter, r *http.Request) {
	if s.agents != nil {
		statuses, err := s.agents.Status(r.Context())
		if err != nil {
			s.failErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"agents": statuses})
		return
	}
	// No supervisor on this node: report the configuration without live state
	// rather than pretend to know what is running.
	agents, err := s.svc.Agents(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	out := make([]chat.AgentStatus, 0, len(agents))
	for _, a := range agents {
		out = append(out, chat.AgentStatus{Agent: a, State: chat.RunRemote})
	}
	writeJSON(w, http.StatusOK, map[string]any{"agents": out})
}

func (s *Server) handleCreateAgent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.AgentSpec
	if !decode(w, r, &spec) {
		return
	}
	self := s.svc.Identity().NodeID
	if spec.Home == "" {
		spec.Home = self
	}
	// Expand a template here, where the operator is, before the spec goes
	// anywhere: this node is the one certain to hold what they just saved.
	spec, err := s.svc.FromTemplate(r.Context(), spec)
	if err != nil {
		s.failTemplate(w, err)
		return
	}

	if spec.Home != self {
		write := peer.AgentWrite{Op: peer.OpCreate, Spec: spec}
		// Check the room here, where the operator is, so a mistyped id is a
		// clear local error rather than a puzzling one from another machine —
		// and carry the record so the home node need not already know it.
		if write.Room, err = s.carriedRoom(r, spec); err != nil {
			s.failRoom(w, *spec.Room, err)
			return
		}
		if write.Prompt, err = s.carriedPrompt(r, spec.Home, spec); err != nil {
			s.failPrompt(w, err)
			return
		}
		agent, err := s.proxy(r, spec.Home, write)
		if err != nil {
			s.failProxy(w, spec.Home, roomlessOnOldBuild(spec, err))
			return
		}
		writeJSON(w, http.StatusCreated, agent)
		return
	}
	agent, err := s.svc.CreateAgent(r.Context(), spec)
	if err != nil {
		s.failAgent(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, agent)
}

func (s *Server) handlePatchAgent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.AgentSpec
	if !decode(w, r, &spec) {
		return
	}
	id := r.PathValue("id")
	existing, err := s.svc.Agent(r.Context(), id)
	if err != nil {
		s.failAgent(w, err)
		return
	}

	if existing.Home != s.svc.Identity().NodeID {
		write := peer.AgentWrite{Op: peer.OpUpdate, ID: id, Spec: spec}
		if spec.Room != nil && *spec.Room != existing.Room {
			if write.Room, err = s.carriedRoom(r, spec); err != nil {
				s.failRoom(w, *spec.Room, err)
				return
			}
		}
		if write.Prompt, err = s.carriedPrompt(r, existing.Home, spec); err != nil {
			s.failPrompt(w, err)
			return
		}
		agent, err := s.proxy(r, existing.Home, write)
		if err != nil {
			s.failProxy(w, existing.Home, err)
			return
		}
		// A build from before agents could stand outside a room reads "" as
		// "leave the room alone" and answers with the agent still seated.
		// Say so, rather than let the operator take the unchanged record for
		// a success.
		if spec.Room != nil && *spec.Room == "" && agent.Room != "" {
			fail(w, http.StatusConflict, "node "+existing.Home+" runs an older build that cannot take an agent out of its room; update it")
			return
		}
		writeJSON(w, http.StatusOK, agent)
		return
	}
	agent, err := s.svc.UpdateAgent(r.Context(), id, spec)
	if err != nil {
		s.failAgent(w, err)
		return
	}
	writeJSON(w, http.StatusOK, agent)
}

func (s *Server) handleDeleteAgent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	// Tombstones included: deleting an agent twice should be a no-op, not an
	// error. A client that double-clicks has nothing to be told off about.
	existing, err := s.svc.AgentRecord(r.Context(), id)
	if err != nil {
		s.failAgent(w, err)
		return
	}
	if existing.Deleted {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if existing.Home != s.svc.Identity().NodeID {
		if _, err := s.proxy(r, existing.Home, peer.AgentWrite{Op: peer.OpDelete, ID: id}); err != nil {
			s.failProxy(w, existing.Home, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := s.svc.DeleteAgent(r.Context(), id); err != nil {
		s.failAgent(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// proxy forwards an agent write to its home node.
func (s *Server) proxy(r *http.Request, home string, write peer.AgentWrite) (chat.Agent, error) {
	if s.links == nil {
		return chat.Agent{}, peer.ErrNoRoute
	}
	s.log.Info("forwarding an agent write to its home node", "op", write.Op, "home", home)
	return s.links.WriteAgentAt(r.Context(), home, write)
}

// failProxy answers a failed forward. A home node that cannot be reached is a
// 503 and says so plainly, because the operator's next question is "is that
// machine up?" and no other code answers it.
func (s *Server) failProxy(w http.ResponseWriter, home string, err error) {
	var remote *peer.RemoteError
	switch {
	case errors.As(err, &remote):
		fail(w, remote.Status, remote.Message)
	case errors.Is(err, peer.ErrNoRoute):
		fail(w, http.StatusServiceUnavailable,
			"node "+home+" runs that agent and is not reachable from here, so the change was not made")
	default:
		s.log.Error("forwarding an agent write", "home", home, "err", err)
		fail(w, http.StatusBadGateway, "could not reach node "+home+": "+err.Error())
	}
}

// carriedRoom fetches the room a spec names, to travel with a proxied write.
// Nil when the spec names none: an agent may be created in no room, and
// taking one out of its room needs nothing carried.
func (s *Server) carriedRoom(r *http.Request, spec room.AgentSpec) (*chat.Room, error) {
	if spec.Room == nil || *spec.Room == "" {
		return nil, nil
	}
	rm, err := s.svc.Room(r.Context(), *spec.Room)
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

// failRoom answers a request naming a room that does not exist here, saying
// which room rather than a bare "not found".
func (s *Server) failRoom(w http.ResponseWriter, id string, err error) {
	if errors.Is(err, store.ErrNotFound) {
		fail(w, http.StatusNotFound, "no such room: "+id)
		return
	}
	s.failErr(w, err)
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
func (s *Server) carriedPrompt(r *http.Request, home string, spec room.AgentSpec) (*chat.Prompt, error) {
	if spec.Prompt == nil || *spec.Prompt == "" {
		return nil, nil
	}
	p, err := s.svc.Prompt(r.Context(), *spec.Prompt)
	if err != nil {
		return nil, err
	}
	nodes, err := s.svc.Store().Nodes(r.Context())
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

// failAgent maps an agent-write error to a status, using the same mapping the
// proxied path uses so a client cannot tell which path it took.
func (s *Server) failAgent(w http.ResponseWriter, err error) {
	status := peer.AgentWriteStatus(err)
	if status == http.StatusInternalServerError {
		// Anything unmapped is a bug rather than a bad request.
		if errors.Is(err, store.ErrNotFound) {
			fail(w, http.StatusNotFound, "no such agent")
			return
		}
		s.log.Error("agent write failed", "err", err)
		fail(w, http.StatusInternalServerError, "internal error")
		return
	}
	fail(w, status, err.Error())
}
