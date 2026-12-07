package room

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"unumara/internal/chat"
	"unumara/internal/store"
)

// Errors about agent configuration.
var (
	// ErrNotHome is returned when this node is asked to write an agent record
	// it is not responsible for. The caller should proxy the write to the
	// agent's home node instead.
	ErrNotHome = errors.New("this node does not run that agent")
	// ErrAgentDeleted is returned for an agent that has been removed.
	ErrAgentDeleted = errors.New("that agent has been deleted")
)

// MaxPersonaRunes caps the personality text. Generous: this is the one field
// an operator writes at length, and the model's own context is the real limit.
const MaxPersonaRunes = 8000

// AgentSpec is a requested agent configuration. Empty fields mean "leave
// alone" on an update and "use the default" on a create, so one shape serves
// both and a client need not resend everything to change one thing.
type AgentSpec struct {
	Home string `json:"home"`
	// Room is the room the agent takes part in, or "" for none: an agent
	// with no room is configured but not running, and is put in a room
	// later. A pointer so that "leave it where it is" and "take it out of
	// its room" are different requests, as with Prompt.
	Room    *string `json:"room"`
	Name    string  `json:"name"`
	Model   string  `json:"model"`
	Persona *string `json:"persona"`
	// Prompt is the id of a saved system prompt, or "" to go back to the
	// built-in one. A pointer so that "unset" and "clear" are different.
	Prompt  *string           `json:"prompt"`
	Mode    chat.AgentMode    `json:"mode"`
	Enabled *bool             `json:"enabled"`
	Params  *chat.AgentParams `json:"params"`
	// Template names a saved description to start from. Fields the spec sets
	// win; the rest come from the template. Create only, and resolved by
	// Service.FromTemplate before the record is written.
	Template string `json:"template,omitempty"`
}

// Agents lists the cluster's agents.
func (s *Service) Agents(ctx context.Context) ([]chat.Agent, error) {
	return s.store.Agents(ctx)
}

// Agent returns one agent by id.
func (s *Service) Agent(ctx context.Context, id string) (chat.Agent, error) {
	a, err := s.store.Agent(ctx, id)
	if err != nil {
		return chat.Agent{}, err
	}
	if a.Deleted {
		return chat.Agent{}, ErrAgentDeleted
	}
	return a, nil
}

// AgentRecord returns an agent including a tombstone, so a caller that needs
// to know where a deleted agent lived — to route a repeat delete, say — can
// still find out. Use Agent for anything that should treat a deletion as
// absence.
func (s *Service) AgentRecord(ctx context.Context, id string) (chat.Agent, error) {
	return s.store.Agent(ctx, id)
}

// AgentsHere lists the agents this node is responsible for running.
func (s *Service) AgentsHere(ctx context.Context) ([]chat.Agent, error) {
	return s.store.AgentsHomedAt(ctx, s.id.NodeID)
}

// CreateAgent writes a new agent record. The caller must already have
// established that this node is the agent's home: a node will not write a
// record for hardware it does not have.
func (s *Service) CreateAgent(ctx context.Context, spec AgentSpec) (chat.Agent, error) {
	if spec.Home == "" {
		spec.Home = s.id.NodeID
	}
	if spec.Home != s.id.NodeID {
		return chat.Agent{}, fmt.Errorf("%w: it is homed at %q", ErrNotHome, spec.Home)
	}
	// Normally already expanded by the node that took the request; a no-op
	// then, and the right thing when a caller comes straight here.
	spec, err := s.FromTemplate(ctx, spec)
	if err != nil {
		return chat.Agent{}, err
	}
	// An agent need not start in a room. One created without is held as
	// configuration alone — the supervisor runs nothing for it — until an
	// edit puts it somewhere, which is how an operator builds a cast first
	// and seats it later.
	if err := s.requireRoomFor(ctx, spec); err != nil {
		return chat.Agent{}, err
	}

	a := chat.Agent{
		Home:    s.id.NodeID,
		Mode:    chat.ModePassive,
		Params:  chat.DefaultAgentParams(),
		Enabled: true,
	}
	if err := applySpec(&a, spec); err != nil {
		return chat.Agent{}, err
	}
	if err := s.requirePrompt(ctx, a.Prompt); err != nil {
		return chat.Agent{}, err
	}
	if a.Model == "" {
		return chat.Agent{}, fmt.Errorf("%w: a model is required", ErrInvalid)
	}
	if a.Name == "" {
		return chat.Agent{}, fmt.Errorf("%w: a name is required", ErrInvalid)
	}

	free, err := s.store.AgentNameAvailable(ctx, s.id.NodeID, a.Name, "", s.ttl)
	if err != nil {
		return chat.Agent{}, err
	}
	if !free {
		return chat.Agent{}, store.ErrAgentNameTaken
	}

	id, err := store.NewAgentID()
	if err != nil {
		return chat.Agent{}, err
	}
	a.ID = id
	a.CreatedAt = time.Now()
	a.Updated = s.clock.Now()
	if err := s.store.PutAgent(ctx, a); err != nil {
		return chat.Agent{}, err
	}
	s.log.Info("agent created", "agent", a.ID, "name", a.Name, "model", a.Model, "room", a.Room)
	s.publish(Event{Kind: EventAgent, Room: a.Room, AgentInfo: &a})
	return a, nil
}

// UpdateAgent changes an existing agent. Only its home node may write it.
func (s *Service) UpdateAgent(ctx context.Context, id string, spec AgentSpec) (chat.Agent, error) {
	a, err := s.store.Agent(ctx, id)
	if err != nil {
		return chat.Agent{}, err
	}
	if a.Deleted {
		return chat.Agent{}, ErrAgentDeleted
	}
	if a.Home != s.id.NodeID {
		return chat.Agent{}, fmt.Errorf("%w: it is homed at %q", ErrNotHome, a.Home)
	}
	// Moving an agent between machines is a create-and-delete, not an edit:
	// the record would have to be written by a node that does not own it.
	if spec.Home != "" && spec.Home != a.Home {
		return chat.Agent{}, fmt.Errorf("%w: delete it and create it on %q instead", ErrInvalid, spec.Home)
	}
	if spec.Room != nil && *spec.Room != a.Room {
		if err := s.requireRoomFor(ctx, spec); err != nil {
			return chat.Agent{}, err
		}
	}

	before := a.Name
	if err := applySpec(&a, spec); err != nil {
		return chat.Agent{}, err
	}
	if spec.Prompt != nil {
		if err := s.requirePrompt(ctx, a.Prompt); err != nil {
			return chat.Agent{}, err
		}
	}
	if !strings.EqualFold(before, a.Name) {
		free, err := s.store.AgentNameAvailable(ctx, s.id.NodeID, a.Name, a.ID, s.ttl)
		if err != nil {
			return chat.Agent{}, err
		}
		if !free {
			return chat.Agent{}, store.ErrAgentNameTaken
		}
	}

	a.Updated = s.clock.Now()
	if err := s.store.PutAgent(ctx, a); err != nil {
		return chat.Agent{}, err
	}
	s.log.Info("agent changed", "agent", a.ID, "name", a.Name, "model", a.Model, "room", a.Room, "enabled", a.Enabled)
	s.publish(Event{Kind: EventAgent, Room: a.Room, AgentInfo: &a})
	return a, nil
}

// DeleteAgent tombstones an agent. Only its home node may do so.
func (s *Service) DeleteAgent(ctx context.Context, id string) error {
	a, err := s.store.Agent(ctx, id)
	if err != nil {
		return err
	}
	if a.Home != s.id.NodeID {
		return fmt.Errorf("%w: it is homed at %q", ErrNotHome, a.Home)
	}
	if a.Deleted {
		return nil // already gone; saying so twice is not an error
	}
	a.Deleted = true
	a.Enabled = false
	a.Updated = s.clock.Now()
	if err := s.store.PutAgent(ctx, a); err != nil {
		return err
	}
	s.log.Info("agent deleted", "agent", a.ID, "name", a.Name)
	s.publish(Event{Kind: EventAgent, Room: a.Room, AgentInfo: &a})
	if a.Room == "" {
		return nil // it was in no room, so there is nobody to tell
	}
	// Take the name out of the room at once rather than let it lapse.
	if err := s.store.RemoveParticipant(ctx, a.Room, s.id.NodeID, a.Name); err != nil {
		s.log.Warn("removing a deleted agent from its room", "agent", a.ID, "err", err)
	}
	s.publishPresence(ctx, a.Room)
	return nil
}

// requireRoomFor checks that the room a spec names exists here and is live.
// A spec naming no room, or naming "" to take the agent out of its room,
// needs nothing checked.
func (s *Service) requireRoomFor(ctx context.Context, spec AgentSpec) error {
	if spec.Room == nil || *spec.Room == "" {
		return nil
	}
	if _, err := s.liveRoom(ctx, *spec.Room); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Name the room. A bare "not found" leaves an operator guessing
			// whether it was the agent, the room or the node, and on a proxied
			// write it was the far node that could not find it.
			return fmt.Errorf("%w: this node has no room %q", store.ErrNotFound, *spec.Room)
		}
		return err
	}
	return nil
}

// retireAgentsIn deletes every agent this node runs in a room that has just
// been deleted, whether the deletion happened here or reached us from a peer.
// Only our own agents: another node's are its to write, and it does the same
// when the tombstone reaches it. A failure is logged rather than returned,
// because the room is gone either way and the next sweep of a tombstoned
// room's agents is this same call on the next record that arrives.
func (s *Service) retireAgentsIn(ctx context.Context, roomID string) {
	agents, err := s.store.AgentsHomedAt(ctx, s.id.NodeID)
	if err != nil {
		s.log.Error("listing agents in a deleted room", "room", roomID, "err", err)
		return
	}
	for _, a := range agents {
		if a.Room != roomID {
			continue
		}
		if err := s.DeleteAgent(ctx, a.ID); err != nil {
			s.log.Warn("deleting an agent with its room", "agent", a.ID, "name", a.Name, "err", err)
		}
	}
}

// ApplyAgent folds an agent record replicated from a peer into this replica,
// settling by last-writer-wins on its stamp.
func (s *Service) ApplyAgent(ctx context.Context, a chat.Agent, from string) (bool, error) {
	if a.Home == s.id.NodeID {
		// Only this node writes records for agents it runs; a peer's copy is
		// at best stale and would fight with our own supervisor.
		return false, nil
	}
	if _, err := s.clock.Observe(a.Updated); err != nil {
		s.log.Warn("peer clock drift", "peer", a.Updated.Node, "err", err)
	}
	changed, err := s.store.UpsertAgent(ctx, a)
	if err != nil || !changed {
		return false, err
	}
	s.publish(Event{Kind: EventAgent, Room: a.Room, AgentInfo: &a, From: from})
	return true, nil
}

// applySpec folds a spec onto an agent, validating as it goes.
func applySpec(a *chat.Agent, spec AgentSpec) error {
	if spec.Room != nil {
		a.Room = strings.TrimSpace(*spec.Room)
	}
	if spec.Name != "" {
		name := strings.TrimSpace(spec.Name)
		if !chat.ValidName(name) {
			return ErrBadName
		}
		if strings.EqualFold(name, chat.SystemAuthor) {
			return fmt.Errorf("%w: %q is reserved for the room itself", ErrInvalid, chat.SystemAuthor)
		}
		a.Name = name
	}
	if spec.Model != "" {
		a.Model = strings.TrimSpace(spec.Model)
	}
	if spec.Persona != nil {
		if utf8.RuneCountInString(*spec.Persona) > MaxPersonaRunes {
			return fmt.Errorf("%w: personality is longer than %d characters", ErrInvalid, MaxPersonaRunes)
		}
		a.Persona = strings.TrimSpace(*spec.Persona)
	}
	if spec.Prompt != nil {
		a.Prompt = strings.TrimSpace(*spec.Prompt)
	}
	if spec.Mode != "" {
		if !spec.Mode.Valid() {
			return fmt.Errorf("%w: unknown mode %q; want passive or assertive", ErrInvalid, spec.Mode)
		}
		a.Mode = spec.Mode
	}
	if spec.Enabled != nil {
		a.Enabled = *spec.Enabled
	}
	if spec.Params != nil {
		if err := validateParams(*spec.Params); err != nil {
			return err
		}
		a.Params = *spec.Params
	}
	return nil
}

// validateParams bounds the behaviour knobs. Shared with templates, so a saved
// description is one an agent can always be built from.
func validateParams(p chat.AgentParams) error {
	if p.Temperature < 0 || p.Temperature > 2 {
		return fmt.Errorf("%w: temperature must be between 0 and 2", ErrInvalid)
	}
	if p.History < 1 || p.History > 500 {
		return fmt.Errorf("%w: history must be between 1 and 500 messages", ErrInvalid)
	}
	if p.CooldownSeconds < 0 || p.CooldownSeconds > 3600 {
		return fmt.Errorf("%w: cooldown must be between 0 and 3600 seconds", ErrInvalid)
	}
	if p.SilenceSeconds < 1 || p.SilenceSeconds > 86400 {
		return fmt.Errorf("%w: silence must be between 1 and 86400 seconds", ErrInvalid)
	}
	if p.MaxFollowups < 0 || p.MaxFollowups > 100 {
		return fmt.Errorf("%w: max followups must be between 0 and 100", ErrInvalid)
	}
	return nil
}
