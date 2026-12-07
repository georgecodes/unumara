package agent

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"time"

	"unumara/internal/chat"
	"unumara/internal/ollama"
	"unumara/internal/room"
)

const (
	// sweepEvery is the backstop reconcile. Changes normally arrive as events;
	// this catches anything missed — a replicated record that landed while we
	// were starting, say — without needing to be reliable itself.
	sweepEvery = 30 * time.Second
	// inventoryEvery is how often the local model list, and which of them are
	// in memory, is re-read. Models are pulled and removed by hand, so that
	// side need not be quick; but a model is loaded by an agent's first turn
	// and dropped by Ollama's idle timeout, with nobody telling us, and an
	// operator watching for either wants to see it within a few seconds.
	inventoryEvery = 15 * time.Second
)

// Supervisor runs the agents this node is responsible for and keeps them in
// step with the replicated configuration.
//
// Reconciling against a desired state, rather than acting on each change, is
// what makes a configuration edit on another node work: the edit replicates,
// an event fires, and the supervisor notices that what should be running no
// longer matches what is.
type Supervisor struct {
	svc *room.Service
	llm *ollama.Client
	log *slog.Logger

	// gate limits how many agents generate at once on this machine. One by
	// default: two models sharing a GPU are slower than either alone, and a
	// room full of agents all thinking at once is both slow and unreadable.
	gate chan struct{}
	// debug is Options.DebugPrompts, handed to each runner as it starts.
	debug bool
	// floor is the room arbitration policy, shared by every agent here.
	//
	// It should match on every node: the ordering is derived from replicated
	// state and so agrees regardless, but the delays come from these numbers,
	// so a node with a shorter stagger simply has keener agents. That degrades
	// to "the keenest speaks" rather than to a storm, because the loser of a
	// race finds the trigger has moved on.
	floor Floor

	mu      sync.Mutex
	runners map[string]*Runner
	models  []string
	loaded  []string
	modeler func(Inventory) // notified when the inventory changes
}

// Inventory is what a node's Ollama has: the models installed, and the subset
// of them held in memory right now.
type Inventory struct {
	Models []string
	Loaded []string
}

// Options configures a Supervisor.
type Options struct {
	// Concurrency is how many agents may generate at once. Defaults to 1.
	Concurrency int
	// DebugPrompts logs every conversation handed to a model and every reply.
	DebugPrompts bool
	// Floor is the room arbitration policy. The zero value means
	// DefaultFloor.
	Floor Floor
	// OnInventory is called with the local models, and which are in memory,
	// whenever either changes, so the peer layer can publish it to the
	// cluster.
	OnInventory func(Inventory)
	Log         *slog.Logger
}

// NewSupervisor returns a supervisor for this node's agents.
func NewSupervisor(svc *room.Service, llm *ollama.Client, opts Options) *Supervisor {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	n := opts.Concurrency
	if n < 1 {
		n = 1
	}
	floor := opts.Floor
	if floor == (Floor{}) {
		floor = DefaultFloor()
	}
	return &Supervisor{
		svc: svc, llm: llm, log: log,
		gate:    make(chan struct{}, n),
		debug:   opts.DebugPrompts,
		floor:   floor,
		runners: map[string]*Runner{},
		modeler: opts.OnInventory,
	}
}

// Run supervises until the context is cancelled, then stops every agent.
func (s *Supervisor) Run(ctx context.Context) {
	defer s.stopAll()

	// Agent records change locally and by replication; both publish an event,
	// so one subscription covers configuration edits made anywhere.
	sub := s.svc.SubscribeBuffered("", 64)
	defer sub.Close()

	s.refreshInventory(ctx)
	s.reconcile(ctx)

	sweep := time.NewTicker(sweepEvery)
	defer sweep.Stop()
	inventory := time.NewTicker(inventoryEvery)
	defer inventory.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.Done():
			// We cannot miss configuration changes quietly: fall back to the
			// sweep by resubscribing.
			s.log.Warn("agent supervisor fell behind; resubscribing")
			sub.Close()
			sub = s.svc.SubscribeBuffered("", 64)
		case ev := <-sub.Events():
			if ev.Kind != room.EventAgent {
				continue
			}
			if ev.AgentInfo != nil && ev.AgentInfo.Home != s.svc.Identity().NodeID {
				continue // somebody else's agent
			}
			s.reconcile(ctx)
		case <-sweep.C:
			s.reconcile(ctx)
		case <-inventory.C:
			s.refreshInventory(ctx)
		}
	}
}

// reconcile starts, stops and restarts runners so that what is running matches
// what is configured.
func (s *Supervisor) reconcile(ctx context.Context) {
	want, err := s.svc.AgentsHere(ctx)
	if err != nil {
		s.log.Error("reading this node's agents", "err", err)
		return
	}

	wanted := map[string]chat.Agent{}
	for _, a := range want {
		// An agent in no room has nothing to listen to and nowhere to speak,
		// so it is not run: it is configuration waiting for a room. Taking
		// one out of its room stops it here, and the runner's leave is what
		// tells the room it has gone.
		if a.Enabled && !a.Deleted && a.Room != "" {
			wanted[a.ID] = a
		}
	}

	s.mu.Lock()
	running := make(map[string]*Runner, len(s.runners))
	for id, r := range s.runners {
		running[id] = r
	}
	s.mu.Unlock()

	// Stop what should not be running, and anything whose configuration has
	// changed in a way the agent cannot pick up while live.
	for id, r := range running {
		target, keep := wanted[id]
		if keep && !needsRestart(r.Config(), target) {
			continue
		}
		if keep {
			s.log.Info("restarting agent after a configuration change", "agent", id, "name", target.Name)
		}
		r.Stop()
		s.mu.Lock()
		delete(s.runners, id)
		s.mu.Unlock()
		delete(running, id)
	}

	// Start what is missing.
	for id, cfg := range wanted {
		if _, live := running[id]; live {
			continue
		}
		r := NewRunner(s.svc, s.llm, s.gate, cfg, s.floor, s.debug, s.log)
		s.mu.Lock()
		s.runners[id] = r
		s.mu.Unlock()
		r.Start(ctx)
	}
}

// needsRestart reports whether a change requires tearing the agent down.
//
// Almost everything does: the model, the room, the name and the persona are
// all baked into a running agent's prompt, its room subscription or its
// identity in the room. Only the knobs that are read afresh each turn can be
// changed in place — and the runner holds its config by value, so even those
// need a restart. Being honest about that is better than a half-applied edit.
func needsRestart(before, after chat.Agent) bool {
	return before.Room != after.Room ||
		before.Name != after.Name ||
		before.Model != after.Model ||
		before.Persona != after.Persona ||
		before.Prompt != after.Prompt ||
		before.Mode != after.Mode ||
		before.Params != after.Params
}

// Status reports every agent in the cluster, with live detail for the ones
// this node runs.
//
// Agents elsewhere are reported as RunRemote rather than guessed at. Live
// status is not replicated — it changes every few seconds and would be a lot
// of chatter for something only a watching operator cares about — so the
// honest answer for another node's agent is "ask that node".
func (s *Supervisor) Status(ctx context.Context) ([]chat.AgentStatus, error) {
	agents, err := s.svc.Agents(ctx)
	if err != nil {
		return nil, err
	}
	self := s.svc.Identity().NodeID

	s.mu.Lock()
	runners := make(map[string]*Runner, len(s.runners))
	for id, r := range s.runners {
		runners[id] = r
	}
	s.mu.Unlock()

	out := make([]chat.AgentStatus, 0, len(agents))
	for _, a := range agents {
		switch {
		case a.Home != self:
			out = append(out, chat.AgentStatus{Agent: a, State: chat.RunRemote})
		case runners[a.ID] != nil:
			st := runners[a.ID].Status()
			st.Agent = a // the record is the authority on configuration
			out = append(out, st)
		default:
			out = append(out, chat.AgentStatus{Agent: a, State: chat.RunStopped})
		}
	}
	return out, nil
}

// Models returns the local model inventory.
func (s *Supervisor) Models() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.models...)
}

// Loaded returns which local models are in memory, as of the last look.
func (s *Supervisor) Loaded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.loaded...)
}

// refreshInventory re-reads what Ollama has installed and what it holds in
// memory, and publishes the pair if either changed.
func (s *Supervisor) refreshInventory(ctx context.Context) {
	models, err := s.llm.Models(ctx)
	if err != nil {
		// Not fatal: a node with no Ollama is still a perfectly good chat
		// node, it just cannot host agents.
		s.log.Warn("reading the local model inventory", "endpoint", s.llm.Endpoint(), "err", err)
		return
	}
	loaded, err := s.llm.Loaded(ctx)
	if err != nil {
		// Keep the last answer rather than claim nothing is loaded: the
		// inventory call just worked, so this is a hiccup, not an absence.
		s.log.Warn("reading which models are in memory", "endpoint", s.llm.Endpoint(), "err", err)
		loaded = s.Loaded()
	}

	s.mu.Lock()
	changed := !slices.Equal(s.models, models) || !slices.Equal(s.loaded, loaded)
	if changed {
		s.models = models
		s.loaded = loaded
	}
	notify := s.modeler
	s.mu.Unlock()

	if !changed {
		return
	}
	sort.Strings(models)
	s.log.Info("local models", "count", len(models), "loaded", loaded)
	if notify != nil {
		notify(Inventory{Models: models, Loaded: loaded})
	}
}

// Loading and unloading go through the supervisor rather than straight to the
// Ollama client so the published inventory is refreshed in the same breath:
// the operator who clicked sees the result at once, on every node, instead of
// at the next sweep.

// LoadModel reads a model this node has into memory and keeps it there until
// something uses it; see ollama.Client.Load for why it is pinned.
func (s *Supervisor) LoadModel(ctx context.Context, model string) error {
	if err := s.requireModel(ctx, model); err != nil {
		return err
	}
	if err := s.llm.Load(ctx, model); err != nil {
		return err
	}
	s.log.Info("model loaded on request", "model", model)
	s.refreshInventory(ctx)
	return nil
}

// UnloadModel drops a model from memory now.
func (s *Supervisor) UnloadModel(ctx context.Context, model string) error {
	if err := s.requireModel(ctx, model); err != nil {
		return err
	}
	if err := s.llm.Unload(ctx, model); err != nil {
		return err
	}
	s.log.Info("model unloaded on request", "model", model)
	s.refreshInventory(ctx)
	return nil
}

// requireModel checks the model is installed here, refreshing the inventory
// first if it is not known: a model pulled a moment ago is a likelier
// explanation than a typo, and this is the one place the sweep is too slow.
func (s *Supervisor) requireModel(ctx context.Context, model string) error {
	if !slices.Contains(s.Models(), model) {
		s.refreshInventory(ctx)
	}
	if !slices.Contains(s.Models(), model) {
		return fmt.Errorf("%w: %s", chat.ErrUnknownModel, model)
	}
	return nil
}

// NodeRecord is this node's own record as the replica holds it, which after
// LoadModel or UnloadModel already shows the change, since publishing the
// inventory writes it there.
func (s *Supervisor) NodeRecord(ctx context.Context) (chat.Node, error) {
	nodes, err := s.svc.Store().Nodes(ctx)
	if err != nil {
		return chat.Node{}, err
	}
	self := s.svc.Identity().NodeID
	for _, n := range nodes {
		if n.ID == self {
			n.Self = true
			return n, nil
		}
	}
	return chat.Node{}, fmt.Errorf("this node has no record of itself")
}

func (s *Supervisor) stopAll() {
	s.mu.Lock()
	runners := make([]*Runner, 0, len(s.runners))
	for _, r := range s.runners {
		runners = append(runners, r)
	}
	s.runners = map[string]*Runner{}
	s.mu.Unlock()

	var wg sync.WaitGroup
	for _, r := range runners {
		wg.Add(1)
		go func(r *Runner) {
			defer wg.Done()
			r.Stop()
		}(r)
	}
	wg.Wait()
}
