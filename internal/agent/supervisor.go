package agent

import (
	"context"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/ollama"
	"chatagents/internal/room"
)

const (
	// sweepEvery is the backstop reconcile. Changes normally arrive as events;
	// this catches anything missed — a replicated record that landed while we
	// were starting, say — without needing to be reliable itself.
	sweepEvery = 30 * time.Second
	// inventoryEvery is how often the local model list is re-read. Models are
	// pulled and removed by hand, so this need not be quick.
	inventoryEvery = 60 * time.Second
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
	modeler func([]string) // notified when the inventory changes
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
	// OnModels is called with the local model inventory whenever it changes,
	// so the peer layer can publish it to the cluster.
	OnModels func([]string)
	Log      *slog.Logger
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
		modeler: opts.OnModels,
	}
}

// Run supervises until the context is cancelled, then stops every agent.
func (s *Supervisor) Run(ctx context.Context) {
	defer s.stopAll()

	// Agent records change locally and by replication; both publish an event,
	// so one subscription covers configuration edits made anywhere.
	sub := s.svc.SubscribeBuffered("", 64)
	defer sub.Close()

	s.refreshModels(ctx)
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
			s.refreshModels(ctx)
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
		if a.Enabled && !a.Deleted {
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

// refreshModels re-reads the local inventory and publishes it if it changed.
func (s *Supervisor) refreshModels(ctx context.Context) {
	models, err := s.llm.Models(ctx)
	if err != nil {
		// Not fatal: a node with no Ollama is still a perfectly good chat
		// node, it just cannot host agents.
		s.log.Warn("reading the local model inventory", "endpoint", s.llm.Endpoint(), "err", err)
		return
	}

	s.mu.Lock()
	changed := !slices.Equal(s.models, models)
	if changed {
		s.models = models
	}
	notify := s.modeler
	s.mu.Unlock()

	if !changed {
		return
	}
	sort.Strings(models)
	s.log.Info("local models", "count", len(models))
	if notify != nil {
		notify(models)
	}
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
