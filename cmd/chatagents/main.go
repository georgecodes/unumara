// Command chatagents is one node of a chat cluster: it serves a room, holds a
// full replica of the cluster's history, and (once agents are wired up) runs
// LLM participants on the local machine.
//
// Run the same binary on each machine and point the nodes at one another; they
// federate into one shared set of rooms.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"chatagents/internal/agent"
	"chatagents/internal/api"
	"chatagents/internal/assets"
	"chatagents/internal/ollama"
	"chatagents/internal/peer"
	"chatagents/internal/room"
	"chatagents/internal/store"
)

// peerList collects a repeatable -peer flag.
type peerList []string

func (p *peerList) String() string { return strings.Join(*p, ",") }
func (p *peerList) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			*p = append(*p, part)
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		name     = flag.String("name", defaultNodeName(), "this node's name, shown in the cluster and used to qualify colliding participant names")
		addr     = flag.String("addr", "127.0.0.1:8080", "address to listen on")
		dbPath   = flag.String("db", "chatagents.db", "path to this node's sqlite replica")
		ttl      = flag.Duration("presence-ttl", 90*time.Second, "how long a participant stays listed without contact")
		logLevel = flag.String("log", "info", "log level: debug, info, warn or error")
		room0    = flag.String("initial-room", "lounge", "room to create on first run; empty to create none")

		ollamaURL    = flag.String("ollama", "http://localhost:11434", "Ollama base URL; empty to host no agents on this node")
		concurrency  = flag.Int("agent-concurrency", 1, "how many of this node's agents may generate at once")
		debugPrompts = flag.Bool("debug-prompts", false,
			"log the exact conversation given to each model and its raw reply; writes room transcripts to the log")

		advertise  = flag.String("advertise", "", "address other nodes should reach this one on (default: -addr)")
		clusterKey = flag.String("cluster-key", "", "shared secret authenticating peer links; every node in a cluster needs the same one")
		keyFile    = flag.String("cluster-key-file", "", "read the cluster key from this file instead")
	)
	var peers peerList
	flag.Var(&peers, "peer", "address of a peer node, e.g. barn:8080 (repeatable, or comma-separated)")
	flag.Parse()

	level, err := parseLevel(*logLevel)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(*dbPath)
	if err != nil {
		return fmt.Errorf("open replica: %w", err)
	}
	defer st.Close()

	id, err := st.Identity(ctx, *name)
	if err != nil {
		return fmt.Errorf("node identity: %w", err)
	}
	svc := room.New(st, id, *ttl, log)

	key, err := clusterSecret(*clusterKey, *keyFile)
	if err != nil {
		return err
	}
	if len(peers) > 0 && key == "" {
		return errors.New("-peer needs a -cluster-key (or -cluster-key-file): " +
			"the key is all that stops anyone who can reach the port from joining the cluster")
	}
	self := *advertise
	if self == "" {
		self = *addr
	}

	// Publish our own node record so that other nodes — and our own cluster
	// view — know this machine exists and what it is called.
	if err := svc.PublishSelf(ctx, self, nil); err != nil {
		return fmt.Errorf("publish node record: %w", err)
	}

	if err := seedRoom(ctx, svc, *room0); err != nil {
		return err
	}

	var peerHandler http.Handler
	var mgr *peer.Manager
	if key != "" {
		mgr = peer.NewManager(svc, key, self, log)
		peerHandler = peer.NewHandler(svc, mgr, key, self, log)
		mgr.Start(ctx, peers)
		defer mgr.Stop()
		log.Info("federation enabled", "advertise", self, "peers", len(peers))
	} else {
		log.Info("running standalone (no -cluster-key, so no peer links)")
	}

	// A node without Ollama is still a perfectly good chat node; it just
	// cannot host agents, and says so rather than failing to start.
	var supervisor *agent.Supervisor
	if *ollamaURL != "" {
		llm := ollama.New(*ollamaURL)
		supervisor = agent.NewSupervisor(svc, llm, agent.Options{
			Concurrency:  *concurrency,
			DebugPrompts: *debugPrompts,
			OnModels: func(models []string) {
				if mgr != nil {
					mgr.SetModels(models)
				}
				// Republish our node record so the new inventory reaches the
				// cluster, and our own UI, without waiting for a reconnect.
				if err := svc.PublishSelf(ctx, self, models); err != nil {
					log.Warn("publishing the model inventory", "err", err)
				}
			},
			Log: log,
		})
		go supervisor.Run(ctx)
		log.Info("agent hosting enabled", "ollama", *ollamaURL,
			"concurrency", *concurrency, "debug-prompts", *debugPrompts)
	} else {
		log.Info("agent hosting disabled (-ollama is empty)")
	}

	srv := &http.Server{
		Addr: *addr,
		Handler: api.New(svc, api.Options{
			Spec: assets.Spec(), Web: assets.Web(), Peers: peerHandler,
			Links: mgr, Agents: supervisor, Log: log,
		}),
		// No write timeout: event streams are long-lived by design and a
		// deadline would sever them mid-conversation.
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	go housekeeping(ctx, svc, log)

	errs := make(chan error, 1)
	go func() {
		log.Info("node listening", "node", id.Name, "id", id.NodeID,
			"addr", "http://"+*addr, "db", *dbPath, "presence-ttl", *ttl)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- err
			return
		}
		errs <- nil
	}()

	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		log.Info("shutting down")
	}

	// Give in-flight requests a moment; event streams end as soon as their
	// request context is cancelled, which Shutdown does for us.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Warn("shutdown", "err", err)
	}
	return nil
}

// seedRoom creates the starting room on a fresh replica, so a new node is
// something you can talk in rather than an empty list.
func seedRoom(ctx context.Context, svc *room.Service, name string) error {
	if name == "" {
		return nil
	}
	rooms, err := svc.Rooms(ctx)
	if err != nil {
		return err
	}
	if len(rooms) > 0 {
		return nil
	}
	if _, err := svc.CreateRoom(ctx, name, ""); err != nil && !errors.Is(err, store.ErrRoomExists) {
		return fmt.Errorf("create initial room: %w", err)
	}
	return nil
}

// housekeeping clears out presence records that have long since lapsed. The
// read path already ignores them, so this only keeps the table from growing.
func housekeeping(ctx context.Context, svc *room.Service, log *slog.Logger) {
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Keep records for well beyond the TTL: a node that has been
			// unreachable for a few minutes should not have its participants
			// forgotten outright.
			n, err := svc.Store().PruneParticipants(ctx, 24*time.Hour)
			if err != nil {
				log.Warn("pruning presence", "err", err)
				continue
			}
			if n > 0 {
				log.Debug("pruned stale presence records", "rows", n)
			}
		}
	}
}

// clusterSecret reads the cluster key from a flag or a file. A file is the
// better habit: a key on the command line is visible in the process list.
func clusterSecret(inline, path string) (string, error) {
	if inline != "" && path != "" {
		return "", errors.New("give -cluster-key or -cluster-key-file, not both")
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("cluster key file: %w", err)
		}
		key := strings.TrimSpace(string(raw))
		if key == "" {
			return "", fmt.Errorf("cluster key file %s is empty", path)
		}
		return key, nil
	}
	return strings.TrimSpace(inline), nil
}

func defaultNodeName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "node"
	}
	// Hostnames may carry a domain or characters a name may not; take the
	// first label and let validation complain if it is still unusable.
	for i, c := range host {
		if c == '.' {
			return host[:i]
		}
	}
	return host
}

func parseLevel(s string) (slog.Level, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(s)); err != nil {
		return 0, fmt.Errorf("invalid -log %q: want debug, info, warn or error", s)
	}
	return level, nil
}
