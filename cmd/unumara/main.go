// Command unumara is one node of a chat cluster: it serves a room, holds a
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
	"strconv"
	"strings"
	"syscall"
	"time"

	"unumara/internal/agent"
	"unumara/internal/api"
	"unumara/internal/assets"
	"unumara/internal/chat"
	"unumara/internal/ollama"
	"unumara/internal/peer"
	"unumara/internal/room"
	"unumara/internal/store"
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

// options is every setting a node takes. The flags are defined in one place,
// apart from where they are used, so that a test can build the same set and
// check the shipped service definitions against it: a unit file naming a
// variable that no flag answers to would otherwise be found by the first
// machine it was installed on.
type options struct {
	name, addr, dbPath, logLevel, room0      *string
	ttl                                      *time.Duration
	ollamaURL                                *string
	concurrency                              *int
	debugPrompts                             *bool
	stagger                                  *time.Duration
	roomRate, loopLimit                      *int
	peerAddr, advertise, clusterKey, keyFile *string
	insecure, version                        *bool
	mcpAccess                                *string
	peers                                    peerList
}

func defineFlags(fs *flag.FlagSet) *options {
	o := &options{
		name:     fs.String("name", defaultNodeName(), "this node's name, shown in the cluster and used to qualify colliding participant names"),
		addr:     fs.String("addr", "127.0.0.1:8080", "address to listen on"),
		dbPath:   fs.String("db", "unumara.db", "path to this node's sqlite replica"),
		ttl:      fs.Duration("presence-ttl", 90*time.Second, "how long a participant stays listed without contact"),
		logLevel: fs.String("log", "info", "log level: debug, info, warn or error"),
		room0:    fs.String("initial-room", "lounge", "room to create on first run; empty to create none"),

		ollamaURL:   fs.String("ollama", "http://localhost:11434", "Ollama base URL; empty to host no agents on this node"),
		concurrency: fs.Int("agent-concurrency", 1, "how many of this node's agents may generate at once"),
		debugPrompts: fs.Bool("debug-prompts", false,
			"log the exact conversation given to each model and its raw reply; writes room transcripts to the log"),

		stagger: fs.Duration("floor-stagger", agent.DefaultFloor().Stagger,
			"how long each place in a room's speaking order is worth; the agent that was addressed answers at once"),
		roomRate: fs.Int("room-rate", agent.DefaultFloor().RatePerMinute,
			"most agent messages a room may receive per minute, between all of them; 0 for no limit"),
		loopLimit: fs.Int("loop-limit", agent.DefaultFloor().LoopLimit,
			"agent messages in a row, with nobody else speaking, before the agents wait for a person; 0 for no limit"),

		peerAddr:   fs.String("peer-addr", "", "address to serve the peer protocol on (default: -addr with the port one higher)"),
		advertise:  fs.String("advertise", "", "address other nodes should reach this node's peer protocol on (default: -peer-addr)"),
		clusterKey: fs.String("cluster-key", "", "shared secret authenticating peer links; every node in a cluster needs the same one"),
		keyFile:    fs.String("cluster-key-file", "", "read the cluster key from this file instead"),
		insecure: fs.Bool("peer-insecure", false,
			"run peer links in the clear instead of deriving TLS from the cluster key; the key then travels in plaintext and is replayable"),
		version: fs.Bool("version", false, "print the build revision and schema version, then exit"),

		mcpAccess: fs.String("mcp-access", string(api.MCPRead),
			"what an external agent connecting over MCP at /mcp may do: none, read (rooms, messages, the fleet), "+
				"post (also join rooms and speak), or manage (also configure agents and rooms)"),
	}
	fs.Var(&o.peers, "peer", "address of a peer node, e.g. barn:8080 (repeatable, or comma-separated)")
	fs.Usage = usage(fs)
	return o
}

func run() error {
	o := defineFlags(flag.CommandLine)
	flag.Parse()
	// After Parse, deliberately: the command line has to win, and only a
	// parsed flag set knows what the command line said. See applyEnv.
	if err := applyEnv(flag.CommandLine, os.LookupEnv); err != nil {
		return err
	}
	if *o.version {
		// The revision is what -debug and the peer schema warning compare
		// between machines; printing it is how an operator checks a machine
		// before the cluster has to tell them it is out of date.
		fmt.Printf("unumara %s schema %d\n", chat.Version(), store.SchemaVersion())
		return nil
	}

	level, err := parseLevel(*o.logLevel)
	if err != nil {
		return err
	}
	mcpAccess, err := api.ParseMCPAccess(*o.mcpAccess)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(*o.dbPath)
	if err != nil {
		return fmt.Errorf("open replica: %w", err)
	}
	defer st.Close()

	id, err := st.Identity(ctx, *o.name)
	if err != nil {
		return fmt.Errorf("node identity: %w", err)
	}
	svc, err := room.New(st, id, *o.ttl, log)
	if err != nil {
		return err
	}

	key, err := clusterSecret(*o.clusterKey, *o.keyFile)
	if err != nil {
		return err
	}
	if len(o.peers) > 0 && key == "" {
		return errors.New("-peer needs a -cluster-key (or -cluster-key-file): " +
			"the key is all that stops anyone who can reach the port from joining the cluster")
	}
	// The peer protocol gets its own listener. Putting TLS on the listener
	// that serves the web client would make a browser warn on every visit,
	// since the certificate is signed by a CA derived from the cluster key and
	// nothing else has heard of it. Separate ports also match the separate
	// audiences: one is a person with a browser, the other is another machine.
	peerListen := *o.peerAddr
	if peerListen == "" {
		var err error
		if peerListen, err = nextPort(*o.addr); err != nil {
			return fmt.Errorf("working out a default -peer-addr from %q: %w", *o.addr, err)
		}
	}
	self := *o.advertise
	if self == "" {
		self = peerListen
	}

	var auth *peer.Authority
	if key != "" && !*o.insecure {
		var err error
		if auth, err = peer.DeriveAuthority(key); err != nil {
			return err
		}
	}
	// What a peer dials, so the scheme travels with the address and a mixed
	// cluster is expressible while one machine is being upgraded.
	advertised := "http://" + self
	if auth != nil {
		advertised = "https://" + self
	}

	// Publish our own node record so that other nodes — and our own cluster
	// view — know this machine exists and what it is called.
	if err := svc.PublishSelf(ctx, advertised, nil, nil); err != nil {
		return fmt.Errorf("publish node record: %w", err)
	}

	if err := seedRoom(ctx, svc, *o.room0); err != nil {
		return err
	}

	var peerHandler http.Handler
	var mgr *peer.Manager
	if key != "" {
		mgr = peer.NewManager(svc, key, advertised, auth, log)
		peerHandler = peer.NewHandler(svc, mgr, key, advertised, log)
		mgr.Start(ctx, o.peers)
		defer mgr.Stop()
		if auth != nil {
			log.Info("federation enabled over TLS", "advertise", advertised,
				"o.peers", len(o.peers), "cluster", auth.Fingerprint())
		} else {
			// Said at startup, once, because the caveat is otherwise only in
			// the README and gets forgotten exactly when it matters.
			log.Warn("federation enabled WITHOUT TLS: the cluster key travels in "+
				"plaintext on every peer request and can be replayed by anyone who "+
				"can see the traffic. Drop -peer-insecure to encrypt it.",
				"advertise", advertised, "o.peers", len(o.peers))
		}
	} else {
		log.Info("running standalone (no -cluster-key, so no peer links)")
	}

	// A node without Ollama is still a perfectly good chat node; it just
	// cannot host agents, and says so rather than failing to start.
	var supervisor *agent.Supervisor
	if *o.ollamaURL != "" {
		llm := ollama.New(*o.ollamaURL)
		supervisor = agent.NewSupervisor(svc, llm, agent.Options{
			Concurrency:  *o.concurrency,
			DebugPrompts: *o.debugPrompts,
			// Best kept the same on every node: the speaking order is derived
			// from replicated state and agrees regardless, but these numbers
			// set the delays, so a node with a shorter stagger simply has
			// keener agents.
			Floor: agent.Floor{
				Stagger: *o.stagger, RatePerMinute: *o.roomRate, LoopLimit: *o.loopLimit,
			},
			OnInventory: func(inv agent.Inventory) {
				if mgr != nil {
					mgr.SetInventory(inv.Models, inv.Loaded)
				}
				// Republish our node record so the new inventory reaches the
				// cluster, and our own UI, without waiting for a reconnect.
				if err := svc.PublishSelf(ctx, advertised, inv.Models, inv.Loaded); err != nil {
					log.Warn("publishing the model inventory", "err", err)
				}
			},
			Log: log,
		})
		if mgr != nil {
			// Lets an operator on another node load or unload a model here.
			mgr.SetModelHost(supervisor)
		}
		go supervisor.Run(ctx)
		log.Info("agent hosting enabled", "ollama", *o.ollamaURL,
			"concurrency", *o.concurrency, "debug-prompts", *o.debugPrompts,
			"floor-stagger", *o.stagger, "room-rate", *o.roomRate, "loop-limit", *o.loopLimit)
	} else {
		log.Info("agent hosting disabled (-ollama is empty)")
	}

	handler := api.New(svc, api.Options{
		Spec: assets.Spec(), Web: assets.Web(),
		Links: mgr, Agents: supervisor, MCP: mcpAccess, Log: log,
	})
	// Expires MCP sessions that have gone quiet and keeps live ones present,
	// as a browser's keepalives would.
	go handler.Run(ctx)
	if mcpAccess != api.MCPOff {
		log.Info("mcp endpoint enabled", "path", "/mcp", "access", mcpAccess)
	}
	srv := &http.Server{
		Addr:    *o.addr,
		Handler: handler,
		// No write timeout: event streams are long-lived by design and a
		// deadline would sever them mid-conversation.
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	var peerSrv *http.Server
	if peerHandler != nil {
		peerSrv = &http.Server{
			Addr:              peerListen,
			Handler:           peerHandler,
			ReadHeaderTimeout: 10 * time.Second,
			BaseContext:       func(net.Listener) context.Context { return ctx },
		}
		if auth != nil {
			cfg, err := auth.ServerConfig(id.NodeID)
			if err != nil {
				return err
			}
			peerSrv.TLSConfig = cfg
		}
	}

	go housekeeping(ctx, svc, log)

	errs := make(chan error, 2)
	go func() {
		log.Info("node listening", "node", id.Name, "id", id.NodeID,
			"addr", "http://"+*o.addr, "db", *o.dbPath, "presence-ttl", *o.ttl)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- fmt.Errorf("client listener: %w", err)
			return
		}
		errs <- nil
	}()
	if peerSrv != nil {
		go func() {
			scheme := "http"
			serve := peerSrv.ListenAndServe
			if auth != nil {
				scheme = "https"
				// The certificate and key are already in TLSConfig.
				serve = func() error { return peerSrv.ListenAndServeTLS("", "") }
			}
			log.Info("peer protocol listening", "addr", scheme+"://"+peerListen)
			if err := serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs <- fmt.Errorf("peer listener: %w", err)
				return
			}
			errs <- nil
		}()
	}

	select {
	case err := <-errs:
		if err != nil {
			return err
		}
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
	if peerSrv != nil {
		if err := peerSrv.Shutdown(shutdownCtx); err != nil {
			log.Warn("peer listener shutdown", "err", err)
		}
	}
	return nil
}

// nextPort returns addr with its port incremented, which is the default peer
// listener: one flag for the common case, and -peer-addr for anything else.
func nextPort(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return "", fmt.Errorf("port %q is not a number", port)
	}
	if n <= 0 || n >= 65535 {
		return "", fmt.Errorf("port %d leaves no room for a peer port", n)
	}
	return net.JoinHostPort(host, strconv.Itoa(n+1)), nil
}

// seedRoom creates the starting room on a fresh replica, so a new node is
// something you can talk in rather than an empty list.
//
// Fresh means no room record at all, tombstones included. A node whose only
// room was deleted is not fresh, and seeding it again would recreate the room
// — under the same id, since the id is the name — and replicate the
// resurrection to every peer on the next restart.
func seedRoom(ctx context.Context, svc *room.Service, name string) error {
	if name == "" {
		return nil
	}
	rooms, err := svc.Store().RoomsAll(ctx)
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
