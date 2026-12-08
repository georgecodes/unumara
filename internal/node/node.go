package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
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

// Node is a running node. Close stops it; Done reports a listener failing
// before then.
type Node struct {
	cfg  Config
	log  *slog.Logger
	id   chat.Identity
	auth *peer.Authority

	clientAddr string // what the client listener actually bound
	peerAddr   string // what the peer listener actually bound, "" if none

	cancel context.CancelFunc
	srv    *http.Server
	peer   *http.Server
	mgr    *peer.Manager
	st     *store.Store

	done chan error // one value per listener; the first non-nil is the failure
	once sync.Once
}

// Start opens the replica, wires the services together and starts listening.
// Both listeners are bound before Start returns, so an address in use is an
// error here rather than a line in the log; ClientAddr and PeerAddr report
// what was bound, which matters when cfg.Addr ends in :0.
//
// Everything the node runs is a child of ctx; cancelling it or calling Close
// stops the node, and Close must still be called to release the replica.
func Start(ctx context.Context, cfg Config) (*Node, error) {
	level, err := ParseLevel(cfg.LogLevel)
	if err != nil {
		return nil, err
	}
	mcpAccess, err := api.ParseMCPAccess(cfg.MCPAccess)
	if err != nil {
		return nil, err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	key, err := clusterSecret(cfg.ClusterKey, cfg.ClusterKeyFile)
	if err != nil {
		return nil, err
	}
	if len(cfg.Peers) > 0 && key == "" {
		return nil, errors.New("-peer needs a -cluster-key (or -cluster-key-file): " +
			"the key is all that stops anyone who can reach the port from joining the cluster")
	}
	// The peer protocol gets its own listener. Putting TLS on the listener
	// that serves the web client would make a browser warn on every visit,
	// since the certificate is signed by a CA derived from the cluster key and
	// nothing else has heard of it. Separate ports also match the separate
	// audiences: one is a person with a browser, the other is another machine.
	peerListen := cfg.PeerAddr
	if peerListen == "" {
		if peerListen, err = nextPort(cfg.Addr); err != nil {
			return nil, fmt.Errorf("working out a default -peer-addr from %q: %w", cfg.Addr, err)
		}
	}
	var auth *peer.Authority
	if key != "" && !cfg.PeerInsecure {
		if auth, err = peer.DeriveAuthority(key); err != nil {
			return nil, err
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	n := &Node{cfg: cfg, log: log, auth: auth, cancel: cancel, done: make(chan error, 2)}
	ok := false
	defer func() {
		if !ok {
			n.Close()
		}
	}()

	// Bind before anything is published or dialled, so a port already taken
	// leaves no half-started node behind.
	clientLn, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("client listener: %w", err)
	}
	n.clientAddr = clientLn.Addr().String()
	var peerLn net.Listener
	if key != "" {
		if peerLn, err = net.Listen("tcp", peerListen); err != nil {
			clientLn.Close()
			return nil, fmt.Errorf("peer listener: %w", err)
		}
		n.peerAddr = peerLn.Addr().String()
	}
	closeListeners := func() {
		clientLn.Close()
		if peerLn != nil {
			peerLn.Close()
		}
	}

	n.st, err = store.Open(cfg.DBPath)
	if err != nil {
		closeListeners()
		return nil, fmt.Errorf("open replica: %w", err)
	}
	n.id, err = n.st.Identity(ctx, cfg.Name)
	if err != nil {
		closeListeners()
		return nil, fmt.Errorf("node identity: %w", err)
	}
	svc, err := room.New(n.st, n.id, cfg.PresenceTTL, log)
	if err != nil {
		closeListeners()
		return nil, err
	}

	// What a peer dials, so the scheme travels with the address and a mixed
	// cluster is expressible while one machine is being upgraded. The
	// advertised port is the configured one, not the bound one: an operator
	// who gave -advertise meant it, and a default is the peer listener itself.
	self := cfg.Advertise
	if self == "" {
		self = peerListen
		if peerLn != nil {
			self = n.peerAddr
		}
	}
	advertised := "http://" + self
	if auth != nil {
		advertised = "https://" + self
	}

	// Publish our own node record so that other nodes — and our own cluster
	// view — know this machine exists and what it is called.
	if err := svc.PublishSelf(ctx, advertised, nil, nil); err != nil {
		closeListeners()
		return nil, fmt.Errorf("publish node record: %w", err)
	}
	if err := seedRoom(ctx, svc, cfg.InitialRoom); err != nil {
		closeListeners()
		return nil, err
	}

	var peerHandler http.Handler
	if key != "" {
		n.mgr = peer.NewManager(svc, key, advertised, auth, log)
		peerHandler = peer.NewHandler(svc, n.mgr, key, advertised, log)
		n.mgr.Start(ctx, cfg.Peers)
		if auth != nil {
			log.Info("federation enabled over TLS", "advertise", advertised,
				"peers", len(cfg.Peers), "cluster", auth.Fingerprint())
		} else {
			// Said at startup, once, because the caveat is otherwise only in
			// the README and gets forgotten exactly when it matters.
			log.Warn("federation enabled WITHOUT TLS: the cluster key travels in "+
				"plaintext on every peer request and can be replayed by anyone who "+
				"can see the traffic. Drop -peer-insecure to encrypt it.",
				"advertise", advertised, "peers", len(cfg.Peers))
		}
	} else {
		log.Info("running standalone (no -cluster-key, so no peer links)")
	}

	// A node without Ollama is still a perfectly good chat node; it just
	// cannot host agents, and says so rather than failing to start.
	var supervisor *agent.Supervisor
	if cfg.OllamaURL != "" {
		llm := ollama.New(cfg.OllamaURL)
		supervisor = agent.NewSupervisor(svc, llm, agent.Options{
			Concurrency:  cfg.AgentConcurrency,
			DebugPrompts: cfg.DebugPrompts,
			// Best kept the same on every node: the speaking order is derived
			// from replicated state and agrees regardless, but these numbers
			// set the delays, so a node with a shorter stagger simply has
			// keener agents.
			Floor: agent.Floor{
				Stagger: cfg.FloorStagger, RatePerMinute: cfg.RoomRate, LoopLimit: cfg.LoopLimit,
			},
			OnInventory: func(inv agent.Inventory) {
				if n.mgr != nil {
					n.mgr.SetInventory(inv.Models, inv.Loaded)
				}
				// Republish our node record so the new inventory reaches the
				// cluster, and our own UI, without waiting for a reconnect.
				if err := svc.PublishSelf(ctx, advertised, inv.Models, inv.Loaded); err != nil {
					log.Warn("publishing the model inventory", "err", err)
				}
			},
			Log: log,
		})
		if n.mgr != nil {
			// Lets an operator on another node load or unload a model here.
			n.mgr.SetModelHost(supervisor)
		}
		go supervisor.Run(ctx)
		log.Info("agent hosting enabled", "ollama", cfg.OllamaURL,
			"concurrency", cfg.AgentConcurrency, "debug-prompts", cfg.DebugPrompts,
			"floor-stagger", cfg.FloorStagger, "room-rate", cfg.RoomRate, "loop-limit", cfg.LoopLimit)
	} else {
		log.Info("agent hosting disabled (-ollama is empty)")
	}

	handler := api.New(svc, api.Options{
		Spec: assets.Spec(), Web: assets.Web(),
		Links: n.mgr, Agents: supervisor, MCP: mcpAccess, Log: log,
	})
	// Expires MCP sessions that have gone quiet and keeps live ones present,
	// as a browser's keepalives would.
	go handler.Run(ctx)
	if mcpAccess != api.MCPOff {
		log.Info("mcp endpoint enabled", "path", "/mcp", "access", mcpAccess)
	}
	n.srv = &http.Server{
		Handler: handler,
		// No write timeout: event streams are long-lived by design and a
		// deadline would sever them mid-conversation.
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	if peerHandler != nil {
		n.peer = &http.Server{
			Handler:           peerHandler,
			ReadHeaderTimeout: 10 * time.Second,
			BaseContext:       func(net.Listener) context.Context { return ctx },
		}
		if auth != nil {
			cfg, err := auth.ServerConfig(n.id.NodeID)
			if err != nil {
				closeListeners()
				return nil, err
			}
			n.peer.TLSConfig = cfg
		}
	}

	go housekeeping(ctx, svc, log)

	go func() {
		log.Info("node listening", "node", n.id.Name, "id", n.id.NodeID,
			"addr", "http://"+n.clientAddr, "db", cfg.DBPath, "presence-ttl", cfg.PresenceTTL)
		if err := n.srv.Serve(clientLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			n.done <- fmt.Errorf("client listener: %w", err)
			return
		}
		n.done <- nil
	}()
	if n.peer != nil {
		go func() {
			scheme := "http"
			serve := func() error { return n.peer.Serve(peerLn) }
			if auth != nil {
				scheme = "https"
				// The certificate and key are already in TLSConfig.
				serve = func() error { return n.peer.ServeTLS(peerLn, "", "") }
			}
			log.Info("peer protocol listening", "addr", scheme+"://"+n.peerAddr)
			if err := serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				n.done <- fmt.Errorf("peer listener: %w", err)
				return
			}
			n.done <- nil
		}()
	}
	ok = true
	return n, nil
}

// ClientAddr is the address the client API is served on, as bound.
func (n *Node) ClientAddr() string { return n.clientAddr }

// PeerAddr is the address the peer protocol is served on, as bound, or ""
// when the node runs standalone.
func (n *Node) PeerAddr() string { return n.peerAddr }

// Identity is the node's name and id.
func (n *Node) Identity() chat.Identity { return n.id }

// TLS reports whether peer links are authenticated, which is the thing an
// operator wants to see confirmed.
func (n *Node) TLS() bool { return n.auth != nil }

// Done delivers a listener's failure. A node whose listener dies is not
// running any more, whatever Close has yet to be told.
func (n *Node) Done() <-chan error { return n.done }

// Close stops the node and releases the replica. It is safe to call more than
// once and after a failed Start.
func (n *Node) Close() {
	n.once.Do(func() {
		n.cancel()
		// Give in-flight requests a moment; event streams end as soon as
		// their request context is cancelled, which Shutdown does for us.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if n.srv != nil {
			if err := n.srv.Shutdown(shutdownCtx); err != nil {
				n.log.Warn("shutdown", "err", err)
			}
		}
		if n.peer != nil {
			if err := n.peer.Shutdown(shutdownCtx); err != nil {
				n.log.Warn("peer listener shutdown", "err", err)
			}
		}
		if n.mgr != nil {
			n.mgr.Stop()
		}
		if n.st != nil {
			n.st.Close()
		}
	})
}

// ParseLevel reads a -log value.
func ParseLevel(s string) (slog.Level, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(s)); err != nil {
		return 0, fmt.Errorf("invalid -log %q: want debug, info, warn or error", s)
	}
	return level, nil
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

// clusterSecret reads the cluster key from a setting or a file. A file is the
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
