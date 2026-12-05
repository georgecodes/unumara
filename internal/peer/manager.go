package peer

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"

	"chatagents/internal/room"
)

// defaultPeerPort is assumed for an address that names no port.
const defaultPeerPort = "8081"

// Manager keeps one link open to every peer it knows about.
//
// Peers come from two places and are treated identically: the addresses this
// node was started with, and addresses learned from other nodes' greetings.
// That is the whole of discovery — point one node at another and the rest of
// the cluster propagates, because every greeting carries the greeter's own list.
type Manager struct {
	svc  *room.Service
	key  string
	addr string
	log  *slog.Logger
	// tls is the cluster's certificate authority, derived from the key. Nil
	// when peer links are running in the clear.
	tls *Authority
	// client dials peers. One for the whole manager rather than one per link,
	// so connections are pooled and the TLS material is built once.
	client *http.Client

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu sync.Mutex
	// links is keyed by normalised address.
	links map[string]*Link
	// owner maps a peer's node id to the address of the link serving it, so
	// two addresses for the same machine do not produce two links.
	owner map[string]string
	// models is this node's local model inventory and loaded the part of it
	// held in memory, published to peers. The agent layer sets them; until
	// then they are empty.
	models []string
	loaded []string
	// host loads and unloads models on this machine, for writes proxied here
	// from another node. Nil when this node hosts none.
	host    ModelHost
	stopped bool
}

// NewManager returns a manager. addr is how this node advertises itself, and
// auth is the cluster's certificate authority — nil to run links in the clear,
// which leaves the cluster key replayable by anyone who can see the traffic.
func NewManager(svc *room.Service, key, addr string, auth *Authority, log *slog.Logger) *Manager {
	if log == nil {
		log = slog.Default()
	}
	m := &Manager{
		svc: svc, key: key, addr: addr, tls: auth, log: log,
		links: map[string]*Link{},
		owner: map[string]string{},
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if auth != nil {
		cfg, err := auth.ClientConfig(svc.Identity().NodeID)
		if err != nil {
			// Only reachable if the key cannot produce a certificate, which
			// is a startup problem rather than a runtime one; links will fail
			// loudly and say why.
			log.Error("building the peer TLS configuration", "err", err)
		} else {
			transport.TLSClientConfig = cfg
		}
	}
	m.client = &http.Client{Transport: transport}
	return m
}

// Secure reports whether peer links are encrypted and mutually authenticated.
func (m *Manager) Secure() bool { return m != nil && m.tls != nil }

// scheme is what an address without one is assumed to be. A secured cluster
// talks https, so an address learned from gossip or given as a bare host:port
// is dialled accordingly.
func (m *Manager) scheme() string {
	if m.Secure() {
		return "https"
	}
	return "http"
}

// Start begins dialling the given addresses and keeps dialling until Stop.
func (m *Manager) Start(ctx context.Context, addrs []string) {
	m.ctx, m.cancel = context.WithCancel(ctx)
	for _, addr := range addrs {
		m.Learn(addr)
	}
}

// Stop closes every link and waits for them to finish.
func (m *Manager) Stop() {
	m.mu.Lock()
	m.stopped = true
	m.mu.Unlock()
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
}

// Learn adds a peer address, starting a link if it is new. Addresses that are
// malformed, or that point back at this node, are ignored — a node learning
// about itself through gossip is normal, not an error.
func (m *Manager) Learn(addr string) {
	base, ok := normalise(addr, m.scheme())
	if !ok || m.isSelfAddr(base) {
		return
	}

	m.mu.Lock()
	if m.stopped || m.ctx == nil {
		m.mu.Unlock()
		return
	}
	if _, exists := m.links[base]; exists {
		m.mu.Unlock()
		return
	}
	link := newLink(m, base)
	m.links[base] = link
	m.mu.Unlock()

	m.log.Info("peer added", "addr", base)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		link.run(m.ctx)
	}()
}

// Known returns the peer addresses this node knows of, including its own, so a
// greeting tells the other end everywhere it might look.
func (m *Manager) Known() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.links)+1)
	if m.addr != "" {
		if base, ok := normalise(m.addr, m.scheme()); ok {
			out = append(out, base)
		}
	}
	for addr := range m.links {
		out = append(out, addr)
	}
	sort.Strings(out)
	return out
}

// Inventory returns this node's published models and which are in memory.
func (m *Manager) Inventory() (models, loaded []string) {
	if m == nil {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.models...), append([]string(nil), m.loaded...)
}

// SetInventory publishes the local models, and which are in memory, to peers.
func (m *Manager) SetInventory(models, loaded []string) {
	m.mu.Lock()
	m.models = append([]string(nil), models...)
	m.loaded = append([]string(nil), loaded...)
	m.mu.Unlock()
}

// SetModelHost gives the manager the means to load and unload models here,
// so another node's operator can do it through a link.
func (m *Manager) SetModelHost(h ModelHost) {
	m.mu.Lock()
	m.host = h
	m.mu.Unlock()
}

func (m *Manager) modelHost() ModelHost {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.host
}

// Status describes one link, for the cluster view.
type Status struct {
	Addr      string `json:"addr"`
	Node      string `json:"node,omitempty"`
	Connected bool   `json:"connected"`
	LastError string `json:"last_error,omitempty"`
	// Secured reports whether the link is encrypted and mutually
	// authenticated. Shown so a link still running in the clear inside an
	// otherwise secured cluster is visible rather than merely logged once.
	Secured bool `json:"secured"`
}

// Status reports every link's state, sorted by address.
func (m *Manager) Status() []Status {
	m.mu.Lock()
	links := make([]*Link, 0, len(m.links))
	for _, l := range m.links {
		links = append(links, l)
	}
	m.mu.Unlock()

	out := make([]Status, 0, len(links))
	for _, l := range links {
		out = append(out, l.status())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Addr < out[j].Addr })
	return out
}

// claimNode records that addr is the link serving the given peer node,
// reporting false if another address already is. Two addresses for one machine
// — "localhost:8081" and "127.0.0.1:8081", say — would otherwise each open a
// link and replicate everything twice.
func (m *Manager) claimNode(nodeID, addr string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if owner, taken := m.owner[nodeID]; taken && owner != addr {
		return false
	}
	m.owner[nodeID] = addr
	return true
}

func (m *Manager) releaseNode(nodeID, addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.owner[nodeID] == addr {
		delete(m.owner, nodeID)
	}
}

// isSelfAddr reports whether an address is this node's own.
func (m *Manager) isSelfAddr(base string) bool {
	own, ok := normalise(m.addr, m.scheme())
	return ok && own == base
}

// normalise turns "host:port", "//host:port" or a full URL into a consistent
// base URL, so the same peer named two ways is recognised as one.
//
// An address that names no scheme takes the given default, which is how a
// secured cluster dials https without every address having to say so. An
// address that does name one keeps it, so a mixed cluster is expressible while
// one is being upgraded.
func normalise(addr, defaultScheme string) (string, bool) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", false
	}
	if defaultScheme == "" {
		defaultScheme = "http"
	}
	if !strings.Contains(addr, "://") {
		addr = defaultScheme + "://" + strings.TrimPrefix(addr, "//")
	}
	u, err := url.Parse(addr)
	if err != nil || u.Host == "" {
		return "", false
	}
	host := u.Hostname()
	// A node listening on every interface advertises 0.0.0.0, which is not
	// somewhere a peer can dial; assume it means the machine we heard it from.
	if host == "0.0.0.0" || host == "::" {
		return "", false
	}
	port := u.Port()
	if port == "" {
		port = defaultPeerPort
	}
	// Collapse the loopback spellings so one machine is not two peers.
	if host == "localhost" {
		host = "127.0.0.1"
	}
	return (&url.URL{Scheme: u.Scheme, Host: host + ":" + port}).String(), true
}
