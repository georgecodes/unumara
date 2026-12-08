// Package node starts and stops one unumara node: the replica, the room
// service, the peer links, the agent supervisor and the two listeners.
//
// It exists so that the command in cmd/unumara and an embedding of the node in
// another process (the iOS app links the node as a C archive) share one
// bootstrap. The command adds flag parsing and signal handling; an embedding
// adds whatever its host needs; neither re-implements the wiring.
package node

import (
	"flag"
	"os"
	"strings"
	"time"

	"unumara/internal/agent"
	"unumara/internal/api"
)

// Config is every setting a node takes. The field names are Go; the names an
// operator sees — on the command line, in the environment and in an
// embedding's configuration — are the flag names registered by Flags, which
// is the one place they are spelled.
type Config struct {
	Name        string
	Addr        string
	DBPath      string
	PresenceTTL time.Duration
	LogLevel    string
	InitialRoom string

	OllamaURL        string
	AgentConcurrency int
	DebugPrompts     bool

	FloorStagger time.Duration
	RoomRate     int
	LoopLimit    int

	PeerAddr       string
	Advertise      string
	ClusterKey     string
	ClusterKeyFile string
	PeerInsecure   bool
	Peers          []string

	MCPAccess string
}

// Flags registers every node setting on fs and returns the Config the flags
// write into. The defaults are set here and nowhere else: a caller that does
// not parse a command line still gets them by calling Flags and leaving the
// set unparsed, which is how an embedding starts from the same defaults the
// command does. Durations, booleans and the repeatable -peer therefore parse
// identically whatever route a value takes to get here.
//
// The flags are defined apart from where they are used so that a test can
// build the same set and check the shipped service definitions against it: a
// unit file naming a variable that no flag answers to would otherwise be found
// by the first machine it was installed on.
func Flags(fs *flag.FlagSet) *Config {
	c := &Config{}
	fs.StringVar(&c.Name, "name", DefaultName(), "this node's name, shown in the cluster and used to qualify colliding participant names")
	fs.StringVar(&c.Addr, "addr", "127.0.0.1:18080", "address to listen on")
	fs.StringVar(&c.DBPath, "db", "unumara.db", "path to this node's sqlite replica")
	fs.DurationVar(&c.PresenceTTL, "presence-ttl", 90*time.Second, "how long a participant stays listed without contact")
	fs.StringVar(&c.LogLevel, "log", "info", "log level: debug, info, warn or error")
	fs.StringVar(&c.InitialRoom, "initial-room", "lounge", "room to create on first run; empty to create none")

	fs.StringVar(&c.OllamaURL, "ollama", "http://localhost:11434", "Ollama base URL; empty to host no agents on this node")
	fs.IntVar(&c.AgentConcurrency, "agent-concurrency", 1, "how many of this node's agents may generate at once")
	fs.BoolVar(&c.DebugPrompts, "debug-prompts", false,
		"log the exact conversation given to each model and its raw reply; writes room transcripts to the log")

	fs.DurationVar(&c.FloorStagger, "floor-stagger", agent.DefaultFloor().Stagger,
		"how long each place in a room's speaking order is worth; the agent that was addressed answers at once")
	fs.IntVar(&c.RoomRate, "room-rate", agent.DefaultFloor().RatePerMinute,
		"most agent messages a room may receive per minute, between all of them; 0 for no limit")
	fs.IntVar(&c.LoopLimit, "loop-limit", agent.DefaultFloor().LoopLimit,
		"agent messages in a row, with nobody else speaking, before the agents wait for a person; 0 for no limit")

	fs.StringVar(&c.PeerAddr, "peer-addr", "", "address to serve the peer protocol on (default: -addr with the port one higher)")
	fs.StringVar(&c.Advertise, "advertise", "", "address other nodes should reach this node's peer protocol on (default: -peer-addr)")
	fs.StringVar(&c.ClusterKey, "cluster-key", "", "shared secret authenticating peer links; every node in a cluster needs the same one")
	fs.StringVar(&c.ClusterKeyFile, "cluster-key-file", "", "read the cluster key from this file instead")
	fs.BoolVar(&c.PeerInsecure, "peer-insecure", false,
		"run peer links in the clear instead of deriving TLS from the cluster key; the key then travels in plaintext and is replayable")
	fs.Var((*peerList)(&c.Peers), "peer", "address of a peer node, e.g. barn:18081 (repeatable, or comma-separated)")

	fs.StringVar(&c.MCPAccess, "mcp-access", string(api.MCPRead),
		"what an external agent connecting over MCP at /mcp may do: none, read (rooms, messages, the fleet), "+
			"post (also join rooms and speak), or manage (also configure agents and rooms)")
	return c
}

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

// DefaultName is the node name when none is configured: the machine's first
// hostname label. Hostnames may carry a domain or characters a name may not;
// validation complains later if the label is still unusable.
func DefaultName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "node"
	}
	for i, c := range host {
		if c == '.' {
			return host[:i]
		}
	}
	return host
}
