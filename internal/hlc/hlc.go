// Package hlc implements a hybrid logical clock: wall-clock-ish timestamps
// that still respect causality.
//
// Every node in the cluster is the sole writer for its own messages, so no two
// nodes ever contend for the same slot in the log. What they do need is a
// single ordering that every node computes identically, that roughly tracks
// real time (so a transcript reads sensibly), and that never places an effect
// before its cause. A hybrid logical clock gives all three: each stamp carries
// a wall-clock millisecond, a logical counter that breaks ties and absorbs
// clock skew, and the originating node id as a final deterministic tiebreak.
//
// The algorithm is the one described by Kulkarni et al., "Logical Physical
// Clocks and Consistent Snapshots in Globally Distributed Databases" (2014).
package hlc

import (
	"cmp"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultMaxDrift is how far ahead of local time a peer's wall clock may be
// before Observe refuses to adopt it. Without a bound, one node with a badly
// set clock would drag the whole cluster's ordering into the future and keep it
// there: every subsequent stamp would inherit the bogus wall time, and no
// amount of fixing the offending machine afterwards would bring it back.
const DefaultMaxDrift = 5 * time.Minute

// ErrDrift reports that a remote stamp's wall clock was too far ahead of local
// time and was ignored. The returned stamp is still usable; the error is a
// signal to log and investigate, not a reason to drop the message.
var ErrDrift = errors.New("remote clock beyond max drift")

// Stamp is a point in the cluster's logical timeline. The zero Stamp sorts
// before every real one, which makes it the natural "from the beginning"
// cursor.
type Stamp struct {
	// Wall is milliseconds since the Unix epoch.
	Wall int64 `json:"wall"`
	// Logical breaks ties within the same millisecond and absorbs skew.
	Logical uint32 `json:"logical"`
	// Node is the id of the node that issued the stamp. It makes the total
	// order deterministic when Wall and Logical both match, which is what
	// lets every node sort the merged log identically without talking to
	// anyone.
	Node string `json:"node"`
}

// Compare orders stamps by wall time, then logical counter, then node id.
func (s Stamp) Compare(o Stamp) int {
	if c := cmp.Compare(s.Wall, o.Wall); c != 0 {
		return c
	}
	if c := cmp.Compare(s.Logical, o.Logical); c != 0 {
		return c
	}
	return cmp.Compare(s.Node, o.Node)
}

// Before reports whether s sorts before o.
func (s Stamp) Before(o Stamp) bool { return s.Compare(o) < 0 }

// IsZero reports whether s is the zero stamp.
func (s Stamp) IsZero() bool { return s == Stamp{} }

// Time returns the wall-clock component. It is good enough to show a reader
// and not good enough to measure anything with.
func (s Stamp) Time() time.Time { return time.UnixMilli(s.Wall) }

// String renders the stamp as "wall.logical.node", a form that is safe in a
// URL query, an HTTP header and an SSE id, and that sorts correctly as a
// string only by accident — always compare with Compare, never as text.
func (s Stamp) String() string {
	return strconv.FormatInt(s.Wall, 10) + "." + strconv.FormatUint(uint64(s.Logical), 10) + "." + s.Node
}

// ParseStamp reads back what String wrote. An empty string parses to the zero
// stamp so that a missing cursor means "from the beginning".
func ParseStamp(s string) (Stamp, error) {
	if s == "" {
		return Stamp{}, nil
	}
	parts := strings.SplitN(s, ".", 3)
	if len(parts) != 3 {
		return Stamp{}, fmt.Errorf("malformed stamp %q", s)
	}
	wall, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return Stamp{}, fmt.Errorf("malformed stamp %q: bad wall: %w", s, err)
	}
	logical, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return Stamp{}, fmt.Errorf("malformed stamp %q: bad logical: %w", s, err)
	}
	if parts[2] == "" {
		// The zero stamp's own String is "0.0.", and it is written by any
		// record whose Updated was never set, such as one from an older
		// build. Reading it back must give the zero stamp, not an error.
		if wall == 0 && logical == 0 {
			return Stamp{}, nil
		}
		return Stamp{}, fmt.Errorf("malformed stamp %q: empty node", s)
	}
	return Stamp{Wall: wall, Logical: uint32(logical), Node: parts[2]}, nil
}

// Clock issues stamps for one node. It is safe for concurrent use.
type Clock struct {
	node     string
	now      func() time.Time
	maxDrift time.Duration

	mu   sync.Mutex
	last Stamp
}

// New returns a clock issuing stamps for the given node id.
func New(node string) *Clock {
	return &Clock{node: node, now: time.Now, maxDrift: DefaultMaxDrift}
}

// NewWithClock is New with an injectable time source, for tests.
func NewWithClock(node string, now func() time.Time) *Clock {
	return &Clock{node: node, now: now, maxDrift: DefaultMaxDrift}
}

// Node returns the node id this clock stamps with.
func (c *Clock) Node() string { return c.node }

// Restore reinstates a stamp previously issued by this node, so that a restart
// does not let the node's new messages sort before its old ones. It reports
// whether the stamp was adopted.
//
// A stamp from this node's own past is trusted further than a peer's, since a
// local wall-clock rollback is exactly what it protects against — but not
// without limit. Reinstating a stamp from a wildly wrong clock would make the
// mistake permanent: every stamp this node issued until real time caught up
// would inherit the bogus wall time, every peer would refuse it, and nothing
// the operator did to the machine afterwards would bring the node back. Beyond
// the drift bound the clock starts from real time and the caller logs it.
func (c *Clock) Restore(local Stamp) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if local.Node != c.node || !c.last.Before(local) {
		return false
	}
	if local.Wall > c.now().UnixMilli()+c.maxDrift.Milliseconds() {
		return false
	}
	c.last = local
	return true
}

// Now issues a stamp for a locally originated event. Successive calls are
// strictly increasing even when the wall clock stands still or goes backwards,
// so a node's own messages are always totally ordered among themselves.
func (c *Clock) Now() Stamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	wall := c.now().UnixMilli()
	if wall > c.last.Wall {
		c.last = Stamp{Wall: wall}
	} else {
		c.last.Logical++
	}
	c.last.Node = c.node
	return c.last
}

// Observe folds a stamp received from a peer into the clock and returns the
// clock's new reading. Calling it before handling a remote message is what
// guarantees that anything this node subsequently says sorts after the message
// it is replying to, however badly the two machines' clocks agree.
//
// It returns ErrDrift, along with a usable stamp, if the remote wall clock was
// too far ahead to adopt.
func (c *Clock) Observe(remote Stamp) (Stamp, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	wall := c.now().UnixMilli()
	var err error
	if remote.Wall > wall+c.maxDrift.Milliseconds() {
		err = fmt.Errorf("%w: node %s is %s ahead", ErrDrift, remote.Node,
			time.Duration(remote.Wall-wall)*time.Millisecond)
		remote.Wall, remote.Logical = 0, 0
	}

	switch {
	case wall > c.last.Wall && wall > remote.Wall:
		// Real time has moved on past both; the counter can reset.
		c.last = Stamp{Wall: wall}
	case remote.Wall > c.last.Wall:
		c.last = Stamp{Wall: remote.Wall, Logical: remote.Logical + 1}
	case c.last.Wall > remote.Wall:
		c.last.Logical++
	default:
		c.last.Logical = max(c.last.Logical, remote.Logical) + 1
	}
	c.last.Node = c.node
	return c.last, err
}

// Peek returns the clock's current reading without advancing it.
func (c *Clock) Peek() Stamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}
