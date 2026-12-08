package peer

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/room"
	"unumara/internal/store"
)

const key = "test-cluster-key"

// node is one in-process node: a replica, a room service, a peer handler and
// an HTTP server, so a test can build a real cluster without real machines.
type node struct {
	t       *testing.T
	name    string
	svc     *room.Service
	mgr     *Manager
	handler *Handler
	server  *httptest.Server
	// reachable gates the peer handler, simulating a netsplit without taking
	// the listener down, so the address stays valid and peers reconnect to
	// the same place once it heals. Atomic because the test goroutine flips it
	// while the server's goroutines are reading it.
	reachable atomic.Bool
	// afterSync, when set, runs once inside this node's /peer/sync handler
	// after the batch has been written but before the handler returns. The
	// response is small enough to sit in the server's buffer until then, so
	// whatever the hook does is guaranteed to land after the peer's batch was
	// built and before the peer could possibly have read it — the exact
	// window a link has to cover between catching up and streaming.
	afterSync atomic.Pointer[func()]
	// warnings collects everything this node logged at WARN or above, so a
	// test can assert that a peer's traffic gave it nothing to complain about.
	warnings *logBuffer
}

// logBuffer is a slog sink safe for the server goroutines that write to it
// while the test goroutine reads.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// sever makes a node unreachable to peers and drops the connections it is
// already serving. Gating new requests alone is not a netsplit: an event
// stream opened beforehand would keep delivering, which is exactly the
// mistake that made the first version of this test pass for the wrong reason.
func (n *node) sever() {
	n.reachable.Store(false)
	n.server.CloseClientConnections()
}

func (n *node) heal() { n.reachable.Store(true) }

// newNode builds an unsecured node: peer links in the clear, as a cluster
// started without TLS runs.
func newNode(t *testing.T, name string) *node { return newNodeWith(t, name, nil) }

// newSecureNode builds a node whose peer links are mutually authenticated TLS.
// Pass the same authority to every node of one cluster, since in production
// they all derive it from the same cluster key.
func newSecureNode(t *testing.T, name string, auth *Authority) *node {
	t.Helper()
	if auth == nil {
		t.Fatal("newSecureNode needs an authority")
	}
	return newNodeWith(t, name, auth)
}

func newNodeWith(t *testing.T, name string, auth *Authority) *node {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), name+".db"))
	if err != nil {
		t.Fatalf("open store for %s: %v", name, err)
	}
	t.Cleanup(func() { st.Close() })

	id, err := st.Identity(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	// Warnings are kept rather than discarded: some tests assert that a node
	// had nothing to complain about, and a warning is how this code reports a
	// peer sending it something it must refuse.
	warnings := &logBuffer{}
	quiet := slog.New(slog.NewTextHandler(warnings, &slog.HandlerOptions{Level: slog.LevelWarn}))
	svc, err := room.New(st, id, time.Minute, quiet)
	if err != nil {
		t.Fatal(err)
	}

	n := &node{t: t, name: name, svc: svc, warnings: warnings}
	n.reachable.Store(true)
	n.mgr = NewManager(svc, key, "", auth, quiet)

	// The gate sits in front of the peer handler so a test can sever the link
	// while leaving the address intact.
	mux := http.NewServeMux()
	mux.Handle("/peer/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !n.reachable.Load() {
			http.Error(w, "unreachable", http.StatusServiceUnavailable)
			return
		}
		n.handler.ServeHTTP(w, r)
		if r.URL.Path == "/peer/sync" {
			if hook := n.afterSync.Swap(nil); hook != nil {
				(*hook)()
			}
		}
	}))

	if auth == nil {
		n.server = httptest.NewServer(mux)
	} else {
		cfg, err := auth.ServerConfig(id.NodeID)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewUnstartedServer(mux)
		// Set before StartTLS so it uses the cluster's certificate rather
		// than generating its own — the point is to exercise ours.
		srv.TLS = cfg
		srv.StartTLS()
		n.server = srv
	}
	t.Cleanup(n.server.Close)

	// The advertised address is only known once the test server is listening.
	n.mgr.addr = n.server.URL
	n.handler = NewHandler(svc, n.mgr, key, n.server.URL, quiet)
	return n
}

// start begins dialling the given peers.
func (n *node) start(ctx context.Context, peers ...*node) {
	addrs := make([]string, 0, len(peers))
	for _, p := range peers {
		addrs = append(addrs, p.server.URL)
	}
	n.mgr.Start(ctx, addrs)
	n.t.Cleanup(n.mgr.Stop)
}

func (n *node) nodeID() string { return n.svc.Identity().NodeID }

// agentWrite posts an agent write straight at this node's peer endpoint,
// bypassing the link layer, so a test can exercise what the home node does
// with a request without first arranging for replication to have happened.
func (n *node) agentWrite(t *testing.T, req AgentWrite) agentWriteResult {
	t.Helper()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	httpReq, err := http.NewRequest(http.MethodPost, n.server.URL+"/peer/agents", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+key)
	httpReq.Header.Set(HeaderNode, "some-other-node")

	resp, err := n.server.Client().Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var res agentWriteResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		t.Fatalf("decoding the peer's answer: %v", err)
	}
	return res
}

// modelsFor returns the models this node believes another node has.
func (n *node) modelsFor(nodeID string) []string {
	return n.nodeFor(nodeID).Models
}

// nodeFor is this node's record of another, as replicated to it.
func (n *node) nodeFor(nodeID string) chat.Node {
	n.t.Helper()
	nodes, err := n.svc.Store().Nodes(context.Background())
	if err != nil {
		n.t.Fatal(err)
	}
	for _, rec := range nodes {
		if rec.ID == nodeID {
			return rec
		}
	}
	return chat.Node{}
}

// fakeHost stands in for the agent supervisor on a node with an Ollama: it
// keeps a list of what is "in memory" and publishes the node record when it
// changes, as the real one does.
type fakeHost struct {
	n      *node
	mu     sync.Mutex
	models []string
	loaded []string
}

func hostModels(n *node, models ...string) *fakeHost {
	h := &fakeHost{n: n, models: models}
	n.mgr.SetInventory(models, nil)
	n.mgr.SetModelHost(h)
	return h
}

func (h *fakeHost) set(ctx context.Context, model string, resident bool) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Contains(h.models, model) {
		return fmt.Errorf("%w: %s", chat.ErrUnknownModel, model)
	}
	h.loaded = slices.DeleteFunc(h.loaded, func(m string) bool { return m == model })
	if resident {
		h.loaded = append(h.loaded, model)
	}
	h.n.mgr.SetInventory(h.models, h.loaded)
	return h.n.svc.PublishSelf(ctx, h.n.server.URL, h.models, h.loaded)
}

func (h *fakeHost) LoadModel(ctx context.Context, model string) error { return h.set(ctx, model, true) }
func (h *fakeHost) UnloadModel(ctx context.Context, model string) error {
	return h.set(ctx, model, false)
}
func (h *fakeHost) NodeRecord(ctx context.Context) (chat.Node, error) {
	rec := h.n.nodeFor(h.n.nodeID())
	rec.Self = true
	return rec, nil
}

// texts returns the chat messages a node holds for a room, in transcript order.
func (n *node) texts(roomID string) []string {
	n.t.Helper()
	msgs, err := n.svc.Messages(context.Background(), roomID, hlc.Stamp{}, 0)
	if err != nil {
		n.t.Fatal(err)
	}
	var out []string
	for _, m := range msgs {
		if m.Kind == chat.KindChat {
			out = append(out, m.Text)
		}
	}
	return out
}

func (n *node) post(roomID, who, text string) chat.Message {
	n.t.Helper()
	m, err := n.svc.Post(context.Background(), roomID,
		room.Author{Name: who, Kind: chat.AuthorHuman}, text)
	if err != nil {
		n.t.Fatalf("%s posting %q: %v", n.name, text, err)
	}
	return m
}

// eventually polls until cond holds or the deadline passes. Replication is
// asynchronous by design, so every cross-node assertion needs this.
//
// The deadline is generous because `go test ./...` runs packages in parallel,
// and under -race a loaded machine is slow enough that a tight one measures
// how busy the machine is rather than whether the code works.
//
// Generous, not unlimited, and raising it is not a fix. These tests flaked
// once and the first instinct — a bigger number — was wrong: the cause was a
// real gap between catch-up and the push subscription, which left a message
// waiting on a reconnect that the backoff could put half a minute away. A
// timeout here means something is stuck; go and find out what.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestTwoNodesConverge(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}

	// Only studio is told about barn. The link is full duplex, so barn's
	// messages must reach studio even though barn was never configured.
	studio.start(ctx, barn)
	barn.start(ctx)

	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	studio.post(rm.ID, "george", "from the studio")
	eventually(t, "barn to receive studio's message", func() bool {
		return slices.Contains(barn.texts(rm.ID), "from the studio")
	})

	barn.post(rm.ID, "marina", "from the barn")
	eventually(t, "studio to receive barn's message", func() bool {
		return slices.Contains(studio.texts(rm.ID), "from the barn")
	})

	// Both now agree on the transcript, in the same order.
	eventually(t, "both nodes to agree", func() bool {
		return slices.Equal(studio.texts(rm.ID), barn.texts(rm.ID)) &&
			len(studio.texts(rm.ID)) == 2
	})
	if got := studio.texts(rm.ID); !slices.Equal(got, []string{"from the studio", "from the barn"}) {
		t.Errorf("transcript = %v", got)
	}
}

// A reply must sort after the message it answers on every node, which is the
// clock's whole job.
func TestCausalityHoldsAcrossNodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx)
	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	for i := range 5 {
		q := fmt.Sprintf("question %d", i)
		studio.post(rm.ID, "george", q)
		eventually(t, "barn to see "+q, func() bool {
			return slices.Contains(barn.texts(rm.ID), q)
		})
		a := fmt.Sprintf("answer %d", i)
		barn.post(rm.ID, "marina", a)
		eventually(t, "studio to see "+a, func() bool {
			return slices.Contains(studio.texts(rm.ID), a)
		})
	}

	want := []string{}
	for i := range 5 {
		want = append(want, fmt.Sprintf("question %d", i), fmt.Sprintf("answer %d", i))
	}
	for _, n := range []*node{studio, barn} {
		if got := n.texts(rm.ID); !slices.Equal(got, want) {
			t.Errorf("%s transcript = %v, want questions and answers interleaved in order", n.name, got)
		}
	}
}

// The case the watermarks exist for: a node goes away, both sides keep
// talking, and the histories merge when it returns.
func TestNetsplitHealsWithoutLosingMessages(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)

	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})
	studio.post(rm.ID, "george", "before the split")
	eventually(t, "barn to see the first message", func() bool {
		return slices.Contains(barn.texts(rm.ID), "before the split")
	})

	// Sever it. Each side carries on alone.
	studio.sever()
	barn.sever()
	time.Sleep(150 * time.Millisecond) // let the dropped streams be noticed

	for i := range 3 {
		studio.post(rm.ID, "george", fmt.Sprintf("studio alone %d", i))
		barn.post(rm.ID, "marina", fmt.Sprintf("barn alone %d", i))
	}
	if got := len(studio.texts(rm.ID)); got != 4 {
		t.Fatalf("studio holds %d messages during the split, want its own 4", got)
	}
	if got := len(barn.texts(rm.ID)); got != 4 {
		t.Fatalf("barn holds %d messages during the split, want its own 4", got)
	}

	// Heal. Catch-up is watermark-driven, so each side asks for exactly what
	// it is missing rather than replaying the room.
	studio.heal()
	barn.heal()

	eventually(t, "both nodes to hold all seven messages", func() bool {
		return len(studio.texts(rm.ID)) == 7 && len(barn.texts(rm.ID)) == 7
	})
	if a, b := studio.texts(rm.ID), barn.texts(rm.ID); !slices.Equal(a, b) {
		t.Errorf("nodes disagree after healing:\n studio %v\n barn   %v", a, b)
	}
	// Nothing duplicated, despite both directions carrying every message.
	seen := map[string]int{}
	for _, text := range studio.texts(rm.ID) {
		seen[text]++
	}
	for text, n := range seen {
		if n != 1 {
			t.Errorf("message %q stored %d times", text, n)
		}
	}
}

// A message posted on a peer between the moment it built our catch-up batch
// and the moment our subscription to its event stream exists is in neither,
// and nothing else will ever carry it: the link is healthy, so there is no
// reconnect to redo the catch-up. The link must therefore open the stream
// before it asks for the batch.
//
// The link is deliberately one-directional here. In a cluster where both
// sides dial, the other direction's push usually papers over this gap, which
// is why the netsplit test only caught it one run in twenty.
func TestAMessagePostedDuringCatchUpIsNotLost(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")

	// Studio posts from inside its own sync handler, so the message is
	// certain to be newer than the batch barn receives.
	hook := func() { studio.post(rm.ID, "george", "posted during catch-up") }
	studio.afterSync.Store(&hook)

	// Only barn dials. Studio's manager is never started, so it does not dial
	// barn back when the greeting tells it barn's address, and barn's pull is
	// the only route the message has.
	barn.start(ctx, studio)

	eventually(t, "barn to see the message posted during catch-up", func() bool {
		return slices.Contains(barn.texts(rm.ID), "posted during catch-up")
	})
	if studio.afterSync.Load() != nil {
		t.Fatal("the sync hook never ran; the test exercised nothing")
	}
}

// C is told only about A, and must end up linked to B as well.
func TestGossipSpreadsPeers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a, b, c := newNode(t, "alpha"), newNode(t, "bravo"), newNode(t, "charlie")
	rm, _ := a.svc.CreateRoom(ctx, "lounge", "")

	a.start(ctx, b) // alpha knows bravo
	b.start(ctx)
	c.start(ctx, a) // charlie knows only alpha

	eventually(t, "charlie to learn about bravo", func() bool {
		for _, st := range c.mgr.Status() {
			if st.Node == b.nodeID() && st.Connected {
				return true
			}
		}
		return false
	})

	// And a message from bravo reaches charlie, which was never told it existed.
	eventually(t, "charlie to learn the room", func() bool {
		_, err := c.svc.Room(ctx, rm.ID)
		return err == nil
	})
	b.post(rm.ID, "marina", "hello from bravo")
	eventually(t, "charlie to receive bravo's message", func() bool {
		return slices.Contains(c.texts(rm.ID), "hello from bravo")
	})
}

func TestPresenceCrossesNodesAndDeparturesSettle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	if err := studio.svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	if err := barn.svc.Join(ctx, rm.ID, room.Author{Name: "marina", Kind: chat.AuthorAgent}); err != nil {
		t.Fatal(err)
	}

	names := func(n *node) []string {
		people, err := n.svc.Participants(ctx, rm.ID)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, p := range people {
			out = append(out, p.Name)
		}
		return out
	}

	eventually(t, "each node to see both participants", func() bool {
		return slices.Equal(names(studio), []string{"george", "marina"}) &&
			slices.Equal(names(barn), []string{"george", "marina"})
	})

	// An agent on the far node is still recognisable as an agent.
	people, _ := studio.svc.Participants(ctx, rm.ID)
	for _, p := range people {
		if p.Name == "marina" {
			if p.Kind != chat.AuthorAgent {
				t.Errorf("marina's kind = %q across the link, want agent", p.Kind)
			}
			if p.Node != barn.nodeID() {
				t.Errorf("marina's node = %q, want barn's id", p.Node)
			}
		}
	}

	// A departure must settle promptly rather than wait out the TTL.
	if err := barn.svc.Leave(ctx, rm.ID, room.Author{Name: "marina", Kind: chat.AuthorAgent}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to see marina leave", func() bool {
		return slices.Equal(names(studio), []string{"george"})
	})
}

func TestRoomClosureReplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	if _, err := studio.svc.SetRoomMeta(ctx, rm.ID, "", "winding down", chat.RoomClosed); err != nil {
		t.Fatal(err)
	}
	eventually(t, "barn to see the room closed", func() bool {
		got, err := barn.svc.Room(ctx, rm.ID)
		return err == nil && got.State == chat.RoomClosed && got.Topic == "winding down"
	})

	// And barn refuses posts to it, without having been told directly.
	if _, err := barn.svc.Post(ctx, rm.ID, room.Author{Name: "marina", Kind: chat.AuthorHuman}, "hello?"); err == nil {
		t.Error("barn accepted a post to a room closed elsewhere")
	}

	// Reopening replicates too.
	if _, err := studio.svc.SetRoomMeta(ctx, rm.ID, "", "", chat.RoomOpen); err != nil {
		t.Fatal(err)
	}
	eventually(t, "barn to see the room reopened", func() bool {
		got, err := barn.svc.Room(ctx, rm.ID)
		return err == nil && got.State == chat.RoomOpen
	})
}

func TestModelInventoryReachesOtherNodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	barn.mgr.SetInventory([]string{"qwen3.5:4b", "llama3.3:70b"}, nil)
	studio.start(ctx, barn)
	barn.start(ctx, studio)

	eventually(t, "studio to learn barn's models", func() bool {
		return slices.Equal(studio.modelsFor(barn.nodeID()), []string{"qwen3.5:4b", "llama3.3:70b"})
	})
}

// Pulling a model on one machine must show up in the other's picker without
// waiting for a reconnect, or an operator would configure an agent against a
// stale list.
// A node's context size is written by the node itself, at another node's
// request, and the new record comes back along the link like any other.
func TestContextSizeIsWrittenAtItsNodeAndReplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	hostModels(barn, "qwen3.5:4b")
	if err := barn.svc.PublishSelf(ctx, barn.server.URL, []string{"qwen3.5:4b"}, nil); err != nil {
		t.Fatal(err)
	}
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "studio to learn barn's models", func() bool {
		return len(studio.modelsFor(barn.nodeID())) == 1
	})
	// The greeting applies barn's record, models and all, a moment before
	// the link claims barn's id; a proxied write routes by that claim, so
	// wait for the link itself or the write can find "no link" on a slow
	// machine. Seen once in CI under -race.
	eventually(t, "studio's link to barn to be up", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Node == barn.nodeID() && st.Connected {
				return true
			}
		}
		return false
	})

	size := 16384
	got, err := studio.mgr.WriteNodeAt(ctx, barn.nodeID(), NodeWrite{ContextSize: &size})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != barn.nodeID() || got.ContextSize != 16384 || got.Self {
		t.Errorf("barn answered %+v, want its own record with the window set and not flagged as ours", got)
	}
	if n, _ := barn.svc.ContextSize(ctx); n != 16384 {
		t.Errorf("barn's agents would read %d", n)
	}
	eventually(t, "studio's copy of barn's record to carry the window", func() bool {
		return studio.nodeFor(barn.nodeID()).ContextSize == 16384
	})

	// A node that hosts no models has no use for the setting and refuses it,
	// and a nonsense size is refused where it was meant to apply, each with
	// the status the operator's node should mirror.
	var remote *RemoteError
	if _, err := barn.mgr.WriteNodeAt(ctx, studio.nodeID(), NodeWrite{ContextSize: &size}); !errors.As(err, &remote) || remote.Status != http.StatusConflict {
		t.Errorf("writing to a node without models: err = %v, want a 409", err)
	}
	tiny := 10
	if _, err := studio.mgr.WriteNodeAt(ctx, barn.nodeID(), NodeWrite{ContextSize: &tiny}); !errors.As(err, &remote) || remote.Status != http.StatusBadRequest {
		t.Errorf("writing a 10-token window: err = %v, want a 400", err)
	}
	if n, _ := barn.svc.ContextSize(ctx); n != 16384 {
		t.Errorf("the refused write changed the setting to %d", n)
	}
}

func TestNewModelsReachOtherNodesWhileLinked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		return len(studio.mgr.Status()) > 0 && studio.mgr.Status()[0].Connected
	})

	// barn learns about a model only after the link is already up.
	if err := barn.svc.PublishSelf(ctx, barn.server.URL, []string{"freshly-pulled:7b"}, nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to see the new model", func() bool {
		return slices.Contains(studio.modelsFor(barn.nodeID()), "freshly-pulled:7b")
	})

	// And our own record is not overwritten by a peer's older copy of it.
	if err := studio.svc.PublishSelf(ctx, studio.server.URL, []string{"ours:1b"}, nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, "barn to see studio's model", func() bool {
		return slices.Contains(barn.modelsFor(studio.nodeID()), "ours:1b")
	})
	if got := studio.modelsFor(studio.nodeID()); !slices.Equal(got, []string{"ours:1b"}) {
		t.Errorf("our own model list came back as %v", got)
	}
}

func TestWrongClusterKeyIsRefused(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.mgr.key = "the-wrong-key"
	studio.start(ctx, barn)

	studio.post(rm.ID, "george", "should not travel")

	// Give it long enough that a working link would certainly have delivered.
	time.Sleep(600 * time.Millisecond)
	if _, err := barn.svc.Room(ctx, rm.ID); err == nil {
		t.Error("barn learned a room across a link with the wrong key")
	}
	for _, st := range studio.mgr.Status() {
		if st.Connected {
			t.Errorf("link reports connected despite a bad key: %+v", st)
		}
	}
}

func TestPeerEndpointsRequireTheKey(t *testing.T) {
	n := newNode(t, "studio")
	client := n.server.Client()

	for _, path := range []string{"/peer/hello", "/peer/sync", "/peer/push"} {
		req, err := http.NewRequest(http.MethodPost, n.server.URL+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("POST %s without a key: status %d, want 403", path, resp.StatusCode)
		}

		req.Header.Set("Authorization", "Bearer nonsense")
		resp, err = client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("POST %s with a wrong key: status %d, want 403", path, resp.StatusCode)
		}
	}
}

// A node must not accept messages attributed to itself from a peer.
func TestPeerCannotForgeOurStream(t *testing.T) {
	ctx := context.Background()
	n := newNode(t, "studio")
	rm, _ := n.svc.CreateRoom(ctx, "lounge", "")

	forged := chat.Message{
		Node: n.nodeID(), Seq: 1, Room: rm.ID,
		Stamp: hlc.Stamp{Wall: time.Now().UnixMilli(), Node: n.nodeID()},
		Kind:  chat.KindChat, Author: "george", AuthorKind: chat.AuthorHuman,
		Text: "I never said this", Mentions: []string{},
	}
	ok, err := applyEnvelope(ctx, n.mgr, Envelope{Kind: KindMessage, Message: &forged}, "someone-else")
	if err == nil || ok {
		t.Fatalf("a forged message was accepted: ok=%v err=%v", ok, err)
	}
	if slices.Contains(n.texts(rm.ID), "I never said this") {
		t.Error("the forged message was stored")
	}
}

func TestApplyEnvelopeRejectsMalformedItems(t *testing.T) {
	ctx := context.Background()
	n := newNode(t, "studio")

	for _, env := range []Envelope{
		{Kind: KindMessage},
		{Kind: KindRoom},
		{Kind: KindNode},
		{Kind: KindPresence},
		{Kind: "nonsense"},
		{},
	} {
		if ok, err := applyEnvelope(ctx, n.mgr, env, "peer"); err == nil || ok {
			t.Errorf("envelope %+v: ok=%v err=%v, want an error", env, ok, err)
		}
	}
}

// A draft is local by design: it has no identity, so the replication model
// has no place for it. If this ever changes, it is a protocol change.
func TestDraftsAreNotReplicated(t *testing.T) {
	ev := room.Event{Kind: room.EventDraft, Room: "r", Draft: &chat.Draft{
		Room: "r", AgentID: "agent1", Author: "marina", Text: "half a",
	}}
	if env, ok := envelopeForEvent(nil, ev); ok {
		t.Errorf("a draft became envelope %+v; it must stay on this node", env)
	}
}

func TestNormaliseAddresses(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{"barn:18080", "http://barn:18080", true},
		{"http://barn:18080", "http://barn:18080", true},
		{"//barn:18080", "http://barn:18080", true},
		{"barn", "http://barn:18081", true},
		{"localhost:18081", "http://127.0.0.1:18081", true},
		{"http://localhost:18081", "http://127.0.0.1:18081", true},
		{"https://barn:8443", "https://barn:8443", true},
		// Not somewhere a peer can dial.
		{"0.0.0.0:18080", "", false},
		{"", "", false},
		{"   ", "", false},
		{"://nonsense", "", false},
	} {
		got, ok := normalise(tc.in, "http")
		if ok != tc.ok || got != tc.want {
			t.Errorf("normalise(%q, http) = %q,%v want %q,%v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// On a secured cluster an address with no scheme must be dialled over TLS, or
// a node would quietly fall back to the clear for every address gossip
// supplied without one.
func TestNormaliseAppliesTheClusterScheme(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"barn:18080", "https://barn:18080"},
		{"//barn:18080", "https://barn:18080"},
		{"barn", "https://barn:18081"},
		// An explicit scheme is kept, so one machine can still be reached in
		// the clear while a cluster is being upgraded.
		{"http://barn:18080", "http://barn:18080"},
		{"https://barn:8443", "https://barn:8443"},
	} {
		got, ok := normalise(tc.in, "https")
		if !ok || got != tc.want {
			t.Errorf("normalise(%q, https) = %q,%v want %q", tc.in, got, ok, tc.want)
		}
	}
}

// And the scheme a manager applies follows whether it has an authority.
func TestManagerSchemeFollowsSecurity(t *testing.T) {
	plain := newNode(t, "plain")
	if got := plain.mgr.scheme(); got != "http" {
		t.Errorf("unsecured manager scheme = %q, want http", got)
	}
	if plain.mgr.Secure() {
		t.Error("unsecured manager reports itself secure")
	}

	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	secure := newSecureNode(t, "secure", auth)
	if got := secure.mgr.scheme(); got != "https" {
		t.Errorf("secured manager scheme = %q, want https", got)
	}
	if !secure.mgr.Secure() {
		t.Error("secured manager does not report itself secure")
	}
}

// Two spellings of one peer must not produce two links, or everything would
// replicate twice.
func TestDuplicateAddressesForOneNodeYieldOneLink(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	// httptest serves on 127.0.0.1; the same node named another way.
	alias := "localhost" + barn.server.URL[len("http://127.0.0.1"):]

	studio.mgr.Start(ctx, []string{barn.server.URL, alias})
	t.Cleanup(studio.mgr.Stop)

	eventually(t, "a link to barn", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Node == barn.nodeID() && st.Connected {
				return true
			}
		}
		return false
	})
	// Both spellings normalise to the same address, so there is one link.
	if got := len(studio.mgr.Status()); got != 1 {
		t.Errorf("%d links for one peer: %+v", got, studio.mgr.Status())
	}
}

// Gossip inevitably points a node at itself; that must be quietly ignored
// rather than producing a link or an error loop.
func TestNodeIgnoresItself(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	n := newNode(t, "studio")
	n.mgr.Start(ctx, []string{n.server.URL})
	t.Cleanup(n.mgr.Stop)

	time.Sleep(200 * time.Millisecond)
	for _, st := range n.mgr.Status() {
		if st.Connected {
			t.Errorf("node linked to itself: %+v", st)
		}
	}
}

// Presence must settle. Applying a peer's presence publishes an event, and a
// link turns every event into a push, so an unchanged update echoed back would
// have two nodes trading presence forever. This caught exactly that: nearly
// two thousand presence events in six idle seconds.
func TestPresenceSettlesWhenIdle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	if err := studio.svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}
	if err := barn.svc.Join(ctx, rm.ID, room.Author{Name: "marina", Kind: chat.AuthorAgent}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both nodes to see both participants", func() bool {
		a, _ := studio.svc.Participants(ctx, rm.ID)
		b, _ := barn.svc.Participants(ctx, rm.ID)
		return len(a) == 2 && len(b) == 2
	})

	// Let whatever is in flight drain, then count what arrives while nothing
	// at all is happening.
	time.Sleep(500 * time.Millisecond)
	watcher := studio.svc.Subscribe(rm.ID)
	defer watcher.Close()

	deadline := time.After(2 * time.Second)
	events := 0
	for {
		select {
		case <-deadline:
			// A handful would be in-flight stragglers; hundreds is a loop.
			if events > 10 {
				t.Fatalf("%d events in two idle seconds: presence is echoing between nodes", events)
			}
			return
		case <-watcher.Events():
			events++
		case <-watcher.Done():
			t.Fatal("watcher was disconnected, which means it could not keep up with an idle room")
		}
	}
}

// Refreshing presence is how a client stays listed; it must not announce
// anything, or every client would spam the room on a timer.
func TestPresenceRefreshIsSilent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio := newNode(t, "studio")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	if err := studio.svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
		t.Fatal(err)
	}

	sub := studio.svc.Subscribe(rm.ID)
	defer sub.Close()
	for range 5 {
		if err := studio.svc.Join(ctx, rm.ID, room.Author{Name: "george", Kind: chat.AuthorHuman}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case ev := <-sub.Events():
		t.Errorf("refreshing presence published %+v", ev)
	case <-time.After(200 * time.Millisecond):
	}
	// But the participant is still listed.
	people, err := studio.svc.Participants(ctx, rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 1 {
		t.Errorf("participants = %+v, want george still listed", people)
	}
}

// Configuring an agent from the other node is the point of the whole exercise:
// sit at one machine, start a model on another.
func TestAgentConfigReplicatesAndWritesProxyToHome(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	// barn creates an agent it will run itself.
	created, err := barn.svc.CreateAgent(ctx, room.AgentSpec{
		Room: &rm.ID, Name: "marina", Model: "qwen3.5:4b",
	})
	if err != nil {
		t.Fatal(err)
	}

	// studio learns about it by replication.
	eventually(t, "studio to learn of the agent", func() bool {
		got, err := studio.svc.Agent(ctx, created.ID)
		return err == nil && got.Name == "marina" && got.Home == barn.nodeID()
	})

	// studio must not write a record for hardware it does not have.
	if _, err := studio.svc.UpdateAgent(ctx, created.ID, room.AgentSpec{Name: "renamed"}); !errors.Is(err, room.ErrNotHome) {
		t.Errorf("studio updating barn's agent: err = %v, want ErrNotHome", err)
	}

	// Routed through the link, the same change succeeds.
	persona := "A grumpy lighthouse keeper."
	updated, err := studio.mgr.WriteAgentAt(ctx, barn.nodeID(), AgentWrite{
		Op: OpUpdate, ID: created.ID,
		Spec: room.AgentSpec{Name: "marina2", Persona: &persona},
	})
	if err != nil {
		t.Fatalf("proxying an update to the home node: %v", err)
	}
	if updated.Name != "marina2" || updated.Persona != persona {
		t.Errorf("updated agent = %+v", updated)
	}

	// And barn, the authority, holds that change.
	eventually(t, "barn to hold the update", func() bool {
		got, err := barn.svc.Agent(ctx, created.ID)
		return err == nil && got.Name == "marina2" && got.Persona == persona
	})
	// As does studio, by replication rather than by writing it itself.
	eventually(t, "studio to see the update replicated back", func() bool {
		got, err := studio.svc.Agent(ctx, created.ID)
		return err == nil && got.Name == "marina2"
	})

	// Creating an agent on the far node works the same way.
	remote, err := studio.mgr.WriteAgentAt(ctx, barn.nodeID(), AgentWrite{
		Op:   OpCreate,
		Spec: room.AgentSpec{Room: &rm.ID, Name: "ada", Model: "gemma4:latest"},
	})
	if err != nil {
		t.Fatalf("proxying a create: %v", err)
	}
	if remote.Home != barn.nodeID() {
		t.Errorf("created agent is homed at %q, want barn", remote.Home)
	}

	// A refusal from the home node comes back with its own meaning intact,
	// not flattened into a generic failure.
	if _, err := studio.mgr.WriteAgentAt(ctx, barn.nodeID(), AgentWrite{
		Op:   OpCreate,
		Spec: room.AgentSpec{Room: &rm.ID, Name: "ada", Model: "gemma4:latest"},
	}); err == nil {
		t.Error("creating a duplicate name was accepted")
	} else {
		var remoteErr *RemoteError
		if !errors.As(err, &remoteErr) || remoteErr.Status != 409 {
			t.Errorf("duplicate name err = %v, want a 409 from the home node", err)
		}
	}
}

// A deleted agent must stay deleted: a tombstone, not a missing row that the
// next peer hands straight back.
func TestDeletedAgentIsNotResurrected(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	created, err := barn.svc.CreateAgent(ctx, room.AgentSpec{
		Room: &rm.ID, Name: "marina", Model: "m",
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to learn of the agent", func() bool {
		_, err := studio.svc.Agent(ctx, created.ID)
		return err == nil
	})

	if err := barn.svc.DeleteAgent(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to see the deletion", func() bool {
		_, err := studio.svc.Agent(ctx, created.ID)
		return errors.Is(err, room.ErrAgentDeleted)
	})

	// Force a fresh catch-up in both directions and confirm it stays gone.
	studio.sever()
	barn.sever()
	time.Sleep(150 * time.Millisecond)
	studio.heal()
	barn.heal()
	time.Sleep(900 * time.Millisecond)

	for _, n := range []*node{studio, barn} {
		if _, err := n.svc.Agent(ctx, created.ID); !errors.Is(err, room.ErrAgentDeleted) {
			t.Errorf("%s resurrected a deleted agent: err = %v", n.name, err)
		}
		agents, err := n.svc.Agents(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range agents {
			if a.ID == created.ID {
				t.Errorf("%s lists the deleted agent: %+v", n.name, a)
			}
		}
	}
}

// Writing to an agent whose home is unreachable must fail plainly rather than
// be accepted and lost.
func TestProxiedWriteFailsWhenHomeIsUnreachable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})
	created, err := barn.svc.CreateAgent(ctx, room.AgentSpec{
		Room: &rm.ID, Name: "marina", Model: "m",
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to learn of the agent", func() bool {
		_, err := studio.svc.Agent(ctx, created.ID)
		return err == nil
	})

	barn.sever()
	enabled := false
	_, err = studio.mgr.WriteAgentAt(ctx, barn.nodeID(), AgentWrite{
		Op: OpUpdate, ID: created.ID, Spec: room.AgentSpec{Enabled: &enabled},
	})
	if err == nil {
		t.Fatal("a write to an unreachable home node was accepted")
	}
	// And barn's own record is untouched, so nothing was half-applied.
	barn.heal()
	got, err := barn.svc.Agent(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Enabled {
		t.Error("the failed write was applied anyway")
	}
}

// The case that broke a real two-machine run: both nodes start with defaults,
// so both seed a room called "lounge" before they have ever met.
//
// A unique index on the room name made this unrecoverable — neither node would
// accept the other's room, so messages arrived for a room the far end had never
// heard of and were invisible. Room ids now come from the name, so the two
// seeded rooms are one room.
func TestBothNodesSeedingTheSameRoomNameConverges(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")

	// Each seeds its own, independently, exactly as a fresh node does.
	a, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	b, err := barn.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	if a.ID != b.ID {
		t.Fatalf("two nodes seeding \"lounge\" made different rooms: %q and %q", a.ID, b.ID)
	}

	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Connected {
				return true
			}
		}
		return false
	})

	// Neither node should be logging a refusal, and each should hold exactly
	// one lounge.
	for _, n := range []*node{studio, barn} {
		rooms, err := n.svc.Rooms(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(rooms) != 1 || rooms[0].Name != "lounge" {
			t.Errorf("%s holds %d rooms, want one lounge: %+v", n.name, len(rooms), rooms)
		}
	}

	// And a message posted on one is visible on the other, which was the
	// symptom: the message replicated but had no room to belong to.
	studio.post(a.ID, "george", "can you hear me?")
	eventually(t, "barn to see the message", func() bool {
		return slices.Contains(barn.texts(a.ID), "can you hear me?")
	})
	barn.post(a.ID, "marina", "loud and clear")
	eventually(t, "studio to see the reply", func() bool {
		return slices.Contains(studio.texts(a.ID), "loud and clear")
	})
}

// Names can still collide — a room renamed on one node and recreated on
// another. That must degrade to two rooms, not to broken replication.
func TestCollidingRoomNamesStillReplicate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	original, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	// studio renames its lounge, freeing the name but keeping the id.
	if _, err := studio.svc.SetRoomMeta(ctx, original.ID, "parlour", "", ""); err != nil {
		t.Fatal(err)
	}
	// studio then creates a fresh "lounge", which takes the derived id that
	// the renamed room still holds... so it settles onto the same room.
	// Instead have barn create one, which collides on name across nodes.
	theirs, err := barn.svc.CreateRoom(ctx, "parlour", "")
	if err != nil {
		t.Fatal(err)
	}
	if theirs.ID == original.ID {
		t.Skip("ids coincided; this test needs a genuine name-only collision")
	}

	studio.start(ctx, barn)
	barn.start(ctx, studio)

	// Both rooms must exist on both nodes, with their ids intact.
	for _, n := range []*node{studio, barn} {
		eventually(t, n.name+" to hold both rooms", func() bool {
			_, e1 := n.svc.Room(ctx, original.ID)
			_, e2 := n.svc.Room(ctx, theirs.ID)
			return e1 == nil && e2 == nil
		})
	}
	// And messages in each land in the right one.
	studio.post(original.ID, "george", "in studio's parlour")
	barn.post(theirs.ID, "marina", "in barn's parlour")
	eventually(t, "both messages to reach both nodes", func() bool {
		return slices.Contains(barn.texts(original.ID), "in studio's parlour") &&
			slices.Contains(studio.texts(theirs.ID), "in barn's parlour")
	})
	if slices.Contains(studio.texts(original.ID), "in barn's parlour") {
		t.Error("messages leaked between two rooms sharing a name")
	}
}

// Rooms replicate asynchronously, so creating a room and immediately putting
// an agent in it on another machine is a race the operator did nothing wrong
// to lose. The room record travels with the write.
//
// The two nodes here are deliberately never linked, so replication cannot
// quietly supply the room and make this pass for the wrong reason.
func TestAgentCreateCarriesTheRoomToItsHomeNode(t *testing.T) {
	ctx := context.Background()
	studio, barn := newNode(t, "studio"), newNode(t, "barn")

	rm, err := studio.svc.CreateRoom(ctx, "brand-new", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := barn.svc.Room(ctx, rm.ID); err == nil {
		t.Fatal("barn already knows the room; the test would prove nothing")
	}

	// Without the room, barn cannot act and says so.
	res := barn.agentWrite(t, AgentWrite{
		Op:   OpCreate,
		Spec: room.AgentSpec{Room: &rm.ID, Name: "marina", Model: "m"},
	})
	if res.Error == "" {
		t.Fatal("barn created an agent for a room it had never heard of")
	}
	if res.Status != 404 || !strings.Contains(res.Error, rm.ID) {
		t.Errorf("refusal = %d %q; it should be a 404 naming the room", res.Status, res.Error)
	}

	// Carrying the room is enough.
	res = barn.agentWrite(t, AgentWrite{
		Op:   OpCreate,
		Spec: room.AgentSpec{Room: &rm.ID, Name: "marina", Model: "m"},
		Room: &rm,
	})
	if res.Error != "" {
		t.Fatalf("creating an agent with the room carried: %s", res.Error)
	}
	if res.Agent == nil || res.Agent.Room != rm.ID {
		t.Fatalf("created agent = %+v", res.Agent)
	}
	got, err := barn.svc.Room(ctx, rm.ID)
	if err != nil {
		t.Fatalf("barn did not learn the carried room: %v", err)
	}
	if got.Name != "brand-new" {
		t.Errorf("carried room = %+v", got)
	}
}

// Without the room, the home node must refuse clearly rather than vaguely.
func TestAgentCreateForAnUnknownRoomSaysWhichRoom(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Connected {
				return true
			}
		}
		return false
	})

	_, err := studio.mgr.WriteAgentAt(ctx, barn.nodeID(), AgentWrite{
		Op:   OpCreate,
		Spec: room.AgentSpec{Room: strp("no-such-room"), Name: "marina", Model: "m"},
	})
	if err == nil {
		t.Fatal("an agent was created for a room that does not exist")
	}
	var remote *RemoteError
	if !errors.As(err, &remote) {
		t.Fatalf("err = %v, want a RemoteError from the home node", err)
	}
	if remote.Status != 404 {
		t.Errorf("status = %d, want 404", remote.Status)
	}
	if !strings.Contains(remote.Message, "no-such-room") {
		t.Errorf("message = %q; it should name the room that was not found", remote.Message)
	}
}

// Nodes are machines updated by hand, so one will often be a build behind.
// The symptoms are otherwise baffling — a peer refusing records for reasons
// that make no sense from the other end — so the mismatch is published.
func TestPeerSchemaMismatchIsReported(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio := newNode(t, "studio")

	// A peer claiming a schema from the future.
	ahead := chat.Node{
		ID: "node2", Name: "barn", Addr: "barn:18080",
		Schema: store.SchemaVersion() + 5, Version: "deadbeef",
		Models: []string{}, LastSeen: time.Now(),
		Updated: hlc.Stamp{Wall: time.Now().UnixMilli(), Node: "node2"},
	}
	if _, err := studio.svc.ApplyNode(ctx, ahead, "node2"); err != nil {
		t.Fatal(err)
	}

	// The mismatch is recorded where a client can see it.
	nodes, err := studio.svc.Store().Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, n := range nodes {
		if n.ID == "node2" {
			found = true
			if n.Schema != store.SchemaVersion()+5 {
				t.Errorf("peer schema = %d, want it preserved", n.Schema)
			}
			if n.Version != "deadbeef" {
				t.Errorf("peer version = %q, want it preserved", n.Version)
			}
		}
	}
	if !found {
		t.Fatal("the peer's record was not stored")
	}

	// Our own record carries ours, so the two can be compared at all.
	self := studio.svc.SelfNode(ctx, "studio:18080", nil, nil)
	if self.Schema != store.SchemaVersion() {
		t.Errorf("our schema = %d, want %d", self.Schema, store.SchemaVersion())
	}
	if self.Version == "" {
		t.Error("our record carries no version")
	}
}

// A peer too old to report a schema at all is the widest skew there is, and
// must be flagged rather than treated as "unknown, say nothing".
func TestPeerWithNoSchemaCountsAsSkewed(t *testing.T) {
	ctx := context.Background()
	studio := newNode(t, "studio")

	old := chat.Node{
		ID: "node2", Name: "barn", Addr: "barn:18080",
		Models: []string{}, LastSeen: time.Now(),
		Updated: hlc.Stamp{Wall: time.Now().UnixMilli(), Node: "node2"},
		// Schema and Version deliberately absent.
	}
	if _, err := studio.svc.ApplyNode(ctx, old, "node2"); err != nil {
		t.Fatal(err)
	}

	nodes, err := studio.svc.Store().Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		if n.ID != "node2" {
			continue
		}
		if n.Schema != 0 {
			t.Errorf("peer schema = %d, want 0 preserved so a client can spot it", n.Schema)
		}
		if n.Schema == store.SchemaVersion() {
			t.Error("a node reporting no schema should not look current")
		}
		return
	}
	t.Fatal("the peer's record was not stored")
}

// --- secured clusters -------------------------------------------------------

// The whole feature, end to end: two nodes deriving their certificates from the
// same cluster key federate normally, over TLS.
func TestSecuredClusterFederates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	studio := newSecureNode(t, "studio", auth)
	barn := newSecureNode(t, "barn", auth)

	// The test servers are https, so the addresses prove the link is not
	// quietly falling back to the clear.
	for _, n := range []*node{studio, barn} {
		if !strings.HasPrefix(n.server.URL, "https://") {
			t.Fatalf("%s is not serving TLS: %s", n.name, n.server.URL)
		}
	}

	rm, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	studio.start(ctx, barn)
	barn.start(ctx)

	eventually(t, "the secured link to come up", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Node == barn.nodeID() && st.Connected {
				return true
			}
		}
		return false
	})
	eventually(t, "barn to learn the room over TLS", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	studio.post(rm.ID, "george", "over tls")
	eventually(t, "barn to receive it", func() bool {
		return slices.Contains(barn.texts(rm.ID), "over tls")
	})
	barn.post(rm.ID, "marina", "and back")
	eventually(t, "studio to receive the reply", func() bool {
		return slices.Contains(studio.texts(rm.ID), "and back")
	})
}

// A node with a different cluster key must not be able to link — and crucially
// must never receive our key, which is what plaintext bearer auth could not
// promise.
func TestNodeWithADifferentKeyCannotJoinASecuredCluster(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ours, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := DeriveAuthority("a-completely-different-key")
	if err != nil {
		t.Fatal(err)
	}

	studio := newSecureNode(t, "studio", ours)
	rm, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	studio.post(rm.ID, "george", "members only")

	outsider := newSecureNode(t, "outsider", theirs)
	outsider.mgr.Start(ctx, []string{studio.server.URL})
	t.Cleanup(outsider.mgr.Stop)

	// Long enough that a working link would certainly have formed.
	time.Sleep(900 * time.Millisecond)

	if _, err := outsider.svc.Room(ctx, rm.ID); err == nil {
		t.Error("an outsider learned a room from a secured cluster")
	}
	for _, st := range outsider.mgr.Status() {
		if st.Connected {
			t.Errorf("outsider reports a connected link: %+v", st)
		}
	}
	// And the failure should name the likely cause rather than leave an
	// operator reading about certificate chains.
	var said bool
	for _, st := range outsider.mgr.Status() {
		if strings.Contains(st.LastError, "cluster-key") ||
			strings.Contains(st.LastError, "certificate") {
			said = true
		}
	}
	if !said {
		t.Errorf("link errors do not point at the key or the certificate: %+v", outsider.mgr.Status())
	}
}

// Belt and braces: even holding the cluster key, a caller with no certificate
// is refused by a secured node.
func TestSecuredHandlerRefusesAPlainCaller(t *testing.T) {
	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	n := newSecureNode(t, "studio", auth)

	// A client that trusts the server but presents nothing of its own, with
	// the correct bearer token.
	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true,
		},
	}}
	req, err := http.NewRequest(http.MethodPost, n.server.URL+"/peer/hello", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := client.Do(req)
	if err != nil {
		// Refused at the handshake, which is the strongest outcome.
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status %d, want 403 for a caller with no certificate", resp.StatusCode)
	}
}

// The identity a peer claims in its greeting must match the one its
// certificate proves, or the TLS identity and the application identity would be
// two unrelated assertions.
func TestSecuredLinkRejectsAMismatchedGreeting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	studio := newSecureNode(t, "studio", auth)
	barn := newSecureNode(t, "barn", auth)

	// barn answers greetings claiming to be somebody else entirely, while
	// still presenting its own valid certificate.
	liar := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/peer/hello" {
			http.Error(w, "not here", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Hello{
			Node: chat.Node{ID: "a-node-i-am-not", Name: "impostor"},
		})
	}))
	cfg, err := auth.ServerConfig(barn.nodeID())
	if err != nil {
		t.Fatal(err)
	}
	liar.TLS = cfg
	liar.StartTLS()
	defer liar.Close()

	studio.mgr.Start(ctx, []string{liar.URL})
	t.Cleanup(studio.mgr.Stop)

	eventually(t, "studio to refuse the mismatched greeting", func() bool {
		for _, st := range studio.mgr.Status() {
			if strings.Contains(st.LastError, "claims to be") {
				return true
			}
		}
		return false
	})
	for _, st := range studio.mgr.Status() {
		if st.Connected {
			t.Errorf("studio linked to a peer that misreported its identity: %+v", st)
		}
	}
}

// A secured node still records which peer a request came from, taken from the
// certificate rather than the header — so a peer cannot be made to echo
// changes back by lying about who it is.
func TestSecuredPeerIDComesFromTheCertificate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	studio := newSecureNode(t, "studio", auth)
	barn := newSecureNode(t, "barn", auth)
	rm, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}

	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "the cluster to form", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	// barn sends a write while claiming, in the header, to be studio. The
	// certificate says otherwise and the certificate wins.
	body, err := json.Marshal([]Envelope{{
		Kind: KindRoom,
		Room: &chat.Room{
			ID: rm.ID, Name: "renamed-by-barn", State: chat.RoomOpen,
			CreatedBy: barn.nodeID(), CreatedAt: time.Now(),
			Updated: hlc.Stamp{Wall: time.Now().Add(time.Hour).UnixMilli(), Node: barn.nodeID()},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, studio.server.URL+"/peer/push", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set(HeaderNode, studio.nodeID()) // the lie
	resp, err := barn.mgr.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("push status %d", resp.StatusCode)
	}

	// The write still applied — the header is not an authorisation check — but
	// studio attributed it to barn, so it will not echo it back to barn.
	eventually(t, "the rename to apply", func() bool {
		got, err := studio.svc.Room(ctx, rm.ID)
		return err == nil && got.Name == "renamed-by-barn"
	})
}

// A secured node can still reach a peer that has not been upgraded yet, which
// is the rolling-upgrade path — but the link is the one place in the cluster
// still sending the key in the clear, so it must be visible rather than
// silently working.
func TestSecuredNodeReportsAnUnencryptedLink(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	secure := newSecureNode(t, "upgraded", auth)
	plain := newNode(t, "not-yet") // http, as a node still running without TLS

	rm, err := plain.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	// The plaintext peer's address names its scheme, which is how a mixed
	// cluster is expressed while one machine is behind.
	secure.mgr.Start(ctx, []string{plain.server.URL})
	t.Cleanup(secure.mgr.Stop)

	eventually(t, "the mixed link to come up", func() bool {
		for _, st := range secure.mgr.Status() {
			if st.Connected {
				return true
			}
		}
		return false
	})
	// It works...
	eventually(t, "the room to replicate over the mixed link", func() bool {
		_, err := secure.svc.Room(ctx, rm.ID)
		return err == nil
	})
	// ...and says it is not secured, so the gap is visible in the cluster view
	// and not only in a log line that scrolled past.
	for _, st := range secure.mgr.Status() {
		if st.Connected && st.Secured {
			t.Errorf("a plaintext link reports itself secured: %+v", st)
		}
	}
}

// And a link inside a properly secured cluster reports itself as such.
func TestSecuredLinkReportsItself(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth, err := DeriveAuthority(key)
	if err != nil {
		t.Fatal(err)
	}
	studio := newSecureNode(t, "studio", auth)
	barn := newSecureNode(t, "barn", auth)
	studio.start(ctx, barn)

	eventually(t, "the link to report itself secured", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Connected && st.Secured {
				return true
			}
		}
		return false
	})
}

// A message published in the moment between catch-up finishing and the push
// subscription starting used to reach the peer only if the peer dialled back,
// or at the next session — which the reconnect backoff can put half a minute
// away. The subscription is now opened before catch-up, so there is no moment
// for it to fall into.
//
// Only one node dials here, so there is no second path to cover the gap: if
// the push misses a message, barn never learns it.
func TestNothingIsLostBetweenCatchUpAndPushing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}

	// barn must not dial studio, so that push is the only route. Pointing it
	// at nothing is not enough — it learns studio's address from the greeting
	// — so its own manager is never started.
	studio.start(ctx, barn)

	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})

	// Post repeatedly: the window this closes is small, so a single message
	// would rarely land in it even when the bug is present.
	for i := range 20 {
		text := fmt.Sprintf("message %d", i)
		studio.post(rm.ID, "george", text)
		eventually(t, "barn to receive "+text, func() bool {
			return slices.Contains(barn.texts(rm.ID), text)
		})
	}
}

// A message learned from one peer must not be forwarded to the node that wrote
// it. The author is the sole writer of its own stream and refuses every entry
// of it from anyone else, so the forward is not merely redundant — it is a
// warning in the author's log for every message it ever posted, each time the
// mesh relays one. Skipping what came *from* a peer is not enough: in a
// three-node mesh, bravo's message reaches charlie via alpha, so From names
// alpha and the old rule let it through to bravo.
//
// Each live path from charlie to bravo is tried on its own, with the links
// arranged so it is the only one: the event stream bravo pulls from charlie,
// and the push charlie makes to bravo. One path at a time is what makes the
// negative assertion exact. A marker posted on charlie after the relayed
// message travels the same path in order, so once bravo holds the marker, the
// forbidden forward — had there been one — had already arrived and been
// refused.
func TestARelayedMessageIsNotForwardedToItsAuthor(t *testing.T) {
	const refusal = "refusing a message attributed to this node"

	// link arranges the cluster: bravo is the author, alpha the relay, charlie
	// the node under test. Only the managers it starts dial anyone, and a
	// manager that is never started learns nothing from gossip either, so the
	// links are exactly the ones named here.
	run := func(t *testing.T, link func(ctx context.Context, alpha, bravo, charlie *node)) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		alpha, bravo, charlie := newNode(t, "alpha"), newNode(t, "bravo"), newNode(t, "charlie")
		rm, err := bravo.svc.CreateRoom(ctx, "lounge", "")
		if err != nil {
			t.Fatal(err)
		}
		link(ctx, alpha, bravo, charlie)

		for _, n := range []*node{alpha, charlie} {
			eventually(t, n.name+" to learn the room", func() bool {
				_, err := n.svc.Room(ctx, rm.ID)
				return err == nil
			})
		}
		// A message either way proves the live path is up before the test
		// relies on it.
		bravo.post(rm.ID, "marina", "hello from bravo")
		eventually(t, "charlie to hear bravo", func() bool {
			return slices.Contains(charlie.texts(rm.ID), "hello from bravo")
		})

		// Charlie learns a message of bravo's from alpha. This is exactly what
		// alpha's push would do on arrival; the wire is skipped because a
		// message bravo had really posted would already have reached charlie
		// over its live link to bravo, leaving alpha nothing new to relay —
		// the relay only wins that race under load, which is what made this
		// a warning in a real cluster's log and not a test failure. Whether
		// bravo holds the message is immaterial to what charlie does with it.
		relayed := chat.Message{
			Node: bravo.nodeID(), Seq: 50, Room: rm.ID,
			Stamp: hlc.Stamp{Wall: time.Now().UnixMilli(), Node: bravo.nodeID()},
			Kind:  chat.KindChat, Author: "marina", AuthorKind: chat.AuthorHuman,
			Text: "relayed through alpha", Mentions: []string{},
		}
		if ok, err := charlie.svc.ApplyRemote(ctx, relayed, alpha.nodeID()); err != nil || !ok {
			t.Fatalf("charlie applying the relayed message: ok=%v err=%v", ok, err)
		}

		charlie.post(rm.ID, "george", "marker")
		eventually(t, "bravo to receive charlie's marker", func() bool {
			return slices.Contains(bravo.texts(rm.ID), "marker")
		})

		if logged := bravo.warnings.String(); strings.Contains(logged, refusal) {
			t.Errorf("bravo was handed its own message back:\n%s", logged)
		}
		// The relayed message is bravo's to write; charlie holding a copy
		// bravo never wrote is the test's doing, not a leak.
		if slices.Contains(bravo.texts(rm.ID), "relayed through alpha") {
			t.Error("bravo stored a message attributed to it that it never wrote")
		}
	}

	t.Run("pull", func(t *testing.T) {
		// bravo dials both, so the only path from charlie to bravo is the
		// event stream bravo pulls from charlie: Handler.handleEvents.
		run(t, func(ctx context.Context, alpha, bravo, charlie *node) {
			bravo.start(ctx, alpha, charlie)
		})
	})
	t.Run("push", func(t *testing.T) {
		// alpha and charlie dial bravo, which never dials, so the only path
		// from charlie to bravo is charlie's push: Link.collect.
		run(t, func(ctx context.Context, alpha, bravo, charlie *node) {
			alpha.start(ctx, bravo)
			charlie.start(ctx, bravo)
		})
	})
}

// A template saved on one node is usable from every other, survives a
// catch-up, and stays deleted once deleted. Unlike an agent it has no home,
// so either node may edit it and the later edit wins everywhere.
func TestTemplatesReplicateAndSettle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	// Saved before the link is up, so it must travel by catch-up rather than
	// by the live stream.
	persona := "A grumpy lighthouse keeper."
	tpl, err := studio.svc.CreateTemplate(ctx, room.TemplateSpec{
		Name: "marina", Model: "qwen3.5:4b", Persona: &persona,
	})
	if err != nil {
		t.Fatal(err)
	}
	studio.start(ctx, barn)
	barn.start(ctx, studio)

	eventually(t, "barn to learn the template", func() bool {
		got, err := barn.svc.Template(ctx, tpl.ID)
		return err == nil && got.Persona == persona
	})

	// barn builds an agent of its own from studio's description.
	a, err := barn.svc.CreateAgent(ctx, room.AgentSpec{Room: &rm.ID, Template: tpl.ID})
	if err != nil {
		t.Fatal(err)
	}
	if a.Home != barn.nodeID() || a.Name != "marina" || a.Persona != persona {
		t.Errorf("agent from a replicated template = %+v", a)
	}

	// barn edits the template; studio, which wrote it, takes the edit.
	if _, err := barn.svc.UpdateTemplate(ctx, tpl.ID, room.TemplateSpec{Model: "gemma4:latest"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to take barn's edit", func() bool {
		got, err := studio.svc.Template(ctx, tpl.ID)
		return err == nil && got.Model == "gemma4:latest"
	})

	// Deleted on one node, gone on both, and a fresh catch-up in each
	// direction does not bring it back.
	if err := studio.svc.DeleteTemplate(ctx, tpl.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "barn to see the deletion", func() bool {
		_, err := barn.svc.Template(ctx, tpl.ID)
		return errors.Is(err, room.ErrTemplateDeleted)
	})
	studio.sever()
	barn.sever()
	time.Sleep(150 * time.Millisecond)
	studio.heal()
	barn.heal()
	time.Sleep(900 * time.Millisecond)
	for _, n := range []*node{studio, barn} {
		if _, err := n.svc.Template(ctx, tpl.ID); !errors.Is(err, room.ErrTemplateDeleted) {
			t.Errorf("%s resurrected a deleted template: err = %v", n.name, err)
		}
	}
}

// Moving an agent into a room that has not yet replicated to its home node is
// the same race as creating one there, and is covered the same way: the room
// record travels with the write. Unlinked nodes again, so replication cannot
// supply the room behind the test's back.
func TestAgentMoveCarriesTheRoomToItsHomeNode(t *testing.T) {
	ctx := context.Background()
	studio, barn := newNode(t, "studio"), newNode(t, "barn")

	lounge, err := barn.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	agent, err := barn.svc.CreateAgent(ctx, room.AgentSpec{Room: &lounge.ID, Name: "marina", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	study, err := studio.svc.CreateRoom(ctx, "study", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := barn.svc.Room(ctx, study.ID); err == nil {
		t.Fatal("barn already knows the room; the test would prove nothing")
	}

	res := barn.agentWrite(t, AgentWrite{
		Op: OpUpdate, ID: agent.ID, Spec: room.AgentSpec{Room: &study.ID},
	})
	if res.Error == "" {
		t.Fatal("barn moved an agent into a room it had never heard of")
	}
	if res.Status != 404 || !strings.Contains(res.Error, study.ID) {
		t.Errorf("refusal = %d %q; it should be a 404 naming the room", res.Status, res.Error)
	}

	res = barn.agentWrite(t, AgentWrite{
		Op: OpUpdate, ID: agent.ID, Spec: room.AgentSpec{Room: &study.ID}, Room: &study,
	})
	if res.Error != "" {
		t.Fatalf("moving an agent with the room carried: %s", res.Error)
	}
	if res.Agent == nil || res.Agent.Room != study.ID {
		t.Fatalf("moved agent = %+v", res.Agent)
	}
	got, err := barn.svc.Agent(ctx, agent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Room != study.ID {
		t.Errorf("barn's record is in %q, want %q", got.Room, study.ID)
	}
	if _, err := barn.svc.Room(ctx, study.ID); err != nil {
		t.Errorf("barn did not learn the carried room: %v", err)
	}
}

// Loading a model on another machine is carried to it, like an agent write,
// and what it now holds comes back in the answer and then by replication.
func TestModelWritesProxyToTheNodeWithTheModel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	hostModels(barn, "qwen3.5:4b", "llama3.3:70b")

	// Nothing is linked yet: the failure is a missing route, not a hang.
	if _, err := studio.mgr.WriteModelAt(ctx, barn.nodeID(), ModelWrite{Op: OpLoad, Model: "qwen3.5:4b"}); !errors.Is(err, ErrNoRoute) {
		t.Errorf("before linking: err = %v, want ErrNoRoute", err)
	}

	studio.start(ctx, barn)
	barn.start(ctx, studio)
	// Wait for studio's own link to barn, not for barn's record to arrive.
	// The record can come first, from barn's greeting on the link *it* dialled,
	// while the route a proxied write needs is claimed only when studio's
	// outbound link finishes its own greeting. Connected is set after that
	// claim, so it is the readiness that matters here.
	eventually(t, "studio to link to barn", func() bool {
		for _, st := range studio.mgr.Status() {
			if st.Node == barn.nodeID() && st.Connected {
				return true
			}
		}
		return false
	})
	eventually(t, "studio to learn barn's models", func() bool {
		return len(studio.modelsFor(barn.nodeID())) == 2
	})

	got, err := studio.mgr.WriteModelAt(ctx, barn.nodeID(), ModelWrite{Op: OpLoad, Model: "qwen3.5:4b"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != barn.nodeID() || !slices.Equal(got.Loaded, []string{"qwen3.5:4b"}) {
		t.Errorf("answer = %+v, want barn's record with the model in memory", got)
	}
	if got.Self {
		t.Error("barn's record came back flagged as our own")
	}
	eventually(t, "the loaded model to replicate to studio", func() bool {
		return slices.Equal(studio.nodeFor(barn.nodeID()).Loaded, []string{"qwen3.5:4b"})
	})

	// A model barn does not have is refused with the status a client expects.
	var remote *RemoteError
	_, err = studio.mgr.WriteModelAt(ctx, barn.nodeID(), ModelWrite{Op: OpLoad, Model: "nope"})
	if !errors.As(err, &remote) || remote.Status != http.StatusNotFound {
		t.Errorf("unknown model: err = %v, want a remote 404", err)
	}

	// studio hosts no models at all, and says so.
	_, err = barn.mgr.WriteModelAt(ctx, studio.nodeID(), ModelWrite{Op: OpLoad, Model: "qwen3.5:4b"})
	if !errors.As(err, &remote) || remote.Status != http.StatusConflict {
		t.Errorf("node without Ollama: err = %v, want a remote 409", err)
	}

	got, err = studio.mgr.WriteModelAt(ctx, barn.nodeID(), ModelWrite{Op: OpUnload, Model: "qwen3.5:4b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Loaded) != 0 {
		t.Errorf("after unload barn holds %v", got.Loaded)
	}
	eventually(t, "the unload to replicate to studio", func() bool {
		return len(studio.nodeFor(barn.nodeID()).Loaded) == 0
	})
}

// A room deleted on one node disappears on every other, taking the agents each
// of them runs in it, and stays gone through a fresh catch-up. The barn is cut
// off while the deletion happens, so it learns of it the hard way — from the
// greeting and the sync batch, not the live stream — which is the path that
// would resurrect the room if tombstones were left out of it.
func TestRoomDeletionReplicatesAndRetiresRemoteAgents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})
	created, err := barn.svc.CreateAgent(ctx, room.AgentSpec{Room: &rm.ID, Name: "marina", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to learn of barn's agent", func() bool {
		_, err := studio.svc.Agent(ctx, created.ID)
		return err == nil
	})

	barn.sever()
	time.Sleep(100 * time.Millisecond)
	if err := studio.svc.DeleteRoom(ctx, rm.ID); err != nil {
		t.Fatal(err)
	}
	// Studio cannot write barn's agent and does not try: it is still live
	// from where studio stands until barn retires it.
	if _, err := studio.svc.Agent(ctx, created.ID); err != nil {
		t.Fatalf("studio wrote another node's agent: %v", err)
	}
	barn.heal()

	eventually(t, "barn to see the room deleted", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return errors.Is(err, room.ErrRoomDeleted)
	})
	eventually(t, "barn to retire its agent in the room", func() bool {
		_, err := barn.svc.Agent(ctx, created.ID)
		return errors.Is(err, room.ErrAgentDeleted)
	})
	eventually(t, "studio to learn the agent is gone", func() bool {
		_, err := studio.svc.Agent(ctx, created.ID)
		return errors.Is(err, room.ErrAgentDeleted)
	})

	// Force a fresh catch-up in both directions and confirm it stays gone.
	studio.sever()
	barn.sever()
	time.Sleep(150 * time.Millisecond)
	studio.heal()
	barn.heal()
	time.Sleep(900 * time.Millisecond)

	for _, n := range []*node{studio, barn} {
		if _, err := n.svc.Room(ctx, rm.ID); !errors.Is(err, room.ErrRoomDeleted) {
			t.Errorf("%s resurrected a deleted room: err = %v", n.name, err)
		}
		rooms, err := n.svc.Rooms(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rooms {
			if r.ID == rm.ID {
				t.Errorf("%s lists the deleted room: %+v", n.name, r)
			}
		}
		if _, err := n.svc.Agent(ctx, created.ID); !errors.Is(err, room.ErrAgentDeleted) {
			t.Errorf("%s resurrected the room's agent: err = %v", n.name, err)
		}
	}
}

// Recreating a deleted room on one node brings it back on all of them: the
// recreation is a newer record for the same id and wins over the tombstone.
// It comes back empty everywhere — the deletion destroyed the transcript on
// every node — and the first new message is the whole of its history.
func TestRecreatedRoomReplicatesOverItsTombstone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})
	studio.post(rm.ID, "alice", "first life")
	barn.post(rm.ID, "bob", "same life")
	eventually(t, "both to hold both messages", func() bool {
		return len(studio.texts(rm.ID)) == 2 && len(barn.texts(rm.ID)) == 2
	})
	if err := studio.svc.DeleteRoom(ctx, rm.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "barn to see the room deleted", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return errors.Is(err, room.ErrRoomDeleted)
	})

	again, err := barn.svc.CreateRoom(ctx, "lounge", "second life")
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != rm.ID {
		t.Fatalf("recreated id %q, want %q", again.ID, rm.ID)
	}
	if again.Purged.IsZero() {
		t.Error("the recreated room carries no purge boundary, so a node that missed the deletion would keep the old transcript")
	}
	eventually(t, "studio to see the room back", func() bool {
		got, err := studio.svc.Room(ctx, rm.ID)
		return err == nil && got.State == chat.RoomOpen && got.Topic == "second life"
	})
	barn.post(rm.ID, "bob", "fresh start")
	eventually(t, "both to hold only the new message", func() bool {
		return slices.Equal(studio.texts(rm.ID), []string{"fresh start"}) &&
			slices.Equal(barn.texts(rm.ID), []string{"fresh start"})
	})
}

// A node that was cut off for a deletion still holds the transcript in full,
// and may even have added to it. When it reconnects — to a room that has since
// been recreated, so it never sees the tombstone at all — it erases what it
// holds, and what it offers the others arrives emptied. The streams stay
// gapless throughout: every row is still there, just with nothing in it.
func TestADeletedTranscriptStaysDeletedOnANodeThatMissedIt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	studio.start(ctx, barn)
	barn.start(ctx, studio)
	eventually(t, "barn to learn the room", func() bool {
		_, err := barn.svc.Room(ctx, rm.ID)
		return err == nil
	})
	studio.post(rm.ID, "alice", "before")
	barn.post(rm.ID, "bob", "also before")
	eventually(t, "both to hold both messages", func() bool {
		return len(studio.texts(rm.ID)) == 2 && len(barn.texts(rm.ID)) == 2
	})

	barn.sever()
	time.Sleep(100 * time.Millisecond)
	// Studio never hears this before the deletion; it is stamped before it
	// all the same, so it belongs to the destroyed transcript.
	barn.post(rm.ID, "bob", "into the void")
	time.Sleep(5 * time.Millisecond) // a later millisecond, so the ordering is not left to a tie-break
	if err := studio.svc.DeleteRoom(ctx, rm.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := studio.svc.CreateRoom(ctx, "lounge", "second life"); err != nil {
		t.Fatal(err)
	}
	studio.post(rm.ID, "alice", "fresh")
	barn.heal()

	eventually(t, "barn to see the recreated room with only the new message", func() bool {
		got, err := barn.svc.Room(ctx, rm.ID)
		return err == nil && got.Topic == "second life" && slices.Equal(barn.texts(rm.ID), []string{"fresh"})
	})
	eventually(t, "studio to hold only the new message once barn has caught it up", func() bool {
		streams, _ := studio.svc.Store().Streams(ctx)
		return streams[barn.nodeID()].Contiguous == 2 && slices.Equal(studio.texts(rm.ID), []string{"fresh"})
	})

	// Barn's two rows reached studio — the stream is complete — but emptied,
	// the one studio had already purged and the one it only heard of now.
	for _, n := range []*node{studio, barn} {
		rows, err := n.svc.Store().Range(ctx, barn.nodeID(), 0, 0)
		if err != nil || len(rows) != 2 {
			t.Fatalf("%s holds %d of barn's rows (%v), want 2", n.name, len(rows), err)
		}
		for _, m := range rows {
			if m.Kind != chat.KindPurged || m.Text != "" || m.Author != "" {
				t.Errorf("%s still holds barn's row %d in full: %+v", n.name, m.Seq, m)
			}
		}
		got, err := n.svc.RoomRecord(ctx, rm.ID)
		if err != nil || got.Purged.IsZero() {
			t.Errorf("%s's room record = %+v, %v; want the purge boundary on it", n.name, got, err)
		}
	}
}

// A saved system prompt is replicated like a template: usable from every
// node, editable from any, last edit wins, and a deletion stays deleted.
func TestPromptsReplicateAndSettle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	studio, barn := newNode(t, "studio"), newNode(t, "barn")
	rm, _ := studio.svc.CreateRoom(ctx, "lounge", "")
	// Saved before the link is up, so it travels by catch-up.
	text := "You are {{name}}, terse."
	p, err := studio.svc.CreatePrompt(ctx, room.PromptSpec{Name: "terse", Text: &text})
	if err != nil {
		t.Fatal(err)
	}
	studio.start(ctx, barn)
	barn.start(ctx, studio)

	eventually(t, "barn to learn the prompt", func() bool {
		got, err := barn.svc.Prompt(ctx, p.ID)
		return err == nil && got.Text == text
	})

	// barn points an agent of its own at studio's prompt, and reads it.
	a, err := barn.svc.CreateAgent(ctx, room.AgentSpec{Room: &rm.ID, Name: "marina", Model: "m", Prompt: &p.ID})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := barn.svc.PromptText(ctx, a.Prompt); err != nil || got != text {
		t.Errorf("PromptText on barn = %q, %v", got, err)
	}
	// The reference replicates with the agent record.
	eventually(t, "studio to see barn's agent with its prompt", func() bool {
		got, err := studio.svc.Agent(ctx, a.ID)
		return err == nil && got.Prompt == p.ID
	})

	// barn edits the prompt; studio, which wrote it, takes the edit.
	changed := "Changed on barn."
	if _, err := barn.svc.UpdatePrompt(ctx, p.ID, room.PromptSpec{Text: &changed}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to take barn's edit", func() bool {
		got, err := studio.svc.Prompt(ctx, p.ID)
		return err == nil && got.Text == changed
	})

	if err := studio.svc.DeletePrompt(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "barn to see the deletion", func() bool {
		_, err := barn.svc.Prompt(ctx, p.ID)
		return errors.Is(err, room.ErrPromptDeleted)
	})
	studio.sever()
	barn.sever()
	time.Sleep(150 * time.Millisecond)
	studio.heal()
	barn.heal()
	time.Sleep(900 * time.Millisecond)
	for _, n := range []*node{studio, barn} {
		if _, err := n.svc.Prompt(ctx, p.ID); !errors.Is(err, room.ErrPromptDeleted) {
			t.Errorf("%s resurrected a deleted prompt: err = %v", n.name, err)
		}
	}
}

// A prompt saved a moment ago on the node taking the request may not have
// replicated to the agent's home node yet, the same race a new room is in,
// and is covered the same way: the record travels with the write. Unlinked
// nodes, so replication cannot supply it behind the test's back.
func TestAgentCreateCarriesThePromptToItsHomeNode(t *testing.T) {
	ctx := context.Background()
	studio, barn := newNode(t, "studio"), newNode(t, "barn")

	rm, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	text := "You are {{name}}."
	p, err := studio.svc.CreatePrompt(ctx, room.PromptSpec{Name: "terse", Text: &text})
	if err != nil {
		t.Fatal(err)
	}

	// Without the prompt, barn cannot honour the reference and says so.
	res := barn.agentWrite(t, AgentWrite{
		Op:   OpCreate,
		Spec: room.AgentSpec{Room: &rm.ID, Name: "marina", Model: "m", Prompt: &p.ID},
		Room: &rm,
	})
	if res.Error == "" {
		t.Fatal("barn accepted a prompt it had never heard of")
	}
	if res.Status != 404 || !strings.Contains(res.Error, "prompt") {
		t.Errorf("refusal = %d %q; it should be a 404 about the prompt", res.Status, res.Error)
	}

	// Carrying the prompt is enough, and barn keeps it.
	res = barn.agentWrite(t, AgentWrite{
		Op:     OpCreate,
		Spec:   room.AgentSpec{Room: &rm.ID, Name: "marina", Model: "m", Prompt: &p.ID},
		Room:   &rm,
		Prompt: &p,
	})
	if res.Error != "" {
		t.Fatalf("creating an agent with the prompt carried: %s", res.Error)
	}
	if res.Agent == nil || res.Agent.Prompt != p.ID {
		t.Fatalf("created agent = %+v", res.Agent)
	}
	if got, err := barn.svc.PromptText(ctx, p.ID); err != nil || got != text {
		t.Errorf("barn's copy of the prompt = %q, %v", got, err)
	}
}

func strp(s string) *string { return &s }

// An agent is configured apart from any room and seated in one later, and
// both halves of that go through the proxied write like every other edit:
// a create naming no room, and an update naming "" to take it out again.
// The home node does the work; the node that took the request carries no
// room, because there is none to carry.
func TestProxiedAgentWriteMayNameNoRoom(t *testing.T) {
	ctx := context.Background()
	studio, barn := newNode(t, "studio"), newNode(t, "barn")

	res := barn.agentWrite(t, AgentWrite{
		Op: OpCreate, Spec: room.AgentSpec{Name: "marina", Model: "m"},
	})
	if res.Error != "" {
		t.Fatalf("creating an agent in no room: %s", res.Error)
	}
	if res.Agent == nil || res.Agent.Room != "" || !res.Agent.Enabled {
		t.Fatalf("created = %+v; want an enabled agent in no room", res.Agent)
	}

	// Seating it carries the room, as a move does.
	lounge, err := studio.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	res = barn.agentWrite(t, AgentWrite{
		Op: OpUpdate, ID: res.Agent.ID, Spec: room.AgentSpec{Room: &lounge.ID}, Room: &lounge,
	})
	if res.Error != "" || res.Agent == nil || res.Agent.Room != lounge.ID {
		t.Fatalf("seating the agent: err %q, agent %+v", res.Error, res.Agent)
	}

	// And "" takes it out again, with nothing to carry.
	res = barn.agentWrite(t, AgentWrite{
		Op: OpUpdate, ID: res.Agent.ID, Spec: room.AgentSpec{Room: strp("")},
	})
	if res.Error != "" || res.Agent == nil || res.Agent.Room != "" {
		t.Fatalf("taking the agent out of its room: err %q, agent %+v", res.Error, res.Agent)
	}
	got, err := barn.svc.Agent(ctx, res.Agent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Room != "" || !got.Enabled {
		t.Errorf("barn's record = %+v; want enabled and in no room", got)
	}
}
