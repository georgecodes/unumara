package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
	"chatagents/internal/room"
	"chatagents/internal/store"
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

func newNode(t *testing.T, name string) *node {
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
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := room.New(st, id, time.Minute, quiet)

	n := &node{t: t, name: name, svc: svc}
	n.reachable.Store(true)
	n.mgr = NewManager(svc, key, "", quiet)

	// The gate sits in front of the peer handler so a test can sever the link
	// while leaving the address intact.
	mux := http.NewServeMux()
	mux.Handle("/peer/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !n.reachable.Load() {
			http.Error(w, "unreachable", http.StatusServiceUnavailable)
			return
		}
		n.handler.ServeHTTP(w, r)
	}))
	n.server = httptest.NewServer(mux)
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
	n.t.Helper()
	nodes, err := n.svc.Store().Nodes(context.Background())
	if err != nil {
		n.t.Fatal(err)
	}
	for _, rec := range nodes {
		if rec.ID == nodeID {
			return rec.Models
		}
	}
	return nil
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
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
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
	barn.mgr.SetModels([]string{"qwen3.5:4b", "llama3.3:70b"})
	studio.start(ctx, barn)
	barn.start(ctx, studio)

	eventually(t, "studio to learn barn's models", func() bool {
		return slices.Equal(studio.modelsFor(barn.nodeID()), []string{"qwen3.5:4b", "llama3.3:70b"})
	})
}

// Pulling a model on one machine must show up in the other's picker without
// waiting for a reconnect, or an operator would configure an agent against a
// stale list.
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
	if err := barn.svc.PublishSelf(ctx, barn.server.URL, []string{"freshly-pulled:7b"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "studio to see the new model", func() bool {
		return slices.Contains(studio.modelsFor(barn.nodeID()), "freshly-pulled:7b")
	})

	// And our own record is not overwritten by a peer's older copy of it.
	if err := studio.svc.PublishSelf(ctx, studio.server.URL, []string{"ours:1b"}); err != nil {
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

func TestNormaliseAddresses(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{"barn:8080", "http://barn:8080", true},
		{"http://barn:8080", "http://barn:8080", true},
		{"//barn:8080", "http://barn:8080", true},
		{"barn", "http://barn:8080", true},
		{"localhost:8081", "http://127.0.0.1:8081", true},
		{"http://localhost:8081", "http://127.0.0.1:8081", true},
		{"https://barn:8443", "https://barn:8443", true},
		// Not somewhere a peer can dial.
		{"0.0.0.0:8080", "", false},
		{"", "", false},
		{"   ", "", false},
		{"://nonsense", "", false},
	} {
		got, ok := normalise(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("normalise(%q) = %q,%v want %q,%v", tc.in, got, ok, tc.want, tc.ok)
		}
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
		Room: rm.ID, Name: "marina", Model: "qwen3.5:4b",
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
		Spec: room.AgentSpec{Room: rm.ID, Name: "ada", Model: "gemma4:latest"},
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
		Spec: room.AgentSpec{Room: rm.ID, Name: "ada", Model: "gemma4:latest"},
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
		Room: rm.ID, Name: "marina", Model: "m",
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
		Room: rm.ID, Name: "marina", Model: "m",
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
		Spec: room.AgentSpec{Room: rm.ID, Name: "marina", Model: "m"},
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
		Spec: room.AgentSpec{Room: rm.ID, Name: "marina", Model: "m"},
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
		Spec: room.AgentSpec{Room: "no-such-room", Name: "marina", Model: "m"},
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
		ID: "node2", Name: "barn", Addr: "barn:8080",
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
	self := studio.svc.SelfNode(ctx, "studio:8080", nil)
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
		ID: "node2", Name: "barn", Addr: "barn:8080",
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
