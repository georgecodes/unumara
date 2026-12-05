package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
	"chatagents/internal/room"
)

func TestOneWayLinkCatchesUpBothDirectionsWithManyTombstones(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := newNode(t, "a"), newNode(t, "b")
	var roomID string
	const messages = syncLimit*2 + 3
	for _, n := range []*node{a, b} {
		// Both nodes seed the same default room, as a normal startup does.
		rm, err := n.svc.CreateRoom(ctx, "lounge", "")
		if err != nil {
			t.Fatal(err)
		}
		roomID = rm.ID
		for i := 0; i < syncLimit; i++ {
			tpl, err := n.svc.CreateTemplate(ctx, room.TemplateSpec{Name: fmt.Sprintf("%s-%d", n.name, i)})
			if err != nil {
				t.Fatal(err)
			}
			if err := n.svc.DeleteTemplate(ctx, tpl.ID); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < messages; i++ {
			n.post(roomID, "alice", fmt.Sprintf("%s history %d", n.name, i))
		}
	}
	// B's manager never starts, so no reverse connection can hide a missing
	// push catch-up. This also exercises the 200-envelope starvation boundary.
	a.start(ctx, b)
	check := func(want int64) {
		t.Helper()
		eventually(t, "both replicas to hold all messages and tombstones", func() bool {
			for _, n := range []*node{a, b} {
				count, _ := n.svc.Store().CountMessages(ctx, roomID)
				templates, _ := n.svc.Store().TemplatesAll(ctx)
				if count != want || len(templates) != 2*syncLimit {
					return false
				}
				for _, tpl := range templates {
					if !tpl.Deleted {
						return false
					}
				}
			}
			return true
		})
	}
	check(2 * messages)

	// Reconnection must cover messages written on either side of a split.
	b.sever()
	eventually(t, "link down", func() bool {
		for _, status := range a.mgr.Status() {
			if status.Connected {
				return false
			}
		}
		return true
	})
	a.post(roomID, "alice", "a during split")
	b.post(roomID, "bob", "b during split")
	b.heal()
	check(2*messages + 2)
	a.post(roomID, "alice", "a live")
	b.post(roomID, "bob", "b live")
	check(2*messages + 4)
}

func TestOneWayLinkRefreshesPresenceInBothDirections(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := newNode(t, "a"), newNode(t, "b")
	const ttl = 600 * time.Millisecond
	var roomID string
	for _, n := range []*node{a, b} {
		svc, err := room.New(n.svc.Store(), n.svc.Identity(), ttl, n.mgr.log)
		if err != nil {
			t.Fatal(err)
		}
		n.svc, n.mgr.svc, n.handler.svc = svc, svc, svc
		rm, err := svc.CreateRoom(ctx, "lounge", "")
		if err != nil {
			t.Fatal(err)
		}
		roomID = rm.ID
		if err := svc.Join(ctx, roomID, room.Author{Name: n.name, Kind: chat.AuthorHuman}); err != nil {
			t.Fatal(err)
		}
	}
	a.start(ctx, b)
	// Keep local browser sessions alive for several TTLs. No membership
	// changes occur, so only the periodic link refresh can keep peers current.
	for end := time.Now().Add(3 * ttl); time.Now().Before(end); {
		for _, n := range []*node{a, b} {
			if err := n.svc.Join(ctx, roomID, room.Author{Name: n.name, Kind: chat.AuthorHuman}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(ttl / 10)
	}
	for _, n := range []*node{a, b} {
		people, err := n.svc.Participants(ctx, roomID)
		if err != nil {
			t.Fatal(err)
		}
		if len(people) != 2 {
			t.Fatalf("%s sees %v after heartbeats", n.name, people)
		}
	}
	// Heartbeats must not keep a vanished participant alive forever.
	eventually(t, "presence to expire when browsers stop refreshing", func() bool {
		pa, _ := a.svc.Participants(ctx, roomID)
		pb, _ := b.svc.Participants(ctx, roomID)
		return len(pa) == 0 && len(pb) == 0
	})
}

// A node restored from an old backup holds fewer of its own messages than its
// peers do. It is the sole author of that stream and refuses every entry of it
// from a peer, so a peer offering the rest back would make every catch-up round
// a refused batch and the link would never come up. Neither side offers a node
// its own stream.
func TestANodeMissingItsOwnHistoryStillLinks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := newNode(t, "a"), newNode(t, "b")
	rm, err := a.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	const kept, total = 20, syncLimit + 50
	for i := 0; i < total; i++ {
		a.post(rm.ID, "alice", fmt.Sprintf("a history %d", i))
	}
	a.start(ctx, b)
	eventually(t, "b to hold a's history", func() bool {
		n, _ := b.svc.Store().CountMessages(ctx, rm.ID)
		return n == total
	})

	// Roll a back to an older copy of itself while b is out of reach.
	b.sever()
	eventually(t, "link down", func() bool {
		for _, status := range a.mgr.Status() {
			if status.Connected {
				return false
			}
		}
		return true
	})
	db := a.svc.Store().DB()
	if _, err := db.ExecContext(ctx, `DELETE FROM messages WHERE node_id = ? AND seq > ?`, a.nodeID(), kept); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE streams SET contiguous = ?, highest = ? WHERE node_id = ?`, kept, kept, a.nodeID()); err != nil {
		t.Fatal(err)
	}
	b.heal()

	eventually(t, "the link to come back up", func() bool {
		for _, status := range a.mgr.Status() {
			if status.Connected {
				return true
			}
		}
		return false
	})
	// Still a working link in the direction that can work.
	b.post(rm.ID, "bob", "from b after the restore")
	eventually(t, "b's message to reach a", func() bool {
		msgs, _ := a.svc.Messages(ctx, rm.ID, hlc.Stamp{}, 0)
		for _, m := range msgs {
			if m.Text == "from b after the restore" {
				return true
			}
		}
		return false
	})
	n, _ := a.svc.Store().CountMessages(ctx, rm.ID)
	if n != kept+1 {
		t.Fatalf("a holds %d messages; its own stream must not be refilled by a peer", n)
	}
}

// An older build does not know to leave its own stream out of a sync request,
// so the answering side leaves it out for it.
func TestSyncNeverOffersACallerItsOwnStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := newNode(t, "a"), newNode(t, "b")
	rm, err := a.svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}
	a.post(rm.ID, "alice", "a's own")
	if _, err := b.svc.CreateRoom(ctx, "lounge", ""); err != nil {
		t.Fatal(err)
	}
	b.post(rm.ID, "bob", "b's own")
	a.start(ctx, b)
	eventually(t, "a to hold b's message", func() bool {
		n, _ := a.svc.Store().CountMessages(ctx, rm.ID)
		return n == 2
	})

	body, _ := json.Marshal(SyncRequest{Have: map[string]int64{}})
	req, err := http.NewRequest(http.MethodPost, a.server.URL+"/peer/sync", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set(HeaderNode, b.nodeID())
	resp, err := a.server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var res SyncResponse
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		t.Fatal(err)
	}
	var offered []string
	for _, env := range res.Envelopes {
		if env.Kind == KindMessage {
			offered = append(offered, env.Message.Node)
		}
	}
	if len(offered) != 1 || offered[0] != a.nodeID() {
		t.Fatalf("a offered b the streams %v; b's own must be left out", offered)
	}
}
