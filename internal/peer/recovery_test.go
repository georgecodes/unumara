package peer

import (
	"context"
	"fmt"
	"testing"
	"time"

	"chatagents/internal/chat"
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
