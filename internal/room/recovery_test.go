package room

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
	"chatagents/internal/store"
)

func TestClockRecoversAcrossDatabaseReopen(t *testing.T) {
	for _, kind := range []string{"message", "room", "agent", "template", "node", "rollback", "remote"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "replica.db")
			st, err := store.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			id := chat.Identity{NodeID: "node1", Name: "studio"}
			s, err := New(st, id, time.Minute, nil)
			if err != nil {
				t.Fatal(err)
			}
			rm := mustRoom(t, s, ctx, "lounge")
			future := time.Now().Add(time.Minute)
			if kind == "rollback" {
				// A local stamp must survive a wall-clock rollback, so a
				// node's own messages stay ordered across its restarts.
				future = future.Add(3 * time.Minute)
				s.clock = hlc.NewWithClock(id.NodeID, func() time.Time { return future })
			} else {
				if _, err := s.clock.Observe(hlc.Stamp{Wall: future.UnixMilli(), Node: "peer"}); err != nil {
					t.Fatal(err)
				}
			}
			var last hlc.Stamp
			switch kind {
			case "message", "rollback":
				m, err := s.Post(ctx, rm.ID, human("alice"), "before restart")
				if err != nil {
					t.Fatal(err)
				}
				last = m.Stamp
			case "room":
				r, err := s.SetRoomMeta(ctx, rm.ID, "", "updated", "")
				if err != nil {
					t.Fatal(err)
				}
				last = r.Updated
			case "agent":
				a, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Name: "bot", Model: "test"})
				if err != nil {
					t.Fatal(err)
				}
				last = a.Updated
			case "template":
				a, err := s.CreateTemplate(ctx, TemplateSpec{Name: "saved"})
				if err != nil {
					t.Fatal(err)
				}
				if err := s.DeleteTemplate(ctx, a.ID); err != nil {
					t.Fatal(err)
				}
				a, err = st.Template(ctx, a.ID)
				if err != nil {
					t.Fatal(err)
				}
				last = a.Updated
			case "node":
				if err := s.PublishSelf(ctx, "", nil, nil); err != nil {
					t.Fatal(err)
				}
				last = s.clock.Peek()
			case "remote":
				last = hlc.Stamp{Wall: future.UnixMilli(), Logical: 30, Node: "peer"}
				if _, err := s.ApplyRemote(ctx, chat.Message{Node: "peer", Seq: 1, Room: rm.ID, Stamp: last, Text: "remote history"}, "peer"); err != nil {
					t.Fatal(err)
				}
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			st, err = store.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			s, err = New(st, id, time.Minute, nil)
			if err != nil {
				t.Fatal(err)
			}
			m, err := s.Post(ctx, rm.ID, human("alice"), "after restart")
			if err != nil {
				t.Fatal(err)
			}
			if !last.Before(m.Stamp) {
				t.Fatalf("clock moved backward: %v -> %v", last, m.Stamp)
			}
		})
	}
}

// A node that once ran with its clock set far into the future must not carry
// that mistake across a restart: every stamp it issued would stay in the future
// until real time caught up, and every peer would refuse them all the while.
func TestClockRecoveryDropsAWildLocalPast(t *testing.T) {
	s, ctx := newTest(t)
	rm := mustRoom(t, s, ctx, "lounge")
	wild := time.Now().Add(24 * time.Hour)
	s.clock = hlc.NewWithClock(s.Identity().NodeID, func() time.Time { return wild })
	if _, err := s.Post(ctx, rm.ID, human("alice"), "posted with a wild clock"); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(s.Store(), s.Identity(), s.TTL(), s.log)
	if err != nil {
		t.Fatal(err)
	}
	if restarted.Clock().Now().Wall > time.Now().Add(time.Minute).UnixMilli() {
		t.Fatal("restart reinstated a local stamp from a wildly wrong clock")
	}
}

// A record whose stamp cannot be read is ignored by every reader; startup must
// not be the one place it is fatal, or the node is down until somebody edits
// the database by hand.
func TestClockRecoverySurvivesAnUnreadableStamp(t *testing.T) {
	s, ctx := newTest(t)
	rm := mustRoom(t, s, ctx, "lounge")
	for _, raw := range []string{"0.0.", "garbage"} {
		if _, err := s.Store().DB().ExecContext(ctx, `UPDATE rooms SET updated = ? WHERE room_id = ?`, raw, rm.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := New(s.Store(), s.Identity(), s.TTL(), s.log); err != nil {
			t.Fatalf("updated=%q: %v", raw, err)
		}
	}
}

func TestClockRecoveryRejectsWildRemoteHistory(t *testing.T) {
	s, ctx := newTest(t)
	rm := mustRoom(t, s, ctx, "lounge")
	wild := hlc.Stamp{Wall: time.Now().Add(24 * time.Hour).UnixMilli(), Node: "peer"}
	if _, err := s.ApplyRemote(ctx, chat.Message{Node: "peer", Seq: 1, Room: rm.ID, Stamp: wild, Text: "bad clock"}, "peer"); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(s.Store(), s.Identity(), s.TTL(), s.log)
	if err != nil {
		t.Fatal(err)
	}
	if restarted.Clock().Now().Wall > time.Now().Add(time.Minute).UnixMilli() {
		t.Fatal("restart adopted a rejected remote stamp")
	}
}
