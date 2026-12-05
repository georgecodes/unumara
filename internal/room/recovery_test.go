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
				// A trusted local stamp must survive a rollback larger than
				// the bound used for accepting a peer's clock.
				future = future.Add(time.Hour)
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
