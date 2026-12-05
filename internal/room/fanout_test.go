package room

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/store"
)

// Subscribers come and go constantly in normal use: a browser tab closes, a
// peer link drops, a lagging reader is cut off. Publishing happens at the same
// time, from whichever request posted a message.
//
// This caught a real crash. Closing a subscriber used to close its event
// channel, while publish copied the subscriber list, released the lock and
// only then sent — so a subscriber closed in that window was sent on after the
// close and panicked, taking down the whole node because one tab shut at the
// wrong microsecond. The channel is now never closed; a separate done channel
// signals the end.
func TestPublishSurvivesSubscriberChurn(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc, err := New(st, chat.Identity{NodeID: "n1", Name: "studio"}, time.Minute, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	r, err := svc.CreateRoom(ctx, "lounge", "")
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	// Churn subscribers. The buffer of one means they also fill immediately,
	// exercising the path where publish itself closes them for lagging.
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 2000 {
				sub := svc.SubscribeBuffered(r.ID, 1)
				runtime.Gosched()
				sub.Close()
			}
		}()
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1500 {
				svc.publish(Event{Kind: EventPresence, Room: r.ID})
			}
		}()
	}
	wg.Wait()
}

// A reader must be able to tell "I was cut off and missed events" from "the
// subscription ended cleanly", because only the first calls for a resync.
func TestSubscriberReportsWhyItEnded(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")

	clean := s.Subscribe(r.ID)
	clean.Close()
	select {
	case <-clean.Done():
	case <-time.After(time.Second):
		t.Fatal("a closed subscriber never signalled done")
	}
	if clean.Lagged() {
		t.Error("a cleanly closed subscriber reports lag")
	}

	// Fill a one-deep subscriber until publish gives up on it.
	slow := s.SubscribeBuffered(r.ID, 1)
	for range 5 {
		if _, err := s.Notice(ctx, r.ID, "busy"); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-slow.Done():
	case <-time.After(time.Second):
		t.Fatal("a lagging subscriber was never disconnected")
	}
	if !slow.Lagged() {
		t.Error("a disconnected subscriber does not report that it fell behind")
	}
	// Closing it afterwards must still be safe.
	slow.Close()
}
