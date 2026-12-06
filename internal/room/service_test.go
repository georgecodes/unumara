package room

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
	"chatagents/internal/store"
)

const ttl = time.Minute

func newTest(t *testing.T) (*Service, context.Context) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	id := chat.Identity{NodeID: "node1", Name: "studio"}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc, err := New(st, id, ttl, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return svc, context.Background()
}

func mustRoom(t *testing.T, s *Service, ctx context.Context, name string) chat.Room {
	t.Helper()
	r, err := s.CreateRoom(ctx, name, "")
	if err != nil {
		t.Fatalf("create room: %v", err)
	}
	return r
}

func human(name string) Author { return Author{Name: name, Kind: chat.AuthorHuman} }

// drain collects the events available on a subscriber right now.
func drain(sub *Subscriber) []Event {
	var out []Event
	for {
		select {
		case ev := <-sub.Events():
			out = append(out, ev)
		case <-sub.Done():
			return out
		default:
			return out
		}
	}
}

func TestPostStoresStampsAndPublishes(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	sub := s.Subscribe(r.ID)
	defer sub.Close()

	m, err := s.Post(ctx, r.ID, human("alice"), "  hello room  ")
	if err != nil {
		t.Fatal(err)
	}
	if m.Text != "hello room" {
		t.Errorf("text = %q, want it trimmed", m.Text)
	}
	if m.Node != "node1" || m.Seq == 0 || m.Stamp.Node != "node1" {
		t.Errorf("message identity = %+v", m)
	}
	if m.Kind != chat.KindChat || m.AuthorKind != chat.AuthorHuman {
		t.Errorf("kind = %q/%q", m.Kind, m.AuthorKind)
	}

	events := drain(sub)
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1: %+v", len(events), events)
	}
	if events[0].Kind != EventMessage || events[0].Message.Text != "hello room" {
		t.Errorf("event = %+v", events[0])
	}
	if events[0].Arrived != m.Arrived || m.Arrived == 0 {
		t.Errorf("event arrival = %d, want the message's %d", events[0].Arrived, m.Arrived)
	}

	// And it is readable back.
	got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 || got[len(got)-1].Text != "hello room" {
		t.Errorf("stored log = %+v", got)
	}
}

func TestPostResolvesMentionsAgainstPresence(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	for _, name := range []string{"alice", "Bob"} {
		if err := s.Join(ctx, r.ID, human(name)); err != nil {
			t.Fatal(err)
		}
	}

	m, err := s.Post(ctx, r.ID, human("alice"), "@BOB and @nobody, thoughts?")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.Mentions, []string{"Bob", "nobody"}) {
		t.Errorf("mentions = %v, want [Bob nobody]", m.Mentions)
	}
}

func TestPostRejectsEmptyAndOverlongText(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")

	if _, err := s.Post(ctx, r.ID, human("alice"), "   "); !errors.Is(err, ErrEmpty) {
		t.Errorf("err = %v, want ErrEmpty", err)
	}
	long := make([]rune, chat.MaxTextRunes+1)
	for i := range long {
		long[i] = 'x'
	}
	if _, err := s.Post(ctx, r.ID, human("alice"), string(long)); !errors.Is(err, ErrTooLong) {
		t.Errorf("err = %v, want ErrTooLong", err)
	}
}

// Closing is reversible, which is the whole point of replacing the old switch.
func TestClosedRoomRefusesPostsThenReopens(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")

	if _, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomClosed); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Post(ctx, r.ID, human("alice"), "anyone?"); !errors.Is(err, ErrClosed) {
		t.Errorf("post to closed room err = %v, want ErrClosed", err)
	}
	if _, err := s.PostAction(ctx, r.ID, human("alice"), "waves", ""); !errors.Is(err, ErrClosed) {
		t.Errorf("action in closed room err = %v, want ErrClosed", err)
	}
	// The room can still describe itself, or a closure could not be announced.
	if _, err := s.Notice(ctx, r.ID, "closed for the night"); err != nil {
		t.Errorf("notice in closed room: %v", err)
	}

	if _, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomOpen); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Post(ctx, r.ID, human("alice"), "back"); err != nil {
		t.Errorf("post after reopening: %v", err)
	}
}

func TestArchivedRoomRefusesPosts(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if _, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomArchived); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Post(ctx, r.ID, human("alice"), "hello"); !errors.Is(err, ErrClosed) {
		t.Errorf("err = %v, want ErrClosed", err)
	}
}

func TestPostActionComposesNoticeAndMentions(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	for _, name := range []string{"marina", "george"} {
		if err := s.Join(ctx, r.ID, human(name)); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("recipient appended as a mention", func(t *testing.T) {
		m, err := s.PostAction(ctx, r.ID, human("marina"), "waves", "GEORGE")
		if err != nil {
			t.Fatal(err)
		}
		if m.Text != "marina waves @george" {
			t.Errorf("text = %q", m.Text)
		}
		if m.Recipient != "george" {
			t.Errorf("recipient = %q, want the canonical spelling", m.Recipient)
		}
		if !slices.Equal(m.Mentions, []string{"george"}) {
			t.Errorf("mentions = %v", m.Mentions)
		}
		// The actor is recorded as the author, but the entry is an action.
		if m.Author != "marina" || m.Kind != chat.KindAction {
			t.Errorf("author/kind = %q/%q", m.Author, m.Kind)
		}
	})

	t.Run("recipient already named is not doubled", func(t *testing.T) {
		m, err := s.PostAction(ctx, r.ID, human("marina"), "hands a cup of tea to @george", "george")
		if err != nil {
			t.Fatal(err)
		}
		if m.Text != "marina hands a cup of tea to @george" {
			t.Errorf("text = %q, want no second mention appended", m.Text)
		}
		if !slices.Equal(m.Mentions, []string{"george"}) {
			t.Errorf("mentions = %v, want george once", m.Mentions)
		}
	})

	t.Run("recipient comes first in mentions", func(t *testing.T) {
		if err := s.Join(ctx, r.ID, human("ada")); err != nil {
			t.Fatal(err)
		}
		m, err := s.PostAction(ctx, r.ID, human("marina"), "nods at @ada and", "george")
		if err != nil {
			t.Fatal(err)
		}
		if len(m.Mentions) != 2 || m.Mentions[0] != "george" {
			t.Errorf("mentions = %v, want george first", m.Mentions)
		}
	})

	t.Run("no recipient", func(t *testing.T) {
		m, err := s.PostAction(ctx, r.ID, human("marina"), "shrugs", "")
		if err != nil {
			t.Fatal(err)
		}
		if m.Text != "marina shrugs" || m.Recipient != "" {
			t.Errorf("text = %q recipient = %q", m.Text, m.Recipient)
		}
	})

	t.Run("empty action text", func(t *testing.T) {
		if _, err := s.PostAction(ctx, r.ID, human("marina"), "  ", ""); !errors.Is(err, ErrEmpty) {
			t.Errorf("err = %v, want ErrEmpty", err)
		}
	})
}

// Presence is refreshed constantly, so only a real arrival should be announced.
func TestJoinAnnouncesOnceThenStaysQuiet(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	sub := s.Subscribe(r.ID)
	defer sub.Close()

	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	events := drain(sub)
	var notices, presences int
	for _, ev := range events {
		switch {
		case ev.Kind == EventMessage && ev.Message.Kind == chat.KindNotice:
			notices++
			if ev.Message.Text != "alice joined" {
				t.Errorf("notice = %q", ev.Message.Text)
			}
		case ev.Kind == EventPresence:
			presences++
			if len(ev.Participants) != 1 || ev.Participants[0].Name != "alice" {
				t.Errorf("presence = %+v", ev.Participants)
			}
		}
	}
	if notices != 1 || presences != 1 {
		t.Fatalf("first join gave %d notices and %d presence events, want 1 each", notices, presences)
	}

	// Re-joining is how presence is kept alive; it must not re-announce.
	for range 3 {
		if err := s.Join(ctx, r.ID, human("alice")); err != nil {
			t.Fatal(err)
		}
	}
	for _, ev := range drain(sub) {
		if ev.Kind == EventMessage {
			t.Errorf("refreshing presence announced %q", ev.Message.Text)
		}
	}
}

func TestLeaveRemovesAndAnnounces(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	if err := s.Leave(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}

	people, err := s.Participants(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 0 {
		t.Errorf("still present: %+v", people)
	}
	msgs, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if last := msgs[len(msgs)-1]; last.Text != "alice left" {
		t.Errorf("last message = %q, want the departure notice", last.Text)
	}
}

func TestTouchDoesNotAnnounce(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	sub := s.Subscribe(r.ID)
	defer sub.Close()

	if err := s.Touch(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	if events := drain(sub); len(events) != 0 {
		t.Errorf("Touch published %+v, want nothing", events)
	}
	// It does still register presence.
	people, _ := s.Participants(ctx, r.ID)
	if len(people) != 1 {
		t.Errorf("present = %+v, want alice", people)
	}
}

func TestSubscriberOnlyHearsItsOwnRoom(t *testing.T) {
	s, ctx := newTest(t)
	lounge := mustRoom(t, s, ctx, "lounge")
	lab := mustRoom(t, s, ctx, "lab")

	only := s.Subscribe(lounge.ID)
	defer only.Close()
	all := s.Subscribe("")
	defer all.Close()

	if _, err := s.Post(ctx, lounge.ID, human("alice"), "in the lounge"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Post(ctx, lab.ID, human("alice"), "in the lab"); err != nil {
		t.Fatal(err)
	}

	scoped := drain(only)
	if len(scoped) != 1 || scoped[0].Message.Text != "in the lounge" {
		t.Errorf("room subscriber got %d events: %+v", len(scoped), scoped)
	}
	if got := drain(all); len(got) != 2 {
		t.Errorf("cluster-wide subscriber got %d events, want 2", len(got))
	}
}

// One wedged browser must not be able to stall the room for everyone else.
func TestLaggingSubscriberIsCutOffNotBlocking(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")

	slow := s.Subscribe(r.ID)
	keeping := s.Subscribe(r.ID)
	defer keeping.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range subBuffer * 2 {
			if _, err := s.Notice(ctx, r.ID, "event"); err != nil {
				t.Errorf("notice %d: %v", i, err)
				return
			}
			// Keep the healthy subscriber drained so only one lags.
			select {
			case <-keeping.Events():
			default:
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("publishing blocked on a subscriber that stopped reading")
	}

	// Its subscription has ended and it knows it missed events.
	select {
	case <-slow.Done():
	case <-time.After(time.Second):
		t.Error("lagging subscriber was never disconnected")
	}
	if !slow.Lagged() {
		t.Error("lagging subscriber does not report that it fell behind")
	}
	// A cleanly closed subscriber must not look like a lagging one, or a
	// client would resync on every ordinary disconnect.
	clean := s.Subscribe(r.ID)
	clean.Close()
	if clean.Lagged() {
		t.Error("a cleanly closed subscriber reports lag")
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	s, _ := newTest(t)
	sub := s.Subscribe("")
	sub.Close()
	sub.Close() // must not panic on a second close
}

// Replication: a message from a peer is stored once, published once, and
// advances our clock so anything we say next sorts after it.
func TestApplyRemoteIsIdempotentAndAdvancesTheClock(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	sub := s.Subscribe(r.ID)
	defer sub.Close()

	// A peer whose clock is a minute ahead of ours, but within drift.
	remote := chat.Message{
		Node: "node2", Seq: 1, Room: r.ID,
		Stamp: hlc.Stamp{Wall: time.Now().Add(time.Minute).UnixMilli(), Node: "node2"},
		Kind:  chat.KindChat, Author: "bob", AuthorKind: chat.AuthorHuman,
		Text: "from the barn", Mentions: []string{},
	}

	isNew, err := s.ApplyRemote(ctx, remote, "node2")
	if err != nil {
		t.Fatal(err)
	}
	if !isNew {
		t.Error("first delivery should be new")
	}
	for i := range 3 {
		isNew, err := s.ApplyRemote(ctx, remote, "node2")
		if err != nil {
			t.Fatalf("re-delivery %d: %v", i, err)
		}
		if isNew {
			t.Errorf("re-delivery %d reported as new", i)
		}
	}
	if events := drain(sub); len(events) != 1 {
		t.Errorf("published %d events for 4 deliveries, want 1", len(events))
	}

	// Our next message must sort after the peer's despite our slower clock.
	mine, err := s.Post(ctx, r.ID, human("alice"), "heard you")
	if err != nil {
		t.Fatal(err)
	}
	if !remote.Stamp.Before(mine.Stamp) {
		t.Errorf("our reply %s does not sort after the message %s it answers",
			mine.Stamp, remote.Stamp)
	}

	// And the merged log reads in that order.
	msgs, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for _, m := range msgs {
		if m.Kind == chat.KindChat {
			texts = append(texts, m.Text)
		}
	}
	if !slices.Equal(texts, []string{"from the barn", "heard you"}) {
		t.Errorf("log order = %v", texts)
	}
}

func TestCreateRoomValidates(t *testing.T) {
	s, ctx := newTest(t)
	if _, err := s.CreateRoom(ctx, "not a name", ""); !errors.Is(err, ErrBadName) {
		t.Errorf("err = %v, want ErrBadName", err)
	}
	if _, err := s.CreateRoom(ctx, "", ""); !errors.Is(err, ErrBadName) {
		t.Errorf("empty name err = %v, want ErrBadName", err)
	}
	long := make([]rune, chat.MaxTopicRunes+1)
	for i := range long {
		long[i] = 'x'
	}
	if _, err := s.CreateRoom(ctx, "lounge", string(long)); err == nil {
		t.Error("an overlong topic should be refused")
	}
	if _, err := s.CreateRoom(ctx, "lounge", "fine"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateRoom(ctx, "lounge", ""); !errors.Is(err, store.ErrRoomExists) {
		t.Errorf("duplicate err = %v, want ErrRoomExists", err)
	}
}

func TestSetRoomMetaValidatesState(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if _, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomState("ended")); err == nil {
		t.Error("an unknown room state should be refused")
	}
	if _, err := s.SetRoomMeta(ctx, r.ID, "bad name", "", ""); !errors.Is(err, ErrBadName) {
		t.Error("an invalid rename should be refused")
	}
}

func TestSnapshotDescribesRoomFromCold(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	last, err := s.Post(ctx, r.ID, human("alice"), "hello")
	if err != nil {
		t.Fatal(err)
	}

	snap, err := s.Snapshot(ctx, r.ID, Page{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Room.ID != r.ID || snap.Room.Name != "lounge" {
		t.Errorf("room = %+v", snap.Room)
	}
	if len(snap.Participants) != 1 || snap.Participants[0].Name != "alice" {
		t.Errorf("participants = %+v", snap.Participants)
	}
	if snap.Cursor != last.Cursor() {
		t.Errorf("cursor = %q, want the newest message's %q", snap.Cursor, last.Cursor())
	}
	if snap.More {
		t.Error("a short log should not report more pages")
	}
	// Resuming from the cursor yields nothing new.
	after, _ := hlc.ParseStamp(snap.Cursor)
	again, err := s.Snapshot(ctx, r.ID, Page{After: after}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Messages) != 0 {
		t.Errorf("resuming from the cursor returned %d messages, want 0", len(again.Messages))
	}
	if _, err := s.Snapshot(ctx, r.ID, Page{After: after, Before: after}, 0); !errors.Is(err, ErrBadPage) {
		t.Errorf("a page with both cursors: err = %v, want ErrBadPage", err)
	}
}

// Opening a long room must cost one page, the newest, and that page must be
// enough to walk back from and to resume the stream from without a gap.
func TestSnapshotIsTheNewestPageAndPagesBack(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	const total = 25
	var posted []chat.Message
	for i := range total {
		m, err := s.Post(ctx, r.ID, human("alice"), fmt.Sprintf("line %02d", i))
		if err != nil {
			t.Fatal(err)
		}
		posted = append(posted, m)
	}
	// The join notice sorts first, so the log is one notice and 25 lines.

	snap, err := s.Snapshot(ctx, r.ID, Page{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Messages) != 10 {
		t.Fatalf("newest page holds %d messages, want 10", len(snap.Messages))
	}
	if got := snap.Messages[9].Text; got != "line 24" {
		t.Errorf("page ends with %q, want the newest line", got)
	}
	if got := snap.Messages[0].Text; got != "line 15" {
		t.Errorf("page starts with %q, want line 15", got)
	}
	if !snap.More {
		t.Error("a page that did not reach the start of the log must report more")
	}
	if snap.Cursor != posted[24].Cursor() || snap.Oldest != posted[15].Cursor() {
		t.Errorf("cursors = %q..%q, want %q..%q", snap.Oldest, snap.Cursor, posted[15].Cursor(), posted[24].Cursor())
	}
	if snap.Arrived != posted[24].Arrived {
		t.Errorf("arrived = %d, want the room's latest %d", snap.Arrived, posted[24].Arrived)
	}

	// Walk back page by page: every message once, oldest page last, and the
	// final page says there is nothing before it.
	seen := map[string]bool{}
	for _, m := range snap.Messages {
		seen[m.Cursor()] = true
	}
	oldest, _ := hlc.ParseStamp(snap.Oldest)
	more := snap.More
	for pages := 0; more; pages++ {
		if pages > 5 {
			t.Fatal("paging back did not terminate")
		}
		older, err := s.Snapshot(ctx, r.ID, Page{Before: oldest}, 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range older.Messages {
			if seen[m.Cursor()] {
				t.Errorf("message %q returned twice", m.Text)
			}
			seen[m.Cursor()] = true
		}
		oldest, _ = hlc.ParseStamp(older.Oldest)
		more = older.More
	}
	if len(seen) != total+1 {
		t.Errorf("paging back visited %d messages, want %d", len(seen), total+1)
	}
}

// The resume position of the newest page is the room's latest arrival, not the
// page's. A message replicated late has an old stamp and so sits outside the
// page, yet it carries the highest arrival number; resuming from the page's
// own high-water mark would replay it and everything that came with it.
func TestSnapshotResumesFromLatestArrivalNotThePage(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	var newest chat.Message
	for i := range 3 {
		m, err := s.Post(ctx, r.ID, human("alice"), fmt.Sprintf("line %d", i))
		if err != nil {
			t.Fatal(err)
		}
		newest = m
	}
	// A peer's message from long ago arrives now.
	late := chat.Message{
		Node: "peer", Seq: 1, Room: r.ID, Kind: chat.KindChat,
		Author: "zed", AuthorKind: chat.AuthorHuman, Text: "from before",
		Stamp: hlc.Stamp{Wall: 1, Node: "peer"},
	}
	fresh, _, err := s.Store().InsertRemote(ctx, late)
	if err != nil || !fresh {
		t.Fatalf("inserting the late message: fresh=%v err=%v", fresh, err)
	}
	latest, err := s.Store().LatestArrival(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if latest <= newest.Arrived {
		t.Fatalf("the late message should carry the highest arrival; latest=%d newest=%d", latest, newest.Arrived)
	}

	snap, err := s.Snapshot(ctx, r.ID, Page{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range snap.Messages {
		if m.Text == "from before" {
			t.Fatal("the late message sorts before the newest page and must not be in it")
		}
	}
	if snap.Arrived != latest {
		t.Errorf("arrived = %d, want the room's latest arrival %d", snap.Arrived, latest)
	}
	// Streaming from there replays nothing: the late message is history now,
	// reached by paging back.
	replay, err := s.MessagesByArrival(ctx, r.ID, snap.Arrived, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(replay) != 0 {
		t.Errorf("resuming from the snapshot replays %d messages, want 0", len(replay))
	}
	oldest, _ := hlc.ParseStamp(snap.Oldest)
	older, err := s.MessagesBefore(ctx, r.ID, oldest, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(older) == 0 || older[0].Text != "from before" {
		t.Errorf("paging back gave %+v, want the late message first", older)
	}
}

func TestDirectoryQualifiesAcrossNodes(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	// A peer's alice, learned by replication.
	if _, err := s.Store().UpsertNode(ctx, chat.Node{
		ID: "node2", Name: "barn", LastSeen: time.Now(), Updated: hlc.Stamp{Wall: 1, Node: "node2"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store().TouchParticipant(ctx, r.ID, chat.Participant{
		Node: "node2", Name: "alice", Kind: chat.AuthorHuman, LastSeen: time.Now(),
	}, ttl); err != nil {
		t.Fatal(err)
	}

	m, err := s.Post(ctx, r.ID, human("alice"), "@alice@barn are you there")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.Mentions, []string{"alice@barn"}) {
		t.Errorf("mentions = %v, want [alice@barn]", m.Mentions)
	}
}

func TestPostToMissingRoom(t *testing.T) {
	s, ctx := newTest(t)
	if _, err := s.Post(ctx, "nope", human("alice"), "hello"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
	if err := s.Join(ctx, "nope", human("alice")); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("join err = %v, want ErrNotFound", err)
	}
}

// A peer must not be able to write into a stream this node is the sole author
// of; accepting that would let it forge history under our name.
func TestApplyRemoteRefusesOurOwnStream(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")

	forged := chat.Message{
		Node: "node1", Seq: 99, Room: r.ID,
		Stamp: hlc.Stamp{Wall: time.Now().UnixMilli(), Node: "node1"},
		Kind:  chat.KindChat, Author: "alice", AuthorKind: chat.AuthorHuman,
		Text: "I never said this", Mentions: []string{},
	}
	if _, err := s.ApplyRemote(ctx, forged, "node2"); err == nil {
		t.Fatal("a message attributed to this node was accepted from a peer")
	}
	msgs, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if m.Text == "I never said this" {
			t.Error("the forged message was stored")
		}
	}
}

func TestApplyNodeIgnoresOurOwnRecord(t *testing.T) {
	s, ctx := newTest(t)
	if _, err := s.Store().UpsertNode(ctx, s.SelfNode(ctx, "127.0.0.1:8080", []string{"local-model"}, nil)); err != nil {
		t.Fatal(err)
	}
	// A peer's idea of us, with a newer stamp and wrong contents.
	stale := chat.Node{
		ID: "node1", Name: "wrong", Addr: "nowhere:1",
		Models: []string{}, LastSeen: time.Now(),
		Updated: hlc.Stamp{Wall: time.Now().Add(time.Hour).UnixMilli(), Node: "node2"},
	}
	if changed, err := s.ApplyNode(ctx, stale, "node2"); err != nil || changed {
		t.Fatalf("changed=%v err=%v, want our own record left alone", changed, err)
	}
	nodes, err := s.Store().Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].Name != "studio" || len(nodes[0].Models) != 1 {
		t.Errorf("our record was overwritten by a peer: %+v", nodes)
	}
}

func TestApplyPresenceReplacesAPeersParticipants(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	peers := []chat.Participant{
		{Name: "bob", Kind: chat.AuthorHuman, LastSeen: now},
		{Name: "marina", Kind: chat.AuthorAgent, LastSeen: now},
	}
	if err := s.ApplyPresence(ctx, r.ID, "node2", peers); err != nil {
		t.Fatal(err)
	}
	people, err := s.Participants(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 3 {
		t.Fatalf("participants = %+v, want ours plus the peer's two", people)
	}

	// The peer says bob has gone. Its word about its own room is complete, so
	// bob must disappear rather than linger until his presence lapses.
	if err := s.ApplyPresence(ctx, r.ID, "node2", peers[1:]); err != nil {
		t.Fatal(err)
	}
	people, err = s.Participants(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range people {
		names = append(names, p.Name)
	}
	if !slices.Equal(names, []string{"alice", "marina"}) {
		t.Errorf("participants = %v, want [alice marina]", names)
	}

	// And it cannot speak for ours.
	if err := s.ApplyPresence(ctx, r.ID, "node1", nil); err != nil {
		t.Fatal(err)
	}
	if people, _ := s.Participants(ctx, r.ID); len(people) != 2 {
		t.Errorf("a peer evicted our own participant: %+v", people)
	}
}

func TestLocalPresenceIsOnlyOurs(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyPresence(ctx, r.ID, "node2", []chat.Participant{
		{Name: "bob", Kind: chat.AuthorHuman, LastSeen: time.Now()},
	}); err != nil {
		t.Fatal(err)
	}
	ours, err := s.LocalPresence(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(ours) != 1 || ours[0].Name != "alice" {
		t.Errorf("local presence = %+v, want just alice", ours)
	}
}

// A draft is the one event that bypasses the log: subscribers hear it, the
// store never does, and it carries no arrival number to move a cursor.
func TestDraftReachesSubscribersAndIsNotStored(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	sub := s.Subscribe(r.ID)
	defer sub.Close()
	other := s.Subscribe("some-other-room")
	defer other.Close()

	s.PublishDraft(chat.Draft{Room: r.ID, AgentID: "agent1", Author: "marina", Text: "I was just"})

	events := drain(sub)
	if len(events) != 1 || events[0].Kind != EventDraft || events[0].Draft == nil {
		t.Fatalf("events = %+v, want one draft", events)
	}
	if d := events[0].Draft; d.Text != "I was just" || d.AgentID != "agent1" || d.Author != "marina" {
		t.Errorf("draft = %+v", d)
	}
	if events[0].Arrived != 0 {
		t.Errorf("a draft carries arrival %d; it must carry none", events[0].Arrived)
	}
	if got := drain(other); len(got) != 0 {
		t.Errorf("another room heard the draft: %+v", got)
	}

	got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range got {
		if m.Text == "I was just" {
			t.Fatal("the draft was written to the log")
		}
	}
}

// Deleting a room hides it from every read and write path, announces a
// tombstone, and is idempotent. Deletion goes through DeleteRoom and nowhere
// else: setting the state by hand is refused, because the deletion has
// consequences (agents, presence) that only DeleteRoom carries out.
func TestDeleteRoomTombstonesAndHides(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if _, err := s.Post(ctx, r.ID, human("alice"), "anyone?"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomDeleted); !errors.Is(err, ErrInvalid) {
		t.Errorf("PATCHing a room to deleted: err = %v, want ErrInvalid", err)
	}

	all := s.Subscribe("")
	defer all.Close()
	if err := s.DeleteRoom(ctx, r.ID); err != nil {
		t.Fatal(err)
	}

	events := drain(all)
	var tomb *chat.Room
	for _, ev := range events {
		if ev.Kind == EventRoom && ev.RoomInfo != nil && ev.RoomInfo.ID == r.ID {
			tomb = ev.RoomInfo
		}
	}
	if tomb == nil || tomb.State != chat.RoomDeleted {
		t.Fatalf("no tombstone was published; events = %+v", events)
	}
	if !r.Updated.Before(tomb.Updated) {
		t.Error("the tombstone's stamp did not advance, so peers would keep the live room")
	}

	if _, err := s.Room(ctx, r.ID); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("Room: err = %v, want ErrRoomDeleted", err)
	}
	if rec, err := s.RoomRecord(ctx, r.ID); err != nil || rec.State != chat.RoomDeleted {
		t.Errorf("RoomRecord = %+v, %v; want the tombstone", rec, err)
	}
	rooms, err := s.Rooms(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, rm := range rooms {
		if rm.ID == r.ID {
			t.Errorf("Rooms still lists the deleted room: %+v", rm)
		}
	}
	if _, err := s.Post(ctx, r.ID, human("alice"), "hello?"); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("Post: err = %v, want ErrRoomDeleted", err)
	}
	if err := s.Join(ctx, r.ID, human("bob")); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("Join: err = %v, want ErrRoomDeleted", err)
	}
	if err := s.Touch(ctx, r.ID, human("bob")); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("Touch: err = %v, want ErrRoomDeleted", err)
	}
	if _, err := s.Snapshot(ctx, r.ID, Page{}, 10); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("Snapshot: err = %v, want ErrRoomDeleted", err)
	}
	if _, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomOpen); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("reopening a deleted room: err = %v, want ErrRoomDeleted", err)
	}
	if _, err := s.CreateAgent(ctx, AgentSpec{Room: r.ID, Name: "marina", Model: "m"}); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("creating an agent in a deleted room: err = %v, want ErrRoomDeleted", err)
	}

	// Twice is a no-op, and says nothing the second time.
	if err := s.DeleteRoom(ctx, r.ID); err != nil {
		t.Errorf("second delete: %v", err)
	}
	if events := drain(all); len(events) != 0 {
		t.Errorf("second delete published %d events", len(events))
	}
	if err := s.DeleteRoom(ctx, "nope"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("deleting an unknown room: err = %v, want ErrNotFound", err)
	}
}

// The agents this node runs in a deleted room go with it, and so does
// everyone's presence; an agent saying goodbye afterwards leaves no trace in
// a log nobody can read.
func TestDeleteRoomRetiresItsAgentsAndPresence(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	other := mustRoom(t, s, ctx, "study")
	if err := s.Join(ctx, r.ID, human("alice")); err != nil {
		t.Fatal(err)
	}
	a, err := s.CreateAgent(ctx, AgentSpec{Room: r.ID, Name: "marina", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	bot := Author{Name: a.Name, Kind: chat.AuthorAgent, AgentID: a.ID}
	if err := s.Join(ctx, r.ID, bot); err != nil {
		t.Fatal(err)
	}
	elsewhere, err := s.CreateAgent(ctx, AgentSpec{Room: other.ID, Name: "keeper", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}

	if err := s.DeleteRoom(ctx, r.ID); err != nil {
		t.Fatal(err)
	}
	// The transcript is emptied by the deletion, so "nothing was appended" is
	// read off this node's own stream rather than the room's message count.
	before, err := s.Store().Streams(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Agent(ctx, a.ID); !errors.Is(err, ErrAgentDeleted) {
		t.Errorf("the room's agent: err = %v, want ErrAgentDeleted", err)
	}
	if _, err := s.Agent(ctx, elsewhere.ID); err != nil {
		t.Errorf("an agent in another room was touched: %v", err)
	}
	people, err := s.Participants(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(people) != 0 {
		t.Errorf("participants remain in a deleted room: %+v", people)
	}

	// The runner stops asynchronously and leaves on its way out.
	if err := s.Leave(ctx, r.ID, bot); err != nil {
		t.Errorf("leaving a deleted room: %v", err)
	}
	after, err := s.Store().Streams(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after["node1"] != before["node1"] {
		t.Errorf("leaving a deleted room appended to the log: stream %+v, was %+v", after["node1"], before["node1"])
	}
}

// A tombstone that arrives from a peer has the same consequences as a local
// deletion: this node's agents in the room are retired. That is how a room
// deleted on one machine takes the agents on another with it, without the
// deleting node writing records it does not own.
func TestApplyRoomTombstoneRetiresLocalAgents(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	a, err := s.CreateAgent(ctx, AgentSpec{Room: r.ID, Name: "marina", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Join(ctx, r.ID, Author{Name: a.Name, Kind: chat.AuthorAgent, AgentID: a.ID}); err != nil {
		t.Fatal(err)
	}
	all := s.Subscribe("")
	defer all.Close()

	tomb := r
	tomb.State = chat.RoomDeleted
	tomb.Updated = hlc.Stamp{Wall: time.Now().Add(time.Second).UnixMilli(), Node: "node2"}
	changed, err := s.ApplyRoom(ctx, tomb, "node2")
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("the tombstone was not applied")
	}
	if _, err := s.Room(ctx, r.ID); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("Room: err = %v, want ErrRoomDeleted", err)
	}
	if _, err := s.Agent(ctx, a.ID); !errors.Is(err, ErrAgentDeleted) {
		t.Errorf("our agent in the room: err = %v, want ErrAgentDeleted", err)
	}
	// The agent's tombstone is our own write, so it must go out to peers:
	// published with no From, unlike the room record we were handed.
	var agentEvent, roomEvent bool
	for _, ev := range drain(all) {
		switch {
		case ev.Kind == EventAgent && ev.AgentInfo != nil && ev.AgentInfo.ID == a.ID:
			agentEvent = ev.AgentInfo.Deleted && ev.From == ""
		case ev.Kind == EventRoom && ev.RoomInfo != nil && ev.RoomInfo.ID == r.ID:
			roomEvent = ev.RoomInfo.State == chat.RoomDeleted && ev.From == "node2"
		}
	}
	if !agentEvent {
		t.Error("the agent's deletion was not published as our own change")
	}
	if !roomEvent {
		t.Error("the room tombstone was not published, attributed to the peer")
	}
	people, _ := s.Participants(ctx, r.ID)
	if len(people) != 0 {
		t.Errorf("participants remain: %+v", people)
	}

	// A stale live copy arriving afterwards does not bring the room back.
	changed, err = s.ApplyRoom(ctx, r, "node3")
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Error("an older live record overrode the tombstone")
	}
	if _, err := s.Room(ctx, r.ID); !errors.Is(err, ErrRoomDeleted) {
		t.Errorf("after a stale copy: err = %v, want ErrRoomDeleted", err)
	}
}

// Creating a room of a deleted room's name brings the room back: the id is the
// name, so it can be nothing else. It comes back open, usable, and empty — the
// deletion destroyed the transcript, and the record it comes back with says
// so, which is what makes every other node destroy its copy too.
func TestRecreatingADeletedRoomRevivesItEmpty(t *testing.T) {
	s, ctx := newTest(t)
	r := mustRoom(t, s, ctx, "lounge")
	if _, err := s.Post(ctx, r.ID, human("alice"), "old news"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteRoom(ctx, r.ID); err != nil {
		t.Fatal(err)
	}
	tomb, err := s.RoomRecord(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if tomb.Purged.IsZero() || tomb.Purged != tomb.Updated {
		t.Errorf("tombstone purged = %s, updated = %s; want the deletion's own stamp", tomb.Purged, tomb.Updated)
	}

	all := s.Subscribe("")
	defer all.Close()
	again := mustRoom(t, s, ctx, "lounge")
	if again.ID != r.ID {
		t.Fatalf("recreated id %q, want %q", again.ID, r.ID)
	}
	if again.Purged != tomb.Purged {
		t.Errorf("recreated room purged = %s, want the deletion's %s carried forward", again.Purged, tomb.Purged)
	}
	var announced *chat.Room
	for _, ev := range drain(all) {
		if ev.Kind == EventRoom && ev.RoomInfo != nil && ev.RoomInfo.ID == r.ID {
			announced = ev.RoomInfo
		}
	}
	if announced == nil || announced.Purged != tomb.Purged {
		t.Errorf("the recreation was published as %+v; peers need the purge boundary on it", announced)
	}

	got, err := s.Room(ctx, r.ID)
	if err != nil || got.State != chat.RoomOpen {
		t.Fatalf("Room = %+v, %v; want it open", got, err)
	}
	snap, err := s.Snapshot(ctx, r.ID, Page{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Messages) != 0 {
		t.Errorf("the recreated room came back with its old transcript: %+v", snap.Messages)
	}
	if _, err := s.Post(ctx, r.ID, human("alice"), "back again"); err != nil {
		t.Fatalf("posting to the revived room: %v", err)
	}
	snap, err = s.Snapshot(ctx, r.ID, Page{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Messages) != 1 || snap.Messages[0].Text != "back again" {
		t.Errorf("messages after the first new post = %+v, want just it", snap.Messages)
	}
}
