package store

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
)

var epoch = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

func openTest(t *testing.T) (*Store, context.Context) {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	s.SetClock(func() time.Time { return epoch })
	return s, context.Background()
}

// stamp builds a stamp for tests: ms offset from epoch, logical counter, node.
func stamp(node string, msOffset int64, logical uint32) hlc.Stamp {
	return hlc.Stamp{Wall: epoch.Add(time.Duration(msOffset) * time.Millisecond).UnixMilli(),
		Logical: logical, Node: node}
}

func msg(node string, msOffset int64, logical uint32, room, text string) chat.Message {
	return chat.Message{
		Node: node, Room: room, Stamp: stamp(node, msOffset, logical),
		Kind: chat.KindChat, Author: "someone", AuthorKind: chat.AuthorHuman, Text: text,
	}
}

func TestOpenIsIdempotentAndMigratesOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	for i := range 3 {
		s, err := Open(path)
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		var version int
		if err := s.DB().QueryRow("PRAGMA user_version").Scan(&version); err != nil {
			t.Fatal(err)
		}
		if version != len(migrations) {
			t.Errorf("open %d: user_version = %d, want %d", i, version, len(migrations))
		}
		s.Close()
	}
}

func TestOpenRefusesNewerSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec("PRAGMA user_version = 99"); err != nil {
		t.Fatal(err)
	}
	s.Close()

	if _, err := Open(path); err == nil {
		t.Fatal("opening a database from a newer binary should fail, not silently downgrade")
	}
}

func TestIdentityIsMintedOnceAndRenameable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	first, err := s.Identity(ctx, "studio")
	if err != nil {
		t.Fatal(err)
	}
	if first.NodeID == "" || first.Name != "studio" {
		t.Fatalf("identity = %+v", first)
	}
	s.Close()

	// Reopening keeps the id, and renaming the node does not change it.
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	again, err := s2.Identity(ctx, "barn")
	if err != nil {
		t.Fatal(err)
	}
	if again.NodeID != first.NodeID {
		t.Errorf("node id changed across restart: %q then %q", first.NodeID, again.NodeID)
	}
	if again.Name != "barn" {
		t.Errorf("name = %q, want the new %q", again.Name, "barn")
	}
}

func TestAppendLocalAssignsGaplessSequence(t *testing.T) {
	s, ctx := openTest(t)
	for i := range 5 {
		got, err := s.AppendLocal(ctx, msg("n1", int64(i), 0, "r1", "hello"))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if want := int64(i + 1); got.Seq != want {
			t.Errorf("append %d: seq = %d, want %d", i, got.Seq, want)
		}
	}
	// A second node's stream numbers independently from one.
	got, err := s.AppendLocal(ctx, msg("n2", 10, 0, "r1", "hi"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Seq != 1 {
		t.Errorf("second node's first seq = %d, want 1", got.Seq)
	}
}

func TestAppendRejectsForeignStamp(t *testing.T) {
	s, ctx := openTest(t)
	m := msg("n1", 0, 0, "r1", "hello")
	m.Stamp.Node = "n2" // a stamp this node did not issue
	if _, err := s.AppendLocal(ctx, m); err == nil {
		t.Fatal("appending a message stamped by another node should fail")
	}
	m2 := msg("n1", 0, 0, "r1", "hello")
	m2.Node = ""
	if _, err := s.AppendLocal(ctx, m2); err == nil {
		t.Fatal("appending a message with no node should fail")
	}
}

// Peers forward each other's traffic, so the same message arrives more than
// once by design. Re-delivery must be free.
func TestInsertRemoteIsIdempotent(t *testing.T) {
	s, ctx := openTest(t)
	m := msg("n2", 0, 0, "r1", "from the barn")
	m.Seq = 1

	isNew, arrived, err := s.InsertRemote(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	if arrived <= 0 {
		t.Errorf("arrival number = %d, want a positive one", arrived)
	}
	if !isNew {
		t.Error("first insert should report the message as new")
	}
	for i := range 3 {
		isNew, arrived, err := s.InsertRemote(ctx, m)
		if err != nil {
			t.Fatalf("re-insert %d: %v", i, err)
		}
		if isNew {
			t.Errorf("re-insert %d reported the message as new", i)
		}
		if arrived != 0 {
			t.Errorf("re-insert %d handed out arrival %d; a duplicate must not consume one", i, arrived)
		}
	}
	if n, err := s.CountMessages(ctx, "r1"); err != nil || n != 1 {
		t.Errorf("count = %d (err %v), want exactly 1 row", n, err)
	}
}

func TestInsertRemoteRejectsMessageWithoutIdentity(t *testing.T) {
	s, ctx := openTest(t)
	m := msg("n2", 0, 0, "r1", "x") // Seq left at 0
	if _, _, err := s.InsertRemote(ctx, m); err == nil {
		t.Fatal("inserting a replicated message with no seq should fail")
	}
}

// The watermark a peer resumes from must never skip a hole.
func TestStreamWatermarksTrackGaps(t *testing.T) {
	s, ctx := openTest(t)
	insert := func(seq int64) {
		t.Helper()
		m := msg("n2", seq, 0, "r1", "x")
		m.Seq = seq
		if _, _, err := s.InsertRemote(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	check := func(what string, contiguous, highest int64) {
		t.Helper()
		streams, err := s.Streams(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got := streams["n2"]
		if got.Contiguous != contiguous || got.Highest != highest {
			t.Errorf("%s: stream = %+v, want contiguous %d highest %d",
				what, got, contiguous, highest)
		}
	}

	insert(1)
	check("in order", 1, 1)

	// 2 is lost in flight; 3 and 4 arrive. The resume point must stay at 1.
	insert(3)
	insert(4)
	check("with a hole at 2", 1, 4)

	// The hole is filled, and the watermark jumps the whole run.
	insert(2)
	check("hole filled", 4, 4)

	// Out-of-order arrival beyond the watermark leaves it alone.
	insert(9)
	check("far ahead", 4, 9)
	insert(5)
	check("next in line", 5, 9)
}

func TestMessagesPageInClusterOrder(t *testing.T) {
	s, ctx := openTest(t)

	// Interleave two nodes, inserting in an order unrelated to their stamps.
	type spec struct {
		node    string
		ms      int64
		logical uint32
		seq     int64
		text    string
	}
	specs := []spec{
		{"n2", 30, 0, 1, "fourth"},
		{"n1", 10, 0, 1, "first"},
		{"n1", 20, 1, 2, "third"},
		{"n2", 20, 0, 2, "second"},
	}
	for _, sp := range specs {
		m := msg(sp.node, sp.ms, sp.logical, "r1", sp.text)
		m.Seq = sp.seq
		if _, _, err := s.InsertRemote(ctx, m); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.Messages(ctx, "r1", hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"first", "second", "third", "fourth"}
	if len(got) != len(want) {
		t.Fatalf("got %d messages, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Text != want[i] {
			t.Errorf("position %d = %q, want %q", i, got[i].Text, want[i])
		}
	}
	// The stamp's node component must survive the round trip, or ordering
	// would not reproduce on another replica.
	for _, m := range got {
		if m.Stamp.Node != m.Node {
			t.Errorf("message %s/%d: stamp node %q != %q", m.Node, m.Seq, m.Stamp.Node, m.Node)
		}
	}

	// Paging one at a time from each cursor must visit every message exactly
	// once, in the same order.
	var walked []string
	cursor := hlc.Stamp{}
	for range len(want) + 1 {
		page, err := s.Messages(ctx, "r1", cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		walked = append(walked, page[0].Text)
		cursor = page[0].Stamp
	}
	if len(walked) != len(want) {
		t.Fatalf("paging visited %v, want %v", walked, want)
	}
	for i := range want {
		if walked[i] != want[i] {
			t.Errorf("paged position %d = %q, want %q", i, walked[i], want[i])
		}
	}
}

// MessagesBefore is the same walk in the other direction: from the end with no
// cursor, then each page strictly before the oldest stamp of the last, every
// message visited once, each page in transcript order.
func TestMessagesBeforeWalksBackInStampOrder(t *testing.T) {
	s, ctx := openTest(t)
	type spec struct {
		node    string
		ms      int64
		logical uint32
		seq     int64
		text    string
	}
	specs := []spec{
		{"n2", 30, 0, 1, "fourth"},
		{"n1", 10, 0, 1, "first"},
		{"n1", 20, 1, 2, "third"},
		{"n2", 20, 0, 2, "second"},
	}
	for _, sp := range specs {
		m := msg(sp.node, sp.ms, sp.logical, "r1", sp.text)
		m.Seq = sp.seq
		if _, _, err := s.InsertRemote(ctx, m); err != nil {
			t.Fatal(err)
		}
	}

	// No cursor: the newest page, in transcript order.
	got, err := s.MessagesBefore(ctx, "r1", hlc.Stamp{}, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"second", "third", "fourth"}
	if len(got) != len(want) {
		t.Fatalf("newest page holds %d messages, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Text != want[i] {
			t.Errorf("position %d = %q, want %q", i, got[i].Text, want[i])
		}
	}

	// Before the oldest of that page: what remains, and then nothing.
	rest, err := s.MessagesBefore(ctx, "r1", got[0].Stamp, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 1 || rest[0].Text != "first" {
		t.Fatalf("before %q gave %+v, want just first", got[0].Text, rest)
	}
	none, err := s.MessagesBefore(ctx, "r1", rest[0].Stamp, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(none) != 0 {
		t.Errorf("before the first message gave %d messages, want 0", len(none))
	}

	// One at a time from the end visits every message once, newest first.
	var walked []string
	cursor := hlc.Stamp{}
	for range 6 {
		page, err := s.MessagesBefore(ctx, "r1", cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		walked = append(walked, page[0].Text)
		cursor = page[0].Stamp
	}
	if want := []string{"fourth", "third", "second", "first"}; !slices.Equal(walked, want) {
		t.Errorf("walked %v, want %v", walked, want)
	}

	// The tie-break on node id runs the same way backwards.
	for _, node := range []string{"nb", "na"} {
		m := msg(node, 5, 2, "r2", node)
		m.Seq = 1
		if _, _, err := s.InsertRemote(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	last, err := s.MessagesBefore(ctx, "r2", hlc.Stamp{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(last) != 1 || last[0].Node != "nb" {
		t.Fatalf("newest of a node tie = %+v, want nb", last)
	}
	prev, err := s.MessagesBefore(ctx, "r2", last[0].Stamp, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(prev) != 1 || prev[0].Node != "na" {
		t.Errorf("before nb = %+v, want na", prev)
	}
}

func TestMessagesTieBreakOnNode(t *testing.T) {
	s, ctx := openTest(t)
	// Identical wall and logical: only the node id separates them.
	for _, node := range []string{"nb", "na"} {
		m := msg(node, 5, 2, "r1", node)
		m.Seq = 1
		if _, _, err := s.InsertRemote(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Messages(ctx, "r1", hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Node != "na" || got[1].Node != "nb" {
		t.Fatalf("order = %v, want na before nb", []string{got[0].Node, got[1].Node})
	}
	// And a cursor at the first must return only the second.
	rest, err := s.Messages(ctx, "r1", got[0].Stamp, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 1 || rest[0].Node != "nb" {
		t.Errorf("resuming after na gave %d messages, want just nb", len(rest))
	}
}

func TestMessagesAreScopedToRoom(t *testing.T) {
	s, ctx := openTest(t)
	for i, room := range []string{"r1", "r2", "r1"} {
		m := msg("n1", int64(i), 0, room, room)
		m.Seq = int64(i + 1)
		if _, _, err := s.InsertRemote(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Messages(ctx, "r1", hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Errorf("r1 has %d messages, want 2", len(got))
	}
}

func TestRangeReadsOneNodesStream(t *testing.T) {
	s, ctx := openTest(t)
	for i := range 4 {
		if _, err := s.AppendLocal(ctx, msg("n1", int64(i), 0, "r1", "a")); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 {
		if _, err := s.AppendLocal(ctx, msg("n2", int64(i), 0, "r1", "b")); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.Range(ctx, "n1", 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("Range after 2 returned %d, want 2", len(got))
	}
	if got[0].Seq != 3 || got[1].Seq != 4 {
		t.Errorf("seqs = %d,%d, want 3,4", got[0].Seq, got[1].Seq)
	}
	if limited, err := s.Range(ctx, "n1", 0, 1); err != nil || len(limited) != 1 || limited[0].Seq != 1 {
		t.Errorf("limited range = %+v (err %v)", limited, err)
	}
}

func TestLatestCursor(t *testing.T) {
	s, ctx := openTest(t)
	got, err := s.LatestCursor(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if !got.IsZero() {
		t.Errorf("empty room cursor = %s, want the zero stamp", got)
	}

	last, err := s.AppendLocal(ctx, msg("n1", 5, 0, "r1", "x"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendLocal(ctx, msg("n1", 1, 0, "r1", "earlier")); err != nil {
		t.Fatal(err)
	}
	got, err = s.LatestCursor(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if got != last.Stamp {
		t.Errorf("cursor = %s, want the newest stamp %s", got, last.Stamp)
	}
}

func TestMentionsRoundTripAsEmptySlice(t *testing.T) {
	s, ctx := openTest(t)
	m := msg("n1", 0, 0, "r1", "hello")
	m.Mentions = nil
	if _, err := s.AppendLocal(ctx, m); err != nil {
		t.Fatal(err)
	}
	withMentions := msg("n1", 1, 0, "r1", "@bob hi")
	withMentions.Mentions = []string{"bob", "alice@barn"}
	if _, err := s.AppendLocal(ctx, withMentions); err != nil {
		t.Fatal(err)
	}

	got, err := s.Messages(ctx, "r1", hlc.Stamp{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Mentions == nil || len(got[0].Mentions) != 0 {
		t.Errorf("absent mentions came back as %#v, want an empty slice", got[0].Mentions)
	}
	if len(got[1].Mentions) != 2 || got[1].Mentions[1] != "alice@barn" {
		t.Errorf("mentions = %v, want [bob alice@barn]", got[1].Mentions)
	}
}

func TestCreateRoomRejectsDuplicateName(t *testing.T) {
	s, ctx := openTest(t)
	if _, err := s.CreateRoom(ctx, "lounge", "chat", "n1", stamp("n1", 0, 0)); err != nil {
		t.Fatal(err)
	}
	_, err := s.CreateRoom(ctx, "LOUNGE", "", "n1", stamp("n1", 1, 0))
	if !errors.Is(err, ErrRoomExists) {
		t.Errorf("err = %v, want ErrRoomExists for a name differing only in case", err)
	}
}

func TestRoomLookupAndList(t *testing.T) {
	s, ctx := openTest(t)
	made, err := s.CreateRoom(ctx, "lounge", "chat", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateRoom(ctx, "lab", "", "n1", stamp("n1", 1, 0)); err != nil {
		t.Fatal(err)
	}

	byID, err := s.Room(ctx, made.ID)
	if err != nil {
		t.Fatal(err)
	}
	if byID.Name != "lounge" || byID.State != chat.RoomOpen || byID.Topic != "chat" {
		t.Errorf("room = %+v", byID)
	}
	byName, err := s.RoomByName(ctx, "LOUNGE")
	if err != nil {
		t.Fatal(err)
	}
	if byName.ID != made.ID {
		t.Errorf("lookup by name gave %q, want %q", byName.ID, made.ID)
	}
	if _, err := s.Room(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing room err = %v, want ErrNotFound", err)
	}
	if _, err := s.RoomByName(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing name err = %v, want ErrNotFound", err)
	}
	all, err := s.Rooms(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 {
		t.Errorf("listed %d rooms, want 2", len(all))
	}
}

// Room metadata is the one thing two nodes may both write, so arrival order
// must not decide the outcome.
func TestUpsertRoomSettlesByStamp(t *testing.T) {
	s, ctx := openTest(t)
	base := chat.Room{
		ID: "room1", Name: "lounge", State: chat.RoomOpen,
		CreatedBy: "n1", CreatedAt: epoch, Updated: stamp("n1", 10, 0),
	}
	if isNew, err := s.UpsertRoom(ctx, base); err != nil || !isNew {
		t.Fatalf("first upsert: new=%v err=%v", isNew, err)
	}

	// An older write loses, whenever it turns up.
	stale := base
	stale.Topic = "stale topic"
	stale.State = chat.RoomArchived
	stale.Updated = stamp("n2", 5, 0)
	if changed, err := s.UpsertRoom(ctx, stale); err != nil || changed {
		t.Errorf("stale upsert: changed=%v err=%v, want it ignored", changed, err)
	}
	got, _ := s.Room(ctx, "room1")
	if got.State != chat.RoomOpen || got.Topic != "" {
		t.Errorf("stale write was applied: %+v", got)
	}

	// A newer one wins.
	fresh := base
	fresh.Topic = "now with a topic"
	fresh.State = chat.RoomClosed
	fresh.Updated = stamp("n2", 20, 0)
	if changed, err := s.UpsertRoom(ctx, fresh); err != nil || !changed {
		t.Errorf("fresh upsert: changed=%v err=%v, want it applied", changed, err)
	}
	got, _ = s.Room(ctx, "room1")
	if got.State != chat.RoomClosed || got.Topic != "now with a topic" {
		t.Errorf("newer write was not applied: %+v", got)
	}

	// Equal stamps are a no-op rather than a flap.
	if changed, err := s.UpsertRoom(ctx, fresh); err != nil || changed {
		t.Errorf("replaying the same stamp: changed=%v err=%v, want no change", changed, err)
	}
}

func TestSetRoomMeta(t *testing.T) {
	s, ctx := openTest(t)
	r, err := s.CreateRoom(ctx, "lounge", "chat", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}

	closed, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomClosed, stamp("n1", 10, 0))
	if err != nil {
		t.Fatal(err)
	}
	if closed.State != chat.RoomClosed || closed.Name != "lounge" || closed.Topic != "chat" {
		t.Errorf("closing changed more than the state: %+v", closed)
	}
	if closed.State.Accepts() {
		t.Error("a closed room should not accept messages")
	}

	// Closing is reversible, unlike the switch this replaces.
	reopened, err := s.SetRoomMeta(ctx, r.ID, "", "", chat.RoomOpen, stamp("n1", 20, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !reopened.State.Accepts() {
		t.Error("a reopened room should accept messages again")
	}
	if !closed.Updated.Before(reopened.Updated) {
		t.Error("reopening did not advance the stamp")
	}

	if _, err := s.SetRoomMeta(ctx, "nope", "", "", chat.RoomClosed, stamp("n1", 30, 0)); !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestSetRoomMetaRejectsDuplicateName(t *testing.T) {
	s, ctx := openTest(t)
	if _, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0)); err != nil {
		t.Fatal(err)
	}
	lab, err := s.CreateRoom(ctx, "lab", "", "n1", stamp("n1", 1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetRoomMeta(ctx, lab.ID, "lounge", "", "", stamp("n1", 2, 0)); !errors.Is(err, ErrRoomExists) {
		t.Errorf("err = %v, want ErrRoomExists", err)
	}
}

func TestUpsertNodeKeepsNewestRecordButAlwaysNotesContact(t *testing.T) {
	s, ctx := openTest(t)
	n := chat.Node{
		ID: "n2", Name: "barn", Addr: "barn:18080",
		Models: []string{"qwen3.5:4b", "llama3.3:70b"}, Loaded: []string{"qwen3.5:4b"},
		LastSeen: epoch, Updated: stamp("n2", 10, 0),
	}
	if isNew, err := s.UpsertNode(ctx, n); err != nil || !isNew {
		t.Fatalf("first upsert: new=%v err=%v", isNew, err)
	}

	stale := n
	stale.Models = []string{}
	stale.Name = "old-name"
	stale.Updated = stamp("n2", 5, 0)
	stale.LastSeen = epoch.Add(time.Minute)
	if changed, err := s.UpsertNode(ctx, stale); err != nil || changed {
		t.Errorf("stale node upsert: changed=%v err=%v, want ignored", changed, err)
	}

	nodes, err := s.Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 {
		t.Fatalf("got %d nodes, want 1", len(nodes))
	}
	got := nodes[0]
	if got.Name != "barn" || len(got.Models) != 2 {
		t.Errorf("stale record was applied: %+v", got)
	}
	if len(got.Loaded) != 1 || got.Loaded[0] != "qwen3.5:4b" {
		t.Errorf("loaded = %v, want what was stored", got.Loaded)
	}
	// Hearing from a node is news even when its record is not.
	if !got.LastSeen.Equal(epoch.Add(time.Minute)) {
		t.Errorf("last_seen = %s, want the later contact time", got.LastSeen)
	}

	names, err := s.NodeNames(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if names["n2"] != "barn" {
		t.Errorf("NodeNames = %v", names)
	}
}

func TestSessionNameIsHeldOnlyWhileActive(t *testing.T) {
	s, ctx := openTest(t)
	now := epoch
	s.SetClock(func() time.Time { return now })
	const ttl = 2 * time.Minute

	first, err := s.CreateSession(ctx, "alice", ttl)
	if err != nil {
		t.Fatal(err)
	}
	if first.Token == "" {
		t.Fatal("no token issued")
	}
	if _, err := s.CreateSession(ctx, "ALICE", ttl); !errors.Is(err, ErrNameTaken) {
		t.Errorf("err = %v, want ErrNameTaken while the holder is active", err)
	}

	// Touching keeps it alive.
	now = epoch.Add(ttl - time.Second)
	if _, err := s.TouchSession(ctx, first.Token, ttl); err != nil {
		t.Fatalf("touch: %v", err)
	}
	now = now.Add(ttl - time.Second)
	if _, err := s.CreateSession(ctx, "alice", ttl); !errors.Is(err, ErrNameTaken) {
		t.Errorf("err = %v, want the refreshed session to still hold the name", err)
	}

	// Left alone, the name frees up and the stale token stops working.
	now = now.Add(ttl + time.Second)
	if _, err := s.TouchSession(ctx, first.Token, ttl); !errors.Is(err, ErrNotFound) {
		t.Errorf("stale touch err = %v, want ErrNotFound", err)
	}
	second, err := s.CreateSession(ctx, "alice", ttl)
	if err != nil {
		t.Fatalf("reclaiming a lapsed name: %v", err)
	}
	if second.Token == first.Token {
		t.Error("reclaiming the name reissued the same token")
	}
}

func TestSessionTouchAndDelete(t *testing.T) {
	s, ctx := openTest(t)
	const ttl = time.Minute
	sess, err := s.CreateSession(ctx, "alice", ttl)
	if err != nil {
		t.Fatal(err)
	}

	got, err := s.TouchSession(ctx, sess.Token, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "alice" {
		t.Errorf("name = %q, want alice", got.Name)
	}
	if _, err := s.TouchSession(ctx, "", ttl); !errors.Is(err, ErrNotFound) {
		t.Errorf("empty token err = %v, want ErrNotFound", err)
	}
	if _, err := s.TouchSession(ctx, "nope", ttl); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown token err = %v, want ErrNotFound", err)
	}

	if err := s.DeleteSession(ctx, sess.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TouchSession(ctx, sess.Token, ttl); !errors.Is(err, ErrNotFound) {
		t.Errorf("after delete err = %v, want ErrNotFound", err)
	}
	// The name is immediately available again.
	if _, err := s.CreateSession(ctx, "alice", ttl); err != nil {
		t.Errorf("name not released by delete: %v", err)
	}
	if err := s.DeleteSession(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("deleting an unknown token err = %v, want ErrNotFound", err)
	}
}

func TestParticipantsLapseRatherThanLinger(t *testing.T) {
	s, ctx := openTest(t)
	now := epoch
	s.SetClock(func() time.Time { return now })
	const ttl = time.Minute

	here := func(node, name string, kind chat.AuthorKind, at time.Time) chat.Participant {
		return chat.Participant{Node: node, Name: name, Kind: kind, LastSeen: at}
	}
	for _, p := range []chat.Participant{
		here("n1", "alice", chat.AuthorHuman, epoch),
		here("n2", "alice", chat.AuthorHuman, epoch),
		here("n1", "marina", chat.AuthorAgent, epoch),
	} {
		if arrived, err := s.TouchParticipant(ctx, "r1", p, ttl); err != nil {
			t.Fatal(err)
		} else if !arrived {
			t.Errorf("%s/%s should be reported as newly arrived", p.Node, p.Name)
		}
	}

	got, err := s.Participants(ctx, "r1", ttl)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d participants, want 3", len(got))
	}
	// Ordered by name, then node, so two alices are stable in the list.
	if got[0].Name != "alice" || got[0].Node != "n1" || got[1].Node != "n2" || got[2].Name != "marina" {
		t.Errorf("order = %+v", got)
	}
	if got[2].Kind != chat.AuthorAgent {
		t.Errorf("agent kind not preserved: %+v", got[2])
	}

	// One of them keeps checking in; the others go quiet.
	now = epoch.Add(ttl - time.Second)
	if arrived, err := s.TouchParticipant(ctx, "r1", here("n1", "alice", chat.AuthorHuman, now), ttl); err != nil {
		t.Fatal(err)
	} else if arrived {
		t.Error("refreshing a live participant should not read as an arrival")
	}
	now = epoch.Add(ttl + time.Second)
	got, err = s.Participants(ctx, "r1", ttl)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Node != "n1" {
		t.Fatalf("after lapse got %+v, want only the refreshed alice", got)
	}

	// Touching must never move last_seen backwards: a late-arriving
	// replicated presence record is older news than what we already hold.
	if _, err := s.TouchParticipant(ctx, "r1", here("n1", "alice", chat.AuthorHuman, epoch), ttl); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Participants(ctx, "r1", ttl); err != nil || len(got) != 1 {
		t.Errorf("a stale presence record evicted a live participant: %+v (err %v)", got, err)
	}
}

func TestRemoveAndPruneParticipants(t *testing.T) {
	s, ctx := openTest(t)
	now := epoch
	s.SetClock(func() time.Time { return now })

	for _, room := range []string{"r1", "r2"} {
		if _, err := s.TouchParticipant(ctx, room, chat.Participant{
			Node: "n1", Name: "alice", Kind: chat.AuthorHuman, LastSeen: epoch,
		}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	rooms, err := s.RoomsWithParticipant(ctx, "n1", "alice", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(rooms) != 2 {
		t.Errorf("alice is in %d rooms, want 2", len(rooms))
	}

	if err := s.RemoveParticipant(ctx, "r1", "n1", "alice"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Participants(ctx, "r1", time.Minute); len(got) != 0 {
		t.Errorf("r1 still has %+v", got)
	}
	if got, _ := s.Participants(ctx, "r2", time.Minute); len(got) != 1 {
		t.Error("removing from one room emptied another")
	}

	now = epoch.Add(time.Hour)
	n, err := s.PruneParticipants(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("pruned %d rows, want 1", n)
	}
}

// Two nodes each seed a room on first run, so both will hold a "lounge". A
// unique index on the name made that unreconcilable: neither node could ever
// accept the other's room, and messages arrived for a room the far end had
// never heard of. Replication must never be refused over a name.
func TestReplicatedRoomWithADuplicateNameIsAccepted(t *testing.T) {
	s, ctx := openTest(t)

	ours, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	// A peer's room of the same name but a different id — what a pre-existing
	// replica looks like after both nodes seeded their own.
	theirs := chat.Room{
		ID: "a-different-id", Name: "lounge", State: chat.RoomOpen,
		CreatedBy: "n2", CreatedAt: epoch, Updated: stamp("n2", 10, 0),
	}
	isNew, err := s.UpsertRoom(ctx, theirs)
	if err != nil {
		t.Fatalf("replicating a peer's same-named room: %v", err)
	}
	if !isNew {
		t.Error("the peer's room was not stored")
	}

	rooms, err := s.Rooms(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rooms) != 2 {
		t.Fatalf("holding %d rooms, want both: %+v", len(rooms), rooms)
	}
	// And both remain reachable by id, which is what messages reference.
	for _, id := range []string{ours.ID, theirs.ID} {
		if _, err := s.Room(ctx, id); err != nil {
			t.Errorf("room %s is not readable: %v", id, err)
		}
	}
}

// A room's id comes from its name, so two nodes creating "lounge" create one
// room rather than two that can never be reconciled.
func TestRoomIDsAreDerivedFromTheName(t *testing.T) {
	if got, want := RoomID("lounge"), RoomID("LOUNGE"); got != want {
		t.Errorf("RoomID is case-sensitive: %q vs %q", got, want)
	}
	if got, want := RoomID(" lounge "), RoomID("lounge"); got != want {
		t.Errorf("RoomID is whitespace-sensitive: %q vs %q", got, want)
	}
	if RoomID("lounge") == RoomID("lab") {
		t.Error("different names share an id")
	}
	if n := len(RoomID("lounge")); n != 16 {
		t.Errorf("id length = %d, want 16", n)
	}

	// Two independent replicas therefore agree, and the second node's seeded
	// room is the first node's room.
	a, _ := openTest(t)
	b, _ := openTest(t)
	ctx := context.Background()
	ra, err := a.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	rb, err := b.CreateRoom(ctx, "lounge", "", "n2", stamp("n2", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if ra.ID != rb.ID {
		t.Errorf("two nodes seeding \"lounge\" made different rooms: %q and %q", ra.ID, rb.ID)
	}

	// Replicating one into the other is then a settle, not a second room.
	if _, err := a.UpsertRoom(ctx, rb); err != nil {
		t.Fatal(err)
	}
	rooms, err := a.Rooms(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rooms) != 1 {
		t.Errorf("holding %d rooms, want one shared lounge: %+v", len(rooms), rooms)
	}
}

// Locally, a duplicate name is still refused: an operator should not end up
// with two identical entries of their own making.
func TestCreateRoomStillRefusesALocalDuplicate(t *testing.T) {
	s, ctx := openTest(t)
	if _, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateRoom(ctx, "LOUNGE", "", "n1", stamp("n1", 1, 0)); !errors.Is(err, ErrRoomExists) {
		t.Errorf("err = %v, want ErrRoomExists", err)
	}

	// Renaming onto a name a local room already has is refused too, now that
	// no index enforces it.
	lab, err := s.CreateRoom(ctx, "lab", "", "n1", stamp("n1", 2, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetRoomMeta(ctx, lab.ID, "lounge", "", "", stamp("n1", 3, 0)); !errors.Is(err, ErrRoomExists) {
		t.Errorf("rename onto a taken name: err = %v, want ErrRoomExists", err)
	}
	// But renaming to its own name, or changing case, is not a self-clash.
	if _, err := s.SetRoomMeta(ctx, lab.ID, "lab", "", "", stamp("n1", 4, 0)); err != nil {
		t.Errorf("renaming a room to its own name: %v", err)
	}
	if _, err := s.SetRoomMeta(ctx, lab.ID, "LAB", "", "", stamp("n1", 5, 0)); err != nil {
		t.Errorf("changing the case of a room's own name: %v", err)
	}
}

// When two nodes seed the same room, every field of the record must settle,
// not just the ones that happen to be edited later. created_by was left out
// and the two nodes disagreed forever about who made the room.
func TestUpsertRoomSettlesEveryField(t *testing.T) {
	s, ctx := openTest(t)
	ours, err := s.CreateRoom(ctx, "lounge", "ours", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}

	theirs := ours
	theirs.Name = "renamed"
	theirs.Topic = "theirs"
	theirs.State = chat.RoomClosed
	theirs.CreatedBy = "n2"
	theirs.Updated = stamp("n2", 100, 0)
	if changed, err := s.UpsertRoom(ctx, theirs); err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}

	got, err := s.Room(ctx, ours.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "renamed" || got.Topic != "theirs" ||
		got.State != chat.RoomClosed || got.CreatedBy != "n2" {
		t.Errorf("settled record = %+v, want every field from the newer copy", got)
	}
}

// A record from a build that predates the column, or from a node with no
// Ollama, reads back with an empty list rather than nil, so JSON says [] and
// a client need not special-case it.
func TestNodeContextSizeIsStoredAndReadBack(t *testing.T) {
	s, ctx := openTest(t)
	if _, err := s.UpsertNode(ctx, chat.Node{ID: "n2", Name: "barn", ContextSize: 32768, Updated: stamp("n2", 1, 0)}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Node(ctx, "n2")
	if err != nil {
		t.Fatal(err)
	}
	if got.ContextSize != 32768 || got.Name != "barn" {
		t.Errorf("node = %+v, want barn with a 32768-token window", got)
	}
	nodes, err := s.Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].ContextSize != 32768 {
		t.Errorf("nodes = %+v, want the window listed too", nodes)
	}
	if _, err := s.Node(ctx, "nobody"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown node: err = %v, want ErrNotFound", err)
	}
}

func TestNodeWithNothingLoadedReadsAsEmptyLists(t *testing.T) {
	s, ctx := openTest(t)
	if _, err := s.UpsertNode(ctx, chat.Node{ID: "n3", Name: "attic", Updated: stamp("n3", 1, 0)}); err != nil {
		t.Fatal(err)
	}
	nodes, err := s.Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].Models == nil || nodes[0].Loaded == nil {
		t.Errorf("nodes = %+v, want empty, non-nil lists", nodes)
	}
}

// A deleted room is a tombstone: hidden from every listing and lookup by
// name, kept for replication, and no longer holding its name.
func TestDeletedRoomIsHiddenButKept(t *testing.T) {
	s, ctx := openTest(t)
	rm, err := s.CreateRoom(ctx, "lounge", "", "node1", stamp("node1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetRoomMeta(ctx, rm.ID, "", "", chat.RoomDeleted, stamp("node1", 10, 0)); err != nil {
		t.Fatal(err)
	}

	live, err := s.Rooms(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 0 {
		t.Errorf("Rooms lists a deleted room: %+v", live)
	}
	all, err := s.RoomsAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].State != chat.RoomDeleted {
		t.Errorf("RoomsAll = %+v, want the tombstone", all)
	}
	got, err := s.Room(ctx, rm.ID)
	if err != nil || got.State != chat.RoomDeleted {
		t.Errorf("Room(id) = %+v, %v; want the tombstone", got, err)
	}
	if _, err := s.RoomByName(ctx, "lounge"); !errors.Is(err, ErrNotFound) {
		t.Errorf("RoomByName found a deleted room: %v", err)
	}

	// The name is free again, and reusing it revives the same id — the id is
	// the name — as an open room with a fresh stamp that wins everywhere.
	again, err := s.CreateRoom(ctx, "lounge", "back", "node2", stamp("node2", 20, 0))
	if err != nil {
		t.Fatalf("recreating a deleted room: %v", err)
	}
	if again.ID != rm.ID {
		t.Errorf("recreated room has id %q, want the original %q", again.ID, rm.ID)
	}
	got, err = s.Room(ctx, rm.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != chat.RoomOpen || got.Topic != "back" || got.CreatedBy != "node2" {
		t.Errorf("revived room = %+v", got)
	}
	if !stamp("node1", 10, 0).Before(got.Updated) {
		t.Errorf("revived stamp %s does not beat the tombstone's", got.Updated)
	}
	live, _ = s.Rooms(ctx)
	if len(live) != 1 {
		t.Errorf("Rooms = %+v after recreation, want one", live)
	}
}

// Renaming onto a deleted room's name is allowed: the tombstone does not own it.
func TestRenameOntoADeletedRoomsName(t *testing.T) {
	s, ctx := openTest(t)
	keep, err := s.CreateRoom(ctx, "study", "", "node1", stamp("node1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	gone, err := s.CreateRoom(ctx, "lounge", "", "node1", stamp("node1", 1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetRoomMeta(ctx, keep.ID, "lounge", "", "", stamp("node1", 2, 0)); !errors.Is(err, ErrRoomExists) {
		t.Fatalf("renaming onto a live room's name: err = %v, want ErrRoomExists", err)
	}
	if _, err := s.SetRoomMeta(ctx, gone.ID, "", "", chat.RoomDeleted, stamp("node1", 3, 0)); err != nil {
		t.Fatal(err)
	}
	renamed, err := s.SetRoomMeta(ctx, keep.ID, "lounge", "", "", stamp("node1", 4, 0))
	if err != nil {
		t.Fatalf("renaming onto a deleted room's name: %v", err)
	}
	if renamed.Name != "lounge" || renamed.ID != keep.ID {
		t.Errorf("renamed = %+v", renamed)
	}
}

// Deleting a room destroys its transcript without touching the streams the
// messages live in: every room read comes back empty, but each row is still
// there for replication, emptied, and the watermarks have not moved.
func TestDeleteRoomPurgesTheTranscriptButNotTheStream(t *testing.T) {
	s, ctx := openTest(t)
	r, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.CreateRoom(ctx, "study", "", "n1", stamp("n1", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	// n1's own stream interleaves the two rooms; n2's row is replicated.
	for i, text := range []string{"one", "two", "three"} {
		if _, err := s.AppendLocal(ctx, msg("n1", int64(i+1), 0, r.ID, text)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AppendLocal(ctx, msg("n1", 4, 0, other.ID, "elsewhere")); err != nil {
		t.Fatal(err)
	}
	remote := msg("n2", 5, 0, r.ID, "from n2")
	remote.Seq, remote.Mentions, remote.AgentID = 1, []string{"someone"}, "agent-1"
	if _, _, err := s.InsertRemote(ctx, remote); err != nil {
		t.Fatal(err)
	}
	before, err := s.Streams(ctx)
	if err != nil {
		t.Fatal(err)
	}

	boundary := stamp("n1", 10, 0)
	tomb, n, err := s.DeleteRoom(ctx, r.ID, boundary)
	if err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Errorf("purged %d messages, want 4", n)
	}
	if tomb.State != chat.RoomDeleted || tomb.Updated != boundary || tomb.Purged != boundary {
		t.Errorf("tombstone = %+v; want deleted, stamped and bounded at %s", tomb, boundary)
	}
	stored, err := s.Room(ctx, r.ID)
	if err != nil || stored.Purged != boundary || stored.State != chat.RoomDeleted {
		t.Errorf("stored record = %+v, %v; want the tombstone with its boundary", stored, err)
	}

	// Every read of the room's transcript is empty.
	if got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0); err != nil || len(got) != 0 {
		t.Errorf("Messages = %+v, %v; want none", got, err)
	}
	if got, err := s.MessagesBefore(ctx, r.ID, hlc.Stamp{}, 0); err != nil || len(got) != 0 {
		t.Errorf("MessagesBefore = %+v, %v; want none", got, err)
	}
	if got, err := s.MessagesByArrival(ctx, r.ID, 0, 0); err != nil || len(got) != 0 {
		t.Errorf("MessagesByArrival = %+v, %v; want none", got, err)
	}
	if n, err := s.CountMessages(ctx, r.ID); err != nil || n != 0 {
		t.Errorf("CountMessages = %d, %v; want 0", n, err)
	}
	if c, err := s.LatestCursor(ctx, r.ID); err != nil || !c.IsZero() {
		t.Errorf("LatestCursor = %s, %v; want the zero stamp", c, err)
	}
	// The other room is untouched.
	if got, err := s.Messages(ctx, other.ID, hlc.Stamp{}, 0); err != nil || len(got) != 1 || got[0].Text != "elsewhere" {
		t.Errorf("the other room's messages = %+v, %v", got, err)
	}

	// The streams are exactly as they were: same rows, same watermarks, and
	// the emptied rows keep their identity and stamp and nothing else.
	after, err := s.Streams(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after["n1"] != before["n1"] || after["n2"] != before["n2"] {
		t.Errorf("streams moved: %+v, were %+v", after, before)
	}
	rows, err := s.Range(ctx, "n1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("n1's stream has %d rows, want 4", len(rows))
	}
	for i, m := range rows[:3] {
		want := msg("n1", int64(i+1), 0, r.ID, "")
		if m.Seq != int64(i+1) || m.Stamp != want.Stamp || m.Room != r.ID {
			t.Errorf("row %d lost its identity: %+v", i, m)
		}
		if m.Kind != chat.KindPurged || m.Text != "" || m.Author != "" || m.AuthorKind != chat.AuthorSystem {
			t.Errorf("row %d was not emptied: %+v", i, m)
		}
	}
	if rows[3].Kind != chat.KindChat || rows[3].Text != "elsewhere" {
		t.Errorf("a row in another room was emptied: %+v", rows[3])
	}
	n2, err := s.Range(ctx, "n2", 0, 0)
	if err != nil || len(n2) != 1 {
		t.Fatalf("n2's stream = %+v, %v; want one row", n2, err)
	}
	if n2[0].Kind != chat.KindPurged || n2[0].Text != "" || n2[0].AgentID != "" || len(n2[0].Mentions) != 0 {
		t.Errorf("the replicated row was not emptied: %+v", n2[0])
	}

	if _, _, err := s.DeleteRoom(ctx, "nope", boundary); !errors.Is(err, ErrNotFound) {
		t.Errorf("deleting an unknown room: err = %v, want ErrNotFound", err)
	}
}

// A message that reaches us from behind a room's purge boundary — a peer that
// was offline for the deletion still holds it in full — is stored emptied, so
// one laggard cannot bring a destroyed transcript back a message at a time.
// One stamped after the deletion is stored as it is.
func TestInsertRemoteEmptiesAMessageFromBehindThePurge(t *testing.T) {
	s, ctx := openTest(t)
	r, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.DeleteRoom(ctx, r.ID, stamp("n1", 10, 0)); err != nil {
		t.Fatal(err)
	}

	late := msg("n2", 5, 0, r.ID, "still here")
	late.Seq = 1
	isNew, arrived, err := s.InsertRemote(ctx, late)
	if err != nil || !isNew || arrived == 0 {
		t.Fatalf("InsertRemote = %v, %d, %v; want it stored as new", isNew, arrived, err)
	}
	unaware := msg("n2", 20, 0, r.ID, "did not hear")
	unaware.Seq = 2
	if _, _, err := s.InsertRemote(ctx, unaware); err != nil {
		t.Fatal(err)
	}

	rows, err := s.Range(ctx, "n2", 0, 0)
	if err != nil || len(rows) != 2 {
		t.Fatalf("Range = %+v, %v; want both rows", rows, err)
	}
	if rows[0].Kind != chat.KindPurged || rows[0].Text != "" || rows[0].Stamp != late.Stamp {
		t.Errorf("the message from behind the boundary = %+v; want it emptied, stamp kept", rows[0])
	}
	if rows[1].Kind != chat.KindChat || rows[1].Text != "did not hear" {
		t.Errorf("the message from after the boundary = %+v; want it intact", rows[1])
	}
	streams, err := s.Streams(ctx)
	if err != nil || streams["n2"].Contiguous != 2 {
		t.Errorf("n2's stream = %+v, %v; want contiguous through 2", streams["n2"], err)
	}
	// The store hides the emptied row and nothing more; refusing to read a
	// deleted room at all is room.Service's job.
	if got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0); err != nil || len(got) != 1 || got[0].Text != "did not hear" {
		t.Errorf("the room reads %+v, %v; want only the message from after the boundary", got, err)
	}
}

// A replicated room record brings its purge boundary with it, and the boundary
// is merged by taking the later one whichever record wins on its stamp: a
// newer record without one — an edit from a build that predates the field —
// cannot take it away, and an older record carrying a later one still applies
// it. Each advance empties the messages it now covers.
func TestUpsertRoomMergesThePurgeBoundary(t *testing.T) {
	s, ctx := openTest(t)
	r, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := s.AppendLocal(ctx, msg("n1", int64(i+1), 0, r.ID, "early")); err != nil {
			t.Fatal(err)
		}
	}

	// A room deleted and recreated elsewhere arrives as a live record with a
	// boundary. This replica never saw the tombstone and purges on this.
	reborn := r
	reborn.Topic, reborn.Updated, reborn.Purged = "second life", stamp("n2", 20, 0), stamp("n2", 10, 0)
	changed, err := s.UpsertRoom(ctx, reborn)
	if err != nil || !changed {
		t.Fatalf("UpsertRoom(reborn) = %v, %v", changed, err)
	}
	if got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0); err != nil || len(got) != 0 {
		t.Errorf("after the recreated record: messages = %+v, %v; want the old transcript gone", got, err)
	}
	if stored, _ := s.Room(ctx, r.ID); stored.Purged != reborn.Purged || stored.Topic != "second life" {
		t.Errorf("stored = %+v; want the recreation with its boundary", stored)
	}

	// A newer edit with no boundary wins the edit and loses nothing.
	edit := reborn
	edit.Name, edit.Updated, edit.Purged = "salon", stamp("n3", 30, 0), hlc.Stamp{}
	if changed, err := s.UpsertRoom(ctx, edit); err != nil || !changed {
		t.Fatalf("UpsertRoom(edit) = %v, %v", changed, err)
	}
	if stored, _ := s.Room(ctx, r.ID); stored.Name != "salon" || stored.Purged != reborn.Purged {
		t.Errorf("after an edit without a boundary: %+v; want the rename and the boundary kept", stored)
	}

	// A message in between, then an older record with a later boundary: the
	// rename stands, the boundary advances, the message goes.
	if _, err := s.AppendLocal(ctx, msg("n1", 15, 0, r.ID, "between")); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Messages(ctx, r.ID, hlc.Stamp{}, 0); len(got) != 1 {
		t.Fatalf("messages before the stale record = %+v, want the one in between", got)
	}
	stale := reborn
	stale.Updated, stale.Purged = stamp("n2", 25, 0), stamp("n2", 18, 0)
	if changed, err := s.UpsertRoom(ctx, stale); err != nil || !changed {
		t.Fatalf("UpsertRoom(stale with later boundary) = %v, %v; want it to count as a change", changed, err)
	}
	stored, _ := s.Room(ctx, r.ID)
	if stored.Name != "salon" || stored.Purged != stale.Purged {
		t.Errorf("after a stale record with a later boundary: %+v; want the rename kept and the boundary taken", stored)
	}
	if got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0); err != nil || len(got) != 0 {
		t.Errorf("messages = %+v, %v; want the one in between purged", got, err)
	}

	// Older on both counts changes nothing.
	if changed, err := s.UpsertRoom(ctx, reborn); err != nil || changed {
		t.Errorf("UpsertRoom(older on both counts) = %v, %v; want no change", changed, err)
	}

	// A brand-new record arriving with a boundary purges what was already
	// held for its id — messages can precede their room on a live stream.
	if _, err := s.AppendLocal(ctx, msg("n1", 40, 0, "r-unknown", "orphan")); err != nil {
		t.Fatal(err)
	}
	fresh := chat.Room{ID: "r-unknown", Name: "late", State: chat.RoomOpen, CreatedBy: "n2",
		CreatedAt: stamp("n2", 50, 0).Time(), Updated: stamp("n2", 50, 0), Purged: stamp("n2", 45, 0)}
	if changed, err := s.UpsertRoom(ctx, fresh); err != nil || !changed {
		t.Fatalf("UpsertRoom(fresh) = %v, %v", changed, err)
	}
	if got, err := s.Messages(ctx, "r-unknown", hlc.Stamp{}, 0); err != nil || len(got) != 0 {
		t.Errorf("a message held before its room's record survived its boundary: %+v, %v", got, err)
	}
}

// Recreating a deleted room keeps the boundary the tombstone carried, so the
// record that announces the recreation also tells every other node what to
// erase. Everything after it is a new transcript.
func TestCreateRoomOverATombstoneKeepsThePurge(t *testing.T) {
	s, ctx := openTest(t)
	r, err := s.CreateRoom(ctx, "lounge", "", "n1", stamp("n1", 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendLocal(ctx, msg("n1", 1, 0, r.ID, "old")); err != nil {
		t.Fatal(err)
	}
	boundary := stamp("n1", 10, 0)
	if _, _, err := s.DeleteRoom(ctx, r.ID, boundary); err != nil {
		t.Fatal(err)
	}

	again, err := s.CreateRoom(ctx, "lounge", "again", "n1", stamp("n1", 20, 0))
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != r.ID || again.State != chat.RoomOpen || again.Topic != "again" {
		t.Errorf("recreated = %+v; want the same id, open, with the new topic", again)
	}
	if again.Purged != boundary {
		t.Errorf("recreated purged = %s, want the deletion's %s", again.Purged, boundary)
	}
	if stored, _ := s.Room(ctx, r.ID); stored.Purged != boundary {
		t.Errorf("stored purged = %s, want %s", stored.Purged, boundary)
	}
	if _, err := s.AppendLocal(ctx, msg("n1", 21, 0, r.ID, "new")); err != nil {
		t.Fatal(err)
	}
	got, err := s.Messages(ctx, r.ID, hlc.Stamp{}, 0)
	if err != nil || len(got) != 1 || got[0].Text != "new" {
		t.Errorf("the recreated room reads %+v, %v; want only the new message", got, err)
	}
	// A room that was never deleted carries no boundary at all, so two nodes
	// seeding the same name still merge their histories.
	if plain, _ := s.CreateRoom(ctx, "study", "", "n1", stamp("n1", 30, 0)); !plain.Purged.IsZero() {
		t.Errorf("a fresh room has a purge boundary: %+v", plain)
	}
}
