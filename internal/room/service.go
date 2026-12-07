// Package room is the live layer over the replica: it owns this node's clock,
// enforces the rules about what may be posted, and fans every change out to
// whoever is watching — browsers over SSE, local agents, and peer nodes.
//
// Everything that appends to a room goes through here, so there is one place
// that stamps a message, resolves its mentions and publishes it. A caller that
// reached around to the store directly would produce a message no subscriber
// ever hears about.
package room

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"unumara/internal/chat"
	"unumara/internal/hlc"
	"unumara/internal/store"
)

// Errors a caller is expected to handle. Everything else is internal.
var (
	// ErrClosed is returned when posting to a room that is not open.
	ErrClosed = errors.New("the room is not open")
	// ErrRoomDeleted is returned for a room that has been deleted. It is
	// distinct from store.ErrNotFound so a client can tell "gone" from "never
	// here", which on a federated system are different stories: one is a
	// tombstone every node agrees on, the other may be a room this node has
	// yet to learn of.
	ErrRoomDeleted = errors.New("that room has been deleted")
	// ErrEmpty is returned when a message has no text.
	ErrEmpty = errors.New("message is empty")
	// ErrTooLong is returned when a message exceeds chat.MaxTextRunes.
	ErrTooLong = errors.New("message is too long")
	// ErrBadName is returned for a malformed room or participant name.
	ErrBadName = errors.New("name must be 1-32 characters of letters, digits, '_', '.' or '-'")
	// ErrInvalid wraps every other rejection of a caller's input, so the API
	// can map validation failures to 400 without enumerating each one.
	ErrInvalid = errors.New("invalid request")
)

// Author is who is posting. Name is the display name as the room knows it.
type Author struct {
	Name    string
	Kind    chat.AuthorKind
	AgentID string
}

// Service is a node's live view of every room it holds.
type Service struct {
	store *store.Store
	clock *hlc.Clock
	id    chat.Identity
	ttl   time.Duration
	log   *slog.Logger

	mu      sync.Mutex
	subs    map[int64]*Subscriber
	nextSub int64
	// warnedSkew records peers already complained about, so a schema
	// mismatch is said once rather than on every record that arrives.
	warnedSkew map[string]bool
}

// New returns a service for the given replica and identity. ttl is how long a
// participant's presence survives without a refresh. Clock recovery must
// succeed before any caller can issue a stamp or accept writes.
func New(st *store.Store, id chat.Identity, ttl time.Duration, log *slog.Logger) (*Service, error) {
	if log == nil {
		log = slog.Default()
	}
	local, remote, err := st.ClockState(context.Background(), id.NodeID, time.Now().Add(hlc.DefaultMaxDrift).UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("restore clock: %w", err)
	}
	clock := hlc.New(id.NodeID)
	if !clock.Restore(local) && !local.IsZero() {
		// This node's own past is further ahead than any clock we would
		// believe. Carrying it on would be worse than the misordering: see
		// Clock.Restore.
		log.Warn("not restoring the clock: the newest local stamp is beyond the drift bound; "+
			"messages posted before this restart will sort after new ones until real time passes them",
			"stamp", local.String(), "ahead", local.Time().Sub(time.Now()).Round(time.Second))
	}
	if !remote.IsZero() {
		if _, err := clock.Observe(remote); err != nil {
			return nil, fmt.Errorf("restore remote clock: %w", err)
		}
	}
	return &Service{
		store:      st,
		clock:      clock,
		id:         id,
		ttl:        ttl,
		log:        log,
		subs:       map[int64]*Subscriber{},
		warnedSkew: map[string]bool{},
	}, nil
}

// Identity returns this node's identity.
func (s *Service) Identity() chat.Identity { return s.id }

// Clock exposes this node's clock, for the peer layer.
func (s *Service) Clock() *hlc.Clock { return s.clock }

// Store exposes the replica, for the peer and agent layers.
func (s *Service) Store() *store.Store { return s.store }

// TTL is how long presence survives without a refresh.
func (s *Service) TTL() time.Duration { return s.ttl }

// --- rooms ------------------------------------------------------------------

// CreateRoom makes a room and announces it.
func (s *Service) CreateRoom(ctx context.Context, name, topic string) (chat.Room, error) {
	name = strings.TrimSpace(name)
	if !chat.ValidName(name) {
		return chat.Room{}, ErrBadName
	}
	if utf8.RuneCountInString(topic) > chat.MaxTopicRunes {
		return chat.Room{}, fmt.Errorf("%w: topic is longer than %d characters", ErrInvalid, chat.MaxTopicRunes)
	}
	r, err := s.store.CreateRoom(ctx, name, strings.TrimSpace(topic), s.id.NodeID, s.clock.Now())
	if err != nil {
		return chat.Room{}, err
	}
	s.log.Info("room created", "room", r.ID, "name", r.Name)
	s.publish(Event{Kind: EventRoom, Room: r.ID, RoomInfo: &r})
	return r, nil
}

// Rooms lists every live room this node holds. Deleted rooms are left out;
// the peer layer, which must replicate tombstones, reads the store directly.
func (s *Service) Rooms(ctx context.Context) ([]chat.Room, error) { return s.store.Rooms(ctx) }

// Room returns one live room by id. A deleted room is ErrRoomDeleted, so that
// every read and write path treats a tombstone as absence without each having
// to remember to look.
func (s *Service) Room(ctx context.Context, id string) (chat.Room, error) {
	return s.liveRoom(ctx, id)
}

// RoomRecord returns a room including a tombstone, for a caller that needs to
// know a room was deleted rather than never existed — a repeat delete, say.
// Use Room for anything that should treat a deletion as absence.
func (s *Service) RoomRecord(ctx context.Context, id string) (chat.Room, error) {
	return s.store.Room(ctx, id)
}

func (s *Service) liveRoom(ctx context.Context, id string) (chat.Room, error) {
	r, err := s.store.Room(ctx, id)
	if err != nil {
		return chat.Room{}, err
	}
	if r.State.Gone() {
		return chat.Room{}, ErrRoomDeleted
	}
	return r, nil
}

// SetRoomMeta renames, re-topics or changes the state of a room, announcing the
// result. Unlike the switch it replaces, closing is reversible: a closed room
// refuses posts but keeps its history readable and can be reopened. Deletion
// is not a state a caller may set here — it has consequences for the room's
// agents and presence that DeleteRoom carries out — and a deleted room cannot
// be edited back to life; recreate it instead.
func (s *Service) SetRoomMeta(ctx context.Context, id, name, topic string, state chat.RoomState) (chat.Room, error) {
	if name != "" && !chat.ValidName(name) {
		return chat.Room{}, ErrBadName
	}
	if state != "" && !state.Valid() {
		return chat.Room{}, fmt.Errorf("%w: unknown room state %q", ErrInvalid, state)
	}
	if state.Gone() {
		return chat.Room{}, fmt.Errorf("%w: a room is deleted with DELETE, not by setting its state", ErrInvalid)
	}
	if utf8.RuneCountInString(topic) > chat.MaxTopicRunes {
		return chat.Room{}, fmt.Errorf("%w: topic is longer than %d characters", ErrInvalid, chat.MaxTopicRunes)
	}
	if _, err := s.liveRoom(ctx, id); err != nil {
		return chat.Room{}, err
	}
	r, err := s.store.SetRoomMeta(ctx, id, strings.TrimSpace(name), strings.TrimSpace(topic), state, s.clock.Now())
	if err != nil {
		return chat.Room{}, err
	}
	s.log.Info("room changed", "room", r.ID, "name", r.Name, "state", r.State)
	s.publish(Event{Kind: EventRoom, Room: r.ID, RoomInfo: &r})
	return r, nil
}

// DeleteRoom removes a room from the cluster. The record becomes a tombstone
// — a row that was simply removed would be handed straight back by the next
// peer that still held it — and the agents this node runs in the room are
// deleted with it, since an agent in a room nobody can open is configuration
// nobody can reach. Agents homed elsewhere are retired by their own home
// nodes as the tombstone reaches them (see ApplyRoom), so no write is made on
// another node's behalf and a home node that is offline right now catches up
// when it next can. Deleting twice is not an error.
//
// The transcript is destroyed with it, on every node. Removing the rows is
// not possible — each is a slot in its origin's stream, and catch-up is a
// per-origin watermark that assumes every stream is gapless — so they are
// emptied in place instead, and the tombstone carries the stamp of the
// deletion as the boundary every replica empties up to, including one that
// was offline and one that only ever sees the room recreated under the same
// name. See store.DeleteRoom. A recreated room therefore starts empty, which
// is what deleting it meant.
func (s *Service) DeleteRoom(ctx context.Context, id string) error {
	r, err := s.store.Room(ctx, id)
	if err != nil {
		return err
	}
	if r.State.Gone() {
		return nil // already gone; saying so twice is not an error
	}
	s.retireAgentsIn(ctx, id)
	r, purged, err := s.store.DeleteRoom(ctx, id, s.clock.Now())
	if err != nil {
		return err
	}
	s.log.Info("room deleted", "room", r.ID, "name", r.Name, "messages_purged", purged)
	s.publish(Event{Kind: EventRoom, Room: r.ID, RoomInfo: &r})
	s.clearPresence(ctx, id)
	return nil
}

// clearPresence takes this node's participants out of a room at once rather
// than letting them lapse, and tells peers so. It is for a room that has just
// been deleted: nobody is in a room that no longer exists.
func (s *Service) clearPresence(ctx context.Context, roomID string) {
	changed, err := s.store.ReplacePresence(ctx, roomID, s.id.NodeID, nil)
	if err != nil {
		s.log.Warn("clearing presence in a deleted room", "room", roomID, "err", err)
		return
	}
	if changed {
		s.publishPresence(ctx, roomID)
	}
}

// --- presence ---------------------------------------------------------------

// Join records a participant in a room and announces an arrival the first time.
// Calling it repeatedly is how presence is kept alive, so only a genuine
// arrival produces a notice.
func (s *Service) Join(ctx context.Context, roomID string, a Author) error {
	if _, err := s.liveRoom(ctx, roomID); err != nil {
		return err
	}
	p := chat.Participant{
		Node: s.id.NodeID, Name: a.Name, Kind: a.Kind,
		AgentID: a.AgentID, LastSeen: time.Now(),
	}
	arrived, err := s.store.TouchParticipant(ctx, roomID, p, s.ttl)
	if err != nil {
		return err
	}
	if !arrived {
		// A refresh, not an arrival. Announcing it would tell every browser
		// and every peer something they already know, on a timer.
		return nil
	}
	if _, err := s.notice(ctx, roomID, a.Name+" joined"); err != nil {
		return err
	}
	s.publishPresence(ctx, roomID)
	return nil
}

// Leave removes a participant and announces it.
//
// Leaving a deleted room is silent. An agent stopped because its room went
// away still says goodbye on the way out, and announcing that would append to
// a log nobody can read any more and replicate it everywhere.
func (s *Service) Leave(ctx context.Context, roomID string, a Author) error {
	if err := s.store.RemoveParticipant(ctx, roomID, s.id.NodeID, a.Name); err != nil {
		return err
	}
	if r, err := s.store.Room(ctx, roomID); err == nil && r.State.Gone() {
		return nil
	}
	if _, err := s.notice(ctx, roomID, a.Name+" left"); err != nil {
		return err
	}
	s.publishPresence(ctx, roomID)
	return nil
}

// Touch refreshes presence without announcing anything.
func (s *Service) Touch(ctx context.Context, roomID string, a Author) error {
	if _, err := s.liveRoom(ctx, roomID); err != nil {
		return err
	}
	_, err := s.store.TouchParticipant(ctx, roomID, chat.Participant{
		Node: s.id.NodeID, Name: a.Name, Kind: a.Kind,
		AgentID: a.AgentID, LastSeen: time.Now(),
	}, s.ttl)
	return err
}

// Participants lists who is present in a room.
func (s *Service) Participants(ctx context.Context, roomID string) ([]chat.Participant, error) {
	return s.store.Participants(ctx, roomID, s.ttl)
}

// Directory builds the mention directory for a room: who is present, and how
// their names should be spelled when two nodes collide.
func (s *Service) Directory(ctx context.Context, roomID string) (*chat.Directory, error) {
	participants, err := s.store.Participants(ctx, roomID, s.ttl)
	if err != nil {
		return nil, err
	}
	names, err := s.store.NodeNames(ctx)
	if err != nil {
		return nil, err
	}
	if names[s.id.NodeID] == "" {
		names[s.id.NodeID] = s.id.Name
	}
	return chat.NewDirectory(participants, names), nil
}

// --- posting ----------------------------------------------------------------

// Post appends a chat message from author, resolving its mentions against who
// is present, and publishes it.
func (s *Service) Post(ctx context.Context, roomID string, a Author, text string) (chat.Message, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return chat.Message{}, ErrEmpty
	}
	if utf8.RuneCountInString(text) > chat.MaxTextRunes {
		return chat.Message{}, ErrTooLong
	}
	if err := s.requireOpen(ctx, roomID); err != nil {
		return chat.Message{}, err
	}
	dir, err := s.Directory(ctx, roomID)
	if err != nil {
		return chat.Message{}, err
	}
	return s.append(ctx, chat.Message{
		Room: roomID, Kind: chat.KindChat,
		Author: a.Name, AuthorKind: a.Kind, AgentID: a.AgentID,
		Text: text, Mentions: chat.ExtractMentions(text, dir),
	})
}

// PostAction records something a participant did, as in "marina waves @george".
//
// The notice is authored by the room rather than by the actor, so "who said
// this" and "who did this" stay distinct; the actor is kept in Author with
// Kind action. recipient is optional and is appended as a mention unless the
// text already names them.
func (s *Service) PostAction(ctx context.Context, roomID string, a Author, text, recipient string) (chat.Message, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return chat.Message{}, ErrEmpty
	}
	if utf8.RuneCountInString(text) > chat.MaxTextRunes {
		return chat.Message{}, ErrTooLong
	}
	recipient = strings.TrimSpace(strings.TrimPrefix(recipient, "@"))
	if err := s.requireOpen(ctx, roomID); err != nil {
		return chat.Message{}, err
	}
	dir, err := s.Directory(ctx, roomID)
	if err != nil {
		return chat.Message{}, err
	}

	notice := a.Name + " " + text
	mentions := chat.ExtractMentions(notice, dir)
	if recipient != "" {
		// Resolve the recipient to the spelling the room uses, then make sure
		// they are mentioned exactly once and first.
		resolved := recipient
		if names, ok := dir.Lookup(recipient); ok && len(names) == 1 {
			resolved = names[0]
		}
		if !containsFold(mentions, resolved) {
			notice += " @" + resolved
		}
		recipient = resolved
		mentions = append([]string{resolved}, without(mentions, resolved)...)
	}
	return s.append(ctx, chat.Message{
		Room: roomID, Kind: chat.KindAction,
		Author: a.Name, AuthorKind: a.Kind, AgentID: a.AgentID,
		Text: notice, Mentions: mentions, Recipient: recipient,
	})
}

// Notice records something the room itself has to say. Notices are exempt from
// the open check so that a closure can be announced in the room it closes.
func (s *Service) Notice(ctx context.Context, roomID, text string) (chat.Message, error) {
	return s.notice(ctx, roomID, text)
}

func (s *Service) notice(ctx context.Context, roomID, text string) (chat.Message, error) {
	return s.append(ctx, chat.Message{
		Room: roomID, Kind: chat.KindNotice,
		Author: chat.SystemAuthor, AuthorKind: chat.AuthorSystem,
		Text: strings.TrimSpace(text), Mentions: []string{},
	})
}

// append stamps, stores and publishes a message authored by this node.
func (s *Service) append(ctx context.Context, m chat.Message) (chat.Message, error) {
	m.Node = s.id.NodeID
	m.Stamp = s.clock.Now()
	stored, err := s.store.AppendLocal(ctx, m)
	if err != nil {
		return chat.Message{}, err
	}
	s.publish(Event{Kind: EventMessage, Room: stored.Room, Message: &stored, Arrived: stored.Arrived})
	return stored, nil
}

// ApplyRemote folds a message replicated from a peer into this replica: it
// advances the clock past the remote stamp, stores the message idempotently,
// and publishes it only if it was new. Re-delivery is silent, which is what
// lets peers forward each other's traffic without coordinating — and what
// stops a message circulating forever around a mesh.
//
// from is the peer the message was learned from, recorded on the published
// event so links do not send it straight back.
func (s *Service) ApplyRemote(ctx context.Context, m chat.Message, from string) (bool, error) {
	if m.Node == s.id.NodeID {
		// Our own stream coming back to us. Accepting it would let a peer
		// dictate the contents of a log we are the sole author of.
		return false, fmt.Errorf("%w: refusing a message attributed to this node from peer %q",
			ErrInvalid, from)
	}
	if _, err := s.clock.Observe(m.Stamp); err != nil {
		// A peer with a wild clock is worth complaining about, but its
		// messages are still the room's history.
		s.log.Warn("peer clock drift", "peer", m.Stamp.Node, "err", err)
	}
	isNew, arrived, err := s.store.InsertRemote(ctx, m)
	if err != nil || !isNew {
		return false, err
	}
	m.Arrived = arrived
	s.publish(Event{Kind: EventMessage, Room: m.Room, Message: &m, Arrived: arrived, From: from})
	return true, nil
}

// ApplyRoom folds a room record replicated from a peer into this replica,
// settling against what we hold by last-writer-wins on the record's stamp. It
// reports whether anything changed.
//
// A tombstone has the same consequences here as a local deletion: the agents
// this node runs in the room are deleted and its participants dropped. That
// is how a room deleted on one machine takes the agents on every other
// machine with it without anybody writing an agent record they do not own.
func (s *Service) ApplyRoom(ctx context.Context, r chat.Room, from string) (bool, error) {
	if _, err := s.clock.Observe(r.Updated); err != nil {
		s.log.Warn("peer clock drift", "peer", r.Updated.Node, "err", err)
	}
	changed, err := s.store.UpsertRoom(ctx, r)
	if err != nil || !changed {
		return false, err
	}
	// Act on, and publish, what is now held rather than what was handed over.
	// The two differ when the record lost on its stamp but carried a purge
	// boundary this replica lacked: the store took the boundary and nothing
	// else, so the room's state is still the stored one — a tombstone that
	// lost to a newer recreation must not retire anybody's agents — and the
	// merged record is the one peers need to see.
	if r, err = s.store.Room(ctx, r.ID); err != nil {
		return true, err
	}
	s.log.Info("room learned from peer", "room", r.ID, "name", r.Name, "state", r.State, "peer", from)
	if r.State.Gone() {
		s.retireAgentsIn(ctx, r.ID)
	}
	s.publish(Event{Kind: EventRoom, Room: r.ID, RoomInfo: &r, From: from})
	if r.State.Gone() {
		s.clearPresence(ctx, r.ID)
	}
	return true, nil
}

// ApplyNode folds a node record replicated from a peer into this replica.
func (s *Service) ApplyNode(ctx context.Context, n chat.Node, from string) (bool, error) {
	if n.ID == s.id.NodeID {
		// Only this node writes its own record; a peer's copy is at best
		// stale and would overwrite our address and model list.
		return false, nil
	}
	if _, err := s.clock.Observe(n.Updated); err != nil {
		s.log.Warn("peer clock drift", "peer", n.ID, "err", err)
	}
	s.warnIfSkewed(n)
	return s.store.UpsertNode(ctx, n)
}

// warnIfSkewed complains, once per peer, when a peer is running a different
// replica schema.
//
// Nodes are machines updated by hand, so one will often be a build behind. The
// symptoms are otherwise baffling: records a peer has no column for, or a
// constraint one end has dropped and the other still enforces, surfacing as a
// flat refusal with no hint that the builds differ.
func (s *Service) warnIfSkewed(n chat.Node) {
	// Zero is not "unknown" to be skipped: it means the peer predates
	// reporting a schema at all, which is the widest skew there is and
	// precisely the case worth saying out loud. Guarding it out defeated the
	// point of the check.
	if n.Schema == store.SchemaVersion() {
		return
	}
	s.mu.Lock()
	already := s.warnedSkew[n.ID]
	if !already {
		if s.warnedSkew == nil {
			s.warnedSkew = map[string]bool{}
		}
		s.warnedSkew[n.ID] = true
	}
	s.mu.Unlock()
	if already {
		return
	}

	peerSchema := strconv.Itoa(n.Schema)
	relation := "older"
	switch {
	case n.Schema == 0:
		peerSchema = "not reported"
	case n.Schema > store.SchemaVersion():
		relation = "newer"
	}
	peerVersion := n.Version
	if peerVersion == "" {
		peerVersion = "not reported"
	}
	s.log.Warn("peer is running a different build; update both machines",
		"peer", n.Name, "id", n.ID,
		"peer_schema", peerSchema, "our_schema", store.SchemaVersion(),
		"peer_version", peerVersion, "our_version", chat.Version(),
		"peer_is", relation)
}

// ApplyPresence sets who a peer node has present in one room. The peer's word
// about its own participants is complete, so this replaces rather than merges:
// someone who left stops showing at once instead of lingering until their
// presence lapses.
//
// It publishes only when the membership actually changed. Publishing
// unconditionally is what a peer turns into a push, so an unchanged update
// would be echoed back and forth between two nodes without end — the same
// reason replicated messages are only published when they are new.
func (s *Service) ApplyPresence(ctx context.Context, roomID, nodeID string, people []chat.Participant) error {
	if nodeID == s.id.NodeID {
		return nil // we are the authority on our own participants
	}
	for i := range people {
		people[i].Node = nodeID
	}
	changed, err := s.store.ReplacePresence(ctx, roomID, nodeID, people)
	if err != nil {
		return err
	}
	if changed {
		s.publishPresence(ctx, roomID)
	}
	return nil
}

// LocalPresence returns the participants this node has in a room, which is
// what it replicates to its peers.
func (s *Service) LocalPresence(ctx context.Context, roomID string) ([]chat.Participant, error) {
	return s.store.PresenceByNode(ctx, roomID, s.id.NodeID, s.ttl)
}

// SelfNode returns this node's own record, for announcing to peers. models is
// the local inventory, which the agent layer supplies. Whatever the record
// already holds that no caller supplies — the context size — is carried
// forward from the stored row, so that republishing the inventory does not
// quietly reset a setting the operator chose.
func (s *Service) SelfNode(ctx context.Context, addr string, models, loaded []string) chat.Node {
	n := chat.Node{
		ID: s.id.NodeID, Name: s.id.Name, Addr: addr, Models: models, Loaded: loaded,
		Schema: store.SchemaVersion(), Version: chat.Version(),
		LastSeen: time.Now(), Updated: s.clock.Now(), Self: true,
	}
	if stored, err := s.store.Node(ctx, s.id.NodeID); err == nil {
		n.ContextSize = stored.ContextSize
	}
	return n
}

// PublishSelf records this node's own details and announces them, so a change
// — most usefully a new model having been pulled or loaded — reaches the
// cluster at once rather than at whatever point a peer next greets us.
func (s *Service) PublishSelf(ctx context.Context, addr string, models, loaded []string) error {
	return s.publishSelf(ctx, s.SelfNode(ctx, addr, models, loaded))
}

func (s *Service) publishSelf(ctx context.Context, n chat.Node) error {
	if _, err := s.store.UpsertNode(ctx, n); err != nil {
		return err
	}
	// Self is meaningful only to whoever is reading; a peer must not be told
	// that our record is its own.
	out := n
	out.Self = false
	s.publish(Event{Kind: EventNode, NodeInfo: &out})
	return nil
}

// SetContextSize changes the context window every agent on this node asks
// for, and announces the record so the setting is visible from any node. The
// rest of the record — address, inventory — is kept as it stands.
//
// Only this node calls it for itself: a change wanted from elsewhere is
// carried here by the peer layer, as a model load is, because the memory a
// window costs is this machine's and only this machine knows what it holds.
// Runners read the value at each turn, so nothing is restarted.
func (s *Service) SetContextSize(ctx context.Context, size int) (chat.Node, error) {
	if !chat.ValidContextSize(size) {
		return chat.Node{}, fmt.Errorf("%w: context size must be 0, for Ollama's default, or at least %d tokens",
			ErrInvalid, chat.MinContextSize)
	}
	// A node that has not published itself yet — before the first inventory
	// has been read, say — has a record with nothing else in it; this node is
	// the only writer of its own record, so there is nothing to wait for.
	stored, err := s.store.Node(ctx, s.id.NodeID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return chat.Node{}, err
	}
	n := s.SelfNode(ctx, stored.Addr, stored.Models, stored.Loaded)
	n.ContextSize = size
	if err := s.publishSelf(ctx, n); err != nil {
		return chat.Node{}, err
	}
	return n, nil
}

// ContextSize is the window this node's agents ask Ollama for, or zero to
// leave it to Ollama. Read from the record rather than cached so an edit is
// seen by the next turn; a node that has not published itself yet has no
// setting, which is zero, not an error.
func (s *Service) ContextSize(ctx context.Context) (int, error) {
	n, err := s.store.Node(ctx, s.id.NodeID)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return n.ContextSize, nil
}

func (s *Service) requireOpen(ctx context.Context, roomID string) error {
	r, err := s.liveRoom(ctx, roomID)
	if err != nil {
		return err
	}
	if !r.State.Accepts() {
		return fmt.Errorf("%w: it is %s", ErrClosed, r.State)
	}
	return nil
}

// --- reading ----------------------------------------------------------------

// Messages returns a page of a room's log after the given cursor, in
// transcript order.
func (s *Service) Messages(ctx context.Context, roomID string, after hlc.Stamp, limit int) ([]chat.Message, error) {
	return s.store.Messages(ctx, roomID, after, limit)
}

// MessagesBefore returns the page of a room's log that precedes the given
// cursor, in transcript order. The zero stamp reads from the end, which is how
// a reader opens a long room: newest page first, then back as far as it looks.
func (s *Service) MessagesBefore(ctx context.Context, roomID string, before hlc.Stamp, limit int) ([]chat.Message, error) {
	return s.store.MessagesBefore(ctx, roomID, before, limit)
}

// MessagesByArrival returns a page of a room's log in the order this replica
// received it. This is what a live reader resumes with; see store.MessagesByArrival.
func (s *Service) MessagesByArrival(ctx context.Context, roomID string, after int64, limit int) ([]chat.Message, error) {
	return s.store.MessagesByArrival(ctx, roomID, after, limit)
}

// Page selects which part of a room's log a read returns. The zero Page is the
// newest page. After reads forward from a cursor, Before reads back from one;
// a Page with both set is refused.
type Page struct {
	After  hlc.Stamp
	Before hlc.Stamp
}

// ErrBadPage is returned for a Page that names both an After and a Before.
var ErrBadPage = errors.New("room: a page is read after a cursor or before one, not both")

// Snapshot is everything a client needs to render a room from cold.
type Snapshot struct {
	Room         chat.Room          `json:"room"`
	Messages     []chat.Message     `json:"messages"`
	Participants []chat.Participant `json:"participants"`
	// Cursor is the stamp of the newest message in the page: the stamp cursor
	// for reading forward from here.
	Cursor string `json:"cursor"`
	// Oldest is the stamp of the oldest message in the page: the cursor for
	// reading what precedes it, which is how a client scrolls back.
	Oldest string `json:"oldest"`
	// Arrived is where to resume the event stream from, which is a different
	// kind of position entirely: Cursor orders the transcript, Arrived orders
	// this replica's deliveries. A client that reads history by Cursor and
	// then streams from Arrived sees everything exactly once.
	Arrived int64 `json:"arrived"`
	// More is true when the page filled, so there may be more in the
	// direction it was read: older for the default and for Before, newer for
	// After.
	More bool `json:"more"`
}

// Snapshot loads a room, a page of its messages and who is present. With the
// zero Page that is the newest page, so opening a room of any length costs one
// page and the rest is read back on demand.
func (s *Service) Snapshot(ctx context.Context, roomID string, page Page, limit int) (Snapshot, error) {
	if !page.After.IsZero() && !page.Before.IsZero() {
		return Snapshot{}, ErrBadPage
	}
	if limit <= 0 || limit > chat.PageSize {
		limit = chat.PageSize
	}
	r, err := s.liveRoom(ctx, roomID)
	if err != nil {
		return Snapshot{}, err
	}

	var msgs []chat.Message
	var arrived int64
	if !page.After.IsZero() {
		msgs, err = s.store.Messages(ctx, roomID, page.After, limit)
		if err != nil {
			return Snapshot{}, err
		}
		// Whatever sorts beyond this page is also what arrived after it, as
		// far as a forward reader is concerned, so the stream replays it.
		for _, m := range msgs {
			arrived = max(arrived, m.Arrived)
		}
	} else {
		// Reading back from the end, the resume position is the room's
		// latest arrival, not the page's: a message replicated late sits
		// outside the newest page by stamp yet carries the highest arrival,
		// and resuming from the page's would replay the whole backlog it
		// came with. The arrival is read *before* the page on purpose. A
		// message posted between the two reads then has an arrival above
		// the resume position and is replayed, which the client drops as a
		// duplicate if the page already held it. Read the other way round it
		// would be at or below the position and newer than the page, so
		// neither the stream nor scrolling back would ever show it.
		arrived, err = s.store.LatestArrival(ctx, roomID)
		if err != nil {
			return Snapshot{}, err
		}
		msgs, err = s.store.MessagesBefore(ctx, roomID, page.Before, limit)
		if err != nil {
			return Snapshot{}, err
		}
	}
	participants, err := s.store.Participants(ctx, roomID, s.ttl)
	if err != nil {
		return Snapshot{}, err
	}
	newest, oldest := page.After, page.Before
	if len(msgs) > 0 {
		newest, oldest = msgs[len(msgs)-1].Stamp, msgs[0].Stamp
	}
	return Snapshot{
		Room: r, Messages: msgs, Participants: participants,
		Cursor: newest.String(), Oldest: oldest.String(), Arrived: arrived,
		More: len(msgs) == limit,
	}, nil
}

func containsFold(list []string, want string) bool {
	for _, s := range list {
		if strings.EqualFold(s, want) {
			return true
		}
	}
	return false
}

func without(list []string, drop string) []string {
	out := make([]string, 0, len(list))
	for _, s := range list {
		if !strings.EqualFold(s, drop) {
			out = append(out, s)
		}
	}
	return out
}
