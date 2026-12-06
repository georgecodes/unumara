package peer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"chatagents/internal/room"
)

const (
	// minBackoff and maxBackoff bound the retry delay after a link fails. A
	// node restarting should be picked up quickly; one that is switched off
	// should not be hammered.
	minBackoff = 500 * time.Millisecond
	maxBackoff = 30 * time.Second
	// pushCoalesce is how long a link waits to gather more changes before
	// sending. A burst of agent chatter then travels as one request instead of
	// one per message.
	pushCoalesce = 50 * time.Millisecond
	// pushBatch caps how many envelopes go in one push.
	pushBatch = 100
	// dialTimeout bounds the short request/response calls. The event stream
	// deliberately has no timeout: it is meant to stay open.
	dialTimeout = 15 * time.Second
)

// Link is one node's outbound connection to a peer: it greets, catches up,
// then runs a pull and a push at once until something breaks.
//
// Both ends of a pair usually dial each other, so most changes cross twice and
// are stored once. That redundancy is the point — a link that only one side can
// establish still carries traffic in both directions — and the cost is bounded
// by links declining to send a change back to the peer they learned it from.
type Link struct {
	mgr  *Manager
	addr string
	http *http.Client

	mu        sync.Mutex
	nodeID    string
	connected bool
	lastErr   string
	// secured records whether the last greeting arrived over TLS, so a link
	// running in the clear inside an otherwise secured cluster can be named.
	secured bool
}

func newLink(mgr *Manager, addr string) *Link {
	return &Link{mgr: mgr, addr: addr, http: mgr.client}
}

func (l *Link) status() Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Status{
		Addr: l.addr, Node: l.nodeID, Connected: l.connected,
		LastError: l.lastErr, Secured: l.secured,
	}
}

func (l *Link) setErr(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.connected = false
	if err != nil {
		l.lastErr = err.Error()
	}
}

// run keeps the link alive until the context is cancelled.
func (l *Link) run(ctx context.Context) {
	backoff := minBackoff
	// failures counts consecutive failures, so the reason a link is down is
	// said out loud the first time and then only occasionally. Logging it at
	// debug left a broken cluster almost silent at the default level, which is
	// precisely when an operator most needs to be told why.
	failures := 0
	for {
		if ctx.Err() != nil {
			return
		}
		err := l.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			l.setErr(err)
			failures++
			switch {
			case failures == 1:
				l.mgr.log.Warn("peer link down", "addr", l.addr, "err", err)
			case failures%20 == 0:
				l.mgr.log.Warn("peer link still down", "addr", l.addr,
					"attempts", failures, "err", err)
			default:
				l.mgr.log.Debug("peer link down", "addr", l.addr, "err", err)
			}
		} else {
			failures = 0
		}

		// Jitter so that a cluster restarting does not have every node
		// reconnecting to every other in lockstep.
		wait := backoff + rand.N(backoff/2+time.Millisecond)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		backoff = min(backoff*2, maxBackoff)
		if err == nil {
			backoff = minBackoff // a clean end means the peer is reachable
		}
	}
}

// session runs one connection's worth of work: greet, catch up, then pull and
// push concurrently until either direction fails.
func (l *Link) session(ctx context.Context) error {
	hello, err := l.hello(ctx)
	if err != nil {
		return fmt.Errorf("hello: %w", err)
	}
	peerID := hello.Node.ID
	if peerID == "" {
		return errors.New("peer did not identify itself")
	}
	if peerID == l.mgr.svc.Identity().NodeID {
		// Gossip led us back to ourselves. Nothing to do, and retrying is
		// pointless, so sit out until the manager is stopped.
		l.mgr.log.Debug("peer address is this node; ignoring", "addr", l.addr)
		<-ctx.Done()
		return ctx.Err()
	}
	if !l.mgr.claimNode(peerID, l.addr) {
		// Another address is already serving this node. Wait rather than give
		// up: if that link dies, this one takes over.
		return fmt.Errorf("peer %s is already linked by another address", peerID)
	}
	defer l.mgr.releaseNode(peerID, l.addr)

	l.mu.Lock()
	l.nodeID = peerID
	l.mu.Unlock()

	// A secured node reaching a peer in the clear is the upgrade path, and it
	// works — but silently, which is the wrong way round for the one link in
	// the cluster that is still replayable. Say so once per session.
	if l.mgr.Secure() && !l.secured {
		l.mgr.log.Warn("peer link is NOT encrypted; this node's cluster key is "+
			"sent in plaintext to it. Update that machine and drop -peer-insecure there.",
			"addr", l.addr, "node", hello.Node.Name)
	}

	// Subscribe in both directions before catching up, not inside pull and
	// push below.
	//
	// Catch-up is watermark-driven and covers everything the peer is missing
	// *as of now*; the subscriptions cover everything after. Starting one
	// afterwards leaves a window in between where a message is in neither —
	// too new for the batch that was just built and too old for a subscriber
	// that did not exist yet — and nothing ever goes back for it: the link is
	// healthy, so there is no reconnect to redo the catch-up, and the backoff
	// would put one half a minute away in any case.
	//
	// The push side's subscription is ours, so it is simply made first. The
	// pull side's subscription lives on the peer and is created when it
	// receives our GET for its event stream, so that request has to be
	// answered — headers back, which the handler sends only after it has
	// subscribed — before we ask it for the catch-up batch. Both gaps have
	// bitten: the first lost messages pushed between peers, the second was
	// usually masked by the peer dialling back and so only showed as a flaky
	// test. When only one side can dial, it is the whole story.
	//
	// The same reasoning governs the browser's event stream, where the
	// subscription likewise opens before the backfill is read.
	outgoing := l.mgr.svc.SubscribeBuffered("", peerSubBuffer)
	defer outgoing.Close()

	// Pull and push share a context so either failing ends the session and
	// the next attempt starts again from a fresh greeting and catch-up.
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	incoming, err := l.openStream(sessionCtx)
	if err != nil {
		return fmt.Errorf("events: %w", err)
	}
	defer incoming.Close()

	if err := l.catchUp(ctx, peerID); err != nil {
		return fmt.Errorf("catch up: %w", err)
	}
	if err := l.pushCatchUp(ctx, hello, peerID); err != nil {
		return fmt.Errorf("push catch up: %w", err)
	}

	l.mu.Lock()
	l.connected = true
	l.lastErr = ""
	l.mu.Unlock()
	l.mgr.log.Info("peer linked", "addr", l.addr, "node", hello.Node.Name, "id", peerID)

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer cancel()
		errs <- l.pull(sessionCtx, incoming, peerID)
	}()
	go func() {
		defer wg.Done()
		defer cancel()
		errs <- l.push(sessionCtx, outgoing, peerID)
	}()
	wg.Wait()

	l.mu.Lock()
	l.connected = false
	l.mu.Unlock()

	close(errs)
	for err := range errs {
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	}
	return nil
}

// hello exchanges greetings, applying what the peer tells us.
func (l *Link) hello(ctx context.Context) (Hello, error) {
	reqCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	// Tombstones included, or a deleted room comes back from any peer that
	// still holds it live.
	rooms, err := l.mgr.svc.Store().RoomsAll(reqCtx)
	if err != nil {
		return Hello{}, err
	}
	streams, err := l.mgr.svc.Store().Streams(reqCtx)
	if err != nil {
		return Hello{}, err
	}
	models, loaded := l.mgr.Inventory()
	mine := Hello{
		Node:    l.mgr.svc.SelfNode(reqCtx, l.mgr.addr, models, loaded),
		Peers:   l.mgr.Known(),
		Rooms:   rooms,
		Streams: streams,
	}

	var theirs Hello
	certNode, err := l.callWithPeer(reqCtx, "/peer/hello", mine, &theirs, maxPeerBody)
	if err != nil {
		return Hello{}, err
	}
	l.mu.Lock()
	l.secured = certNode != ""
	l.mu.Unlock()
	// On a secured link the greeting must agree with the certificate. Without
	// this the TLS identity and the application identity are two unrelated
	// claims, and a member of the cluster could answer for any node it liked.
	if certNode != "" && theirs.Node.ID != "" && certNode != theirs.Node.ID {
		return Hello{}, fmt.Errorf(
			"peer at %s presented a certificate for node %s but claims to be %s",
			l.addr, certNode, theirs.Node.ID)
	}

	// Apply their side before returning, so the rest of the session already
	// knows about their rooms and the peers they can see.
	if theirs.Node.ID != "" {
		if _, err := l.mgr.svc.ApplyNode(reqCtx, theirs.Node, theirs.Node.ID); err != nil {
			l.mgr.log.Warn("applying peer node record", "addr", l.addr, "err", err)
		}
	}
	for _, rm := range theirs.Rooms {
		if _, err := l.mgr.svc.ApplyRoom(reqCtx, rm, theirs.Node.ID); err != nil {
			l.mgr.log.Warn("applying peer room", "addr", l.addr, "room", rm.ID, "err", err)
		}
	}
	l.mgr.Learn(theirs.Node.Addr)
	for _, addr := range theirs.Peers {
		l.mgr.Learn(addr)
	}
	return theirs, nil
}

// catchUp pulls batches until the peer has nothing more we lack.
func (l *Link) catchUp(ctx context.Context, peerID string) error {
	for round := 0; ; round++ {
		reqCtx, cancel := context.WithTimeout(ctx, dialTimeout)
		streams, err := l.mgr.svc.Store().Streams(reqCtx)
		if err != nil {
			cancel()
			return err
		}
		have := make(map[string]int64, len(streams)+1)
		for node, st := range streams {
			have[node] = st.Contiguous
		}
		// Never ask for our own stream. We are its sole author and refuse
		// every entry of it from a peer, so a peer holding more of it than
		// we do — a replica restored from an old backup, say — would offer
		// the same refused batch every round and the link would never come
		// up. An older peer does not know to leave it out, so say so here.
		have[l.mgr.svc.Identity().NodeID] = math.MaxInt64

		var res SyncResponse
		err = l.callUncapped(reqCtx, "/peer/sync", SyncRequest{Have: have, Limit: syncLimit}, &res)
		cancel()
		if err != nil {
			return err
		}

		applied := l.applyBatch(ctx, res.Envelopes, peerID)
		if applied > 0 {
			l.mgr.log.Info("caught up from peer", "addr", l.addr, "new", applied, "round", round)
		}
		if !res.More {
			return nil
		}
		// A peer that keeps saying "more" while giving us nothing new would
		// otherwise spin here.
		if applied == 0 {
			return errors.New("peer reports more history but catch-up made no progress")
		}
	}
}

// pushCatchUp sends what the greeting says the peer lacks. A live push alone
// misses everything written before its subscription, including during a split
// when this is the only node able to dial. Metadata and tombstones go too.
func (l *Link) pushCatchUp(ctx context.Context, hello Hello, peerID string) error {
	have := make(map[string]int64, len(hello.Streams)+1)
	for origin, st := range hello.Streams {
		have[origin] = st.Contiguous
	}
	// The peer's own stream is not ours to give back; see catchUp.
	have[peerID] = math.MaxInt64
	for round := 0; ; round++ {
		// Metadata has no watermark, so it travels once: with the first
		// batch. Repeating it every round would push the whole set of
		// rooms, agents and tombstones once per 200 messages of backlog.
		res, err := syncBatch(ctx, l.mgr.svc, have, syncLimit, round == 0)
		if err != nil {
			return err
		}
		if err := l.sendBatch(ctx, res.Envelopes); err != nil {
			return err
		}
		advanced := false
		for _, env := range res.Envelopes {
			if env.Message != nil && env.Message.Seq > have[env.Message.Node] {
				have[env.Message.Node] = env.Message.Seq
				advanced = true
			}
		}
		if !res.More {
			return nil
		}
		// The mirror of the guard in catchUp: a batch that reports more to
		// come but moved no watermark would have us re-pushing the same
		// thing to the peer as fast as it could answer.
		if !advanced {
			return errors.New("more history to push but the batch made no progress")
		}
	}
}

func (l *Link) sendBatch(ctx context.Context, batch []Envelope) error {
	for len(batch) > 0 {
		n := min(pushBatch, len(batch))
		reqCtx, cancel := context.WithTimeout(ctx, dialTimeout)
		err := l.call(reqCtx, "/peer/push", batch[:n], nil)
		cancel()
		if err != nil {
			return err
		}
		batch = batch[n:]
	}
	return nil
}

// openStream opens the peer's event stream and returns its body once the peer
// has answered, which it does only after subscribing to its own events. From
// that moment on every change at the peer is on its way to us, whether or not
// anyone is reading yet.
//
// Nothing is read here. The caller catches up first and reads afterwards; what
// the peer sends in the meantime waits in the peer's subscriber buffer and the
// connection. A peer busy enough to overflow that buffer cuts the stream off as
// lagged, which ends the session and starts it again from a fresh catch-up —
// the same recovery the push side relies on, and watermark-driven, so nothing
// is missed by it.
func (l *Link) openStream(ctx context.Context) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		l.addr+"/peer/events?node="+l.mgr.svc.Identity().NodeID, nil)
	if err != nil {
		return nil, err
	}
	l.authorise(req)
	resp, err := l.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("peer events: %s", resp.Status)
	}
	return resp.Body, nil
}

// pull reads the peer's event stream and applies what arrives. The stream is
// opened by the caller, before catch-up, so that nothing published at the peer
// in between falls into a gap; see session.
func (l *Link) pull(ctx context.Context, stream io.Reader, peerID string) error {
	// Frames are small; a generous but bounded buffer stops a malformed peer
	// from growing this without limit.
	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for scanner.Scan() {
		line := scanner.Text()
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue // comment, event name, or blank separator
		}
		var env Envelope
		if err := json.Unmarshal([]byte(data), &env); err != nil {
			l.mgr.log.Warn("undecodable peer envelope", "addr", l.addr, "err", err)
			continue
		}
		l.applyBatch(ctx, []Envelope{env}, peerID)
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return errors.New("peer closed the event stream")
}

// push sends this node's changes to the peer as they happen. The subscription
// is created by the caller, before catch-up, so that nothing published here in
// between falls into a gap; see session.
func (l *Link) push(ctx context.Context, sub *room.Subscriber, peerID string) error {
	ticker := time.NewTicker(presenceInterval(l.mgr.svc.TTL()))
	defer ticker.Stop()
	for {
		batch, ok := l.collect(ctx, sub, peerID, ticker.C)
		if !ok {
			if sub.Lagged() {
				// We could not keep up with our own room while pushing;
				// ending the session forces a fresh catch-up, which is
				// watermark-driven and so cannot miss anything.
				return errors.New("push fell behind; resyncing")
			}
			return ctx.Err()
		}
		if len(batch) == 0 {
			continue
		}
		err := l.sendBatch(ctx, batch)
		if err != nil {
			return fmt.Errorf("push: %w", err)
		}
	}
}

// collect waits for one change then gathers any others that follow closely, so
// a burst travels as a single request. It reports false when the subscription
// or the context has ended.
func (l *Link) collect(ctx context.Context, sub *room.Subscriber, peerID string, refresh <-chan time.Time) ([]Envelope, bool) {
	var batch []Envelope
	add := func(ev room.Event) {
		if echoesTo(ev, peerID) {
			return // came from this peer, or it wrote it; sending it back is pure waste
		}
		if env, ok := envelopeForEvent(l.mgr.svc, ev); ok {
			batch = append(batch, env)
		}
	}

	select {
	case <-ctx.Done():
		return nil, false
	case <-sub.Done():
		return nil, false
	case <-refresh:
		batch, err := presenceEnvelopes(ctx, l.mgr.svc)
		if err != nil {
			l.mgr.log.Warn("reading local presence", "err", err)
			return nil, false
		}
		return batch, true
	case ev := <-sub.Events():
		add(ev)
	}

	timer := time.NewTimer(pushCoalesce)
	defer timer.Stop()
	for len(batch) < pushBatch {
		select {
		case <-ctx.Done():
			return batch, len(batch) > 0
		case <-timer.C:
			return batch, true
		case <-sub.Done():
			return batch, len(batch) > 0
		case ev := <-sub.Events():
			add(ev)
		}
	}
	return batch, true
}

func (l *Link) applyBatch(ctx context.Context, batch []Envelope, peerID string) int {
	applied := 0
	for _, env := range batch {
		ok, err := applyEnvelope(ctx, l.mgr, env, peerID)
		if err != nil {
			l.mgr.log.Warn("applying peer envelope", "addr", l.addr, "kind", env.Kind, "err", err)
			continue
		}
		if ok {
			applied++
		}
	}
	return applied
}

// call makes one JSON request to the peer.
func (l *Link) call(ctx context.Context, path string, body, out any) error {
	_, err := l.callWithPeer(ctx, path, body, out, maxPeerBody)
	return err
}

// callUncapped is call without the limit on the reply. A sync reply carries
// every room, node, agent and template record the peer holds, tombstones
// included, in one piece: that set has no watermark to page it by. Reading it
// through a cap would truncate a replica with enough deleted records behind it
// and the link could then never come up at all. The peer has authenticated
// with the cluster key by this point, so the cap was guarding against a
// misbehaving member rather than a stranger.
func (l *Link) callUncapped(ctx context.Context, path string, body, out any) error {
	_, err := l.callWithPeer(ctx, path, body, out, 0)
	return err
}

// callWithPeer is call, additionally reporting the node id the peer's
// certificate asserted — empty on an unsecured link, where there is none.
// maxReply bounds the reply body; zero reads it whole.
func (l *Link) callWithPeer(ctx context.Context, path string, body, out any, maxReply int64) (string, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.addr+path, bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	l.authorise(req)

	resp, err := l.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	certNode := certifiedNode(resp.TLS)
	var reply io.Reader = resp.Body
	if maxReply > 0 {
		reply = io.LimitReader(resp.Body, maxReply)
	}
	data, err := io.ReadAll(reply)
	if err != nil {
		return certNode, err
	}
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(data))
		if resp.StatusCode == http.StatusForbidden {
			// Worth saying plainly: a mismatched cluster key looks like a
			// network fault otherwise, and the symptom is a silent cluster.
			return certNode, fmt.Errorf("peer refused the cluster key (%s); check -cluster-key matches", resp.Status)
		}
		return certNode, fmt.Errorf("peer %s: %s: %s", path, resp.Status, msg)
	}
	if out != nil && len(data) > 0 {
		return certNode, json.Unmarshal(data, out)
	}
	return certNode, nil
}

// certifiedNode reads the node id from a completed handshake's peer
// certificate, or "" when the connection was not secured.
func certifiedNode(state *tls.ConnectionState) string {
	if state == nil || len(state.PeerCertificates) == 0 {
		return ""
	}
	id, err := NodeIDFromCert(state.PeerCertificates[0])
	if err != nil {
		return ""
	}
	return id
}

func (l *Link) authorise(req *http.Request) {
	req.Header.Set("Authorization", "Bearer "+l.mgr.key)
	req.Header.Set(HeaderNode, l.mgr.svc.Identity().NodeID)
}
