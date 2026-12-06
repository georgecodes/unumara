package peer

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"unumara/internal/room"
)

const (
	// maxPeerBody caps peer request bodies and decoded responses.
	maxPeerBody = 8 << 20
	// syncLimit bounds messages per catch-up batch. Metadata is additional,
	// so a growing set of rooms or tombstones cannot starve the history.
	syncLimit = 200
	// peerHeartbeat keeps an idle link from being mistaken for a dead one.
	peerHeartbeat = 15 * time.Second
	// peerSubBuffer is how far behind a peer stream may fall before it is cut
	// off. It is generous compared with a browser's: a peer catching up after
	// a netsplit legitimately has a lot to take in, and cutting it off means
	// another full sync.
	peerSubBuffer = 1024
)

// Handler serves the node-to-node protocol under /peer/.
type Handler struct {
	svc *room.Service
	// key is the shared cluster secret. Every node in a cluster has the same
	// one, and it is the only thing standing between a room and anyone who can
	// reach the port.
	key  string
	addr string
	log  *slog.Logger
	// secure requires every caller to present a certificate issued by the
	// cluster CA, which is what makes the key unreplayable: a party without
	// it cannot complete a handshake, so it never sees the key at all.
	secure bool
	peers  *Manager
	mux    *http.ServeMux
}

// NewHandler returns the peer-facing HTTP handler. addr is how this node
// advertises itself to others.
func NewHandler(svc *room.Service, mgr *Manager, key, addr string, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	h := &Handler{
		svc: svc, key: key, addr: addr, log: log,
		secure: mgr.Secure(), peers: mgr, mux: http.NewServeMux(),
	}
	h.mux.HandleFunc("POST /peer/hello", h.handleHello)
	h.mux.HandleFunc("POST /peer/sync", h.handleSync)
	h.mux.HandleFunc("POST /peer/push", h.handlePush)
	h.mux.HandleFunc("POST /peer/agents", h.handleAgentWrite)
	h.mux.HandleFunc("POST /peer/models", h.handleModelWrite)
	h.mux.HandleFunc("GET /peer/events", h.handleEvents)
	h.mux.HandleFunc("/peer/", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no such peer endpoint", http.StatusNotFound)
	})
	return h
}

// ServeHTTP authenticates every peer request before dispatching it.
//
// Two checks, and they are not redundant. The certificate proves the caller
// holds the cluster key without the key being sent, and tells us which node it
// is. The bearer token is still required so that a cluster running in the clear
// is no weaker than it was.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.secure {
		if _, err := certifiedCaller(r); err != nil {
			h.log.Warn("peer request without a verified certificate",
				"path", r.URL.Path, "from", r.RemoteAddr, "err", err)
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
	}
	if !h.authorised(r) {
		h.log.Warn("peer request rejected", "path", r.URL.Path, "from", r.RemoteAddr)
		// Deliberately unhelpful: a caller without the key learns only that
		// it was refused, not whether the key was wrong or absent.
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	h.mux.ServeHTTP(w, r)
}

// certifiedCaller returns the node id the caller's verified client
// certificate asserts.
func certifiedCaller(r *http.Request) (string, error) {
	if r.TLS == nil {
		return "", errors.New("connection is not secured")
	}
	// VerifiedChains rather than PeerCertificates: the former is only
	// populated once the chain has been checked against the cluster CA, so
	// reading it means the identity has been proved rather than merely
	// offered.
	if len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		return "", ErrNoPeerCert
	}
	return NodeIDFromCert(r.TLS.VerifiedChains[0][0])
}

// authorised compares the presented secret in constant time, so a wrong key
// cannot be discovered a byte at a time by timing the reply.
func (h *Handler) authorised(r *http.Request) bool {
	presented, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	presented = strings.TrimSpace(presented)
	if h.key == "" || presented == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(presented), []byte(h.key)) == 1
}

// handleHello answers a greeting with our own, and treats the greeting as a
// source of peers to dial.
func (h *Handler) handleHello(w http.ResponseWriter, r *http.Request) {
	var in Hello
	if !decode(w, r, &in) {
		return
	}
	h.absorbHello(r, in)

	out, err := h.greeting(r)
	if err != nil {
		h.log.Error("building hello", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, out)
}

// absorbHello records what a greeting told us: the peer's record, the rooms it
// holds, and the addresses it knows.
func (h *Handler) absorbHello(r *http.Request, in Hello) {
	ctx := r.Context()
	if in.Node.ID != "" {
		if _, err := h.svc.ApplyNode(ctx, in.Node, in.Node.ID); err != nil {
			h.log.Warn("applying a peer's node record", "peer", in.Node.ID, "err", err)
		}
	}
	for _, rm := range in.Rooms {
		if _, err := h.svc.ApplyRoom(ctx, rm, in.Node.ID); err != nil {
			h.log.Warn("applying a peer's room", "room", rm.ID, "err", err)
		}
	}
	if h.peers != nil {
		h.peers.Learn(in.Node.Addr)
		for _, addr := range in.Peers {
			h.peers.Learn(addr)
		}
	}
}

// greeting builds this node's side of a hello.
func (h *Handler) greeting(r *http.Request) (Hello, error) {
	ctx := r.Context()
	// Tombstones included, for the same reason as agents below: a deleted
	// room left out of the greeting is resurrected by whichever peer still
	// holds it live.
	rooms, err := h.svc.Store().RoomsAll(ctx)
	if err != nil {
		return Hello{}, err
	}
	streams, err := h.svc.Store().Streams(ctx)
	if err != nil {
		return Hello{}, err
	}
	var known []string
	if h.peers != nil {
		known = h.peers.Known()
	}
	models, loaded := h.peers.Inventory()
	return Hello{
		Node:    h.svc.SelfNode(ctx, h.addr, models, loaded),
		Peers:   known,
		Rooms:   rooms,
		Streams: streams,
	}, nil
}

// handleSync answers a catch-up request with what the caller lacks.
func (h *Handler) handleSync(w http.ResponseWriter, r *http.Request) {
	var req SyncRequest
	if !decode(w, r, &req) {
		return
	}
	limit := req.Limit
	if limit <= 0 || limit > syncLimit {
		limit = syncLimit
	}

	// Never offer a node its own stream. It is the sole author of that log
	// and refuses every entry, so the batch would be rejected whole and the
	// round would make no progress.
	if req.Have == nil {
		req.Have = map[string]int64{}
	}
	if id := peerID(r); id != "" {
		req.Have[id] = math.MaxInt64
	}
	res, err := h.catchUp(r, req.Have, limit)
	if err != nil {
		h.log.Error("building sync batch", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, res)
}

// catchUp collects messages the caller is missing from every origin we hold.
//
// It walks each origin's stream from the caller's watermark, which is why a
// node's own log must be gapless: one number per origin is enough to describe
// what a peer has, however it arrived.
func (h *Handler) catchUp(r *http.Request, have map[string]int64, limit int) (SyncResponse, error) {
	return syncBatch(r.Context(), h.svc, have, limit, true)
}

// syncBatch is shared by pull and push catch-up. The wire format stays the
// same, including for a peer that can accept connections but cannot dial back.
//
// Metadata — rooms, nodes, agents, templates, prompts, presence — has no watermark, so
// it goes whole: a pull includes it in every reply, since the caller cannot say
// what it already holds, and the push side sends it with its first batch only.
func syncBatch(ctx context.Context, svc *room.Service, have map[string]int64, limit int, metadata bool) (SyncResponse, error) {
	ours, err := svc.Store().Streams(ctx)
	if err != nil {
		return SyncResponse{}, err
	}

	res := SyncResponse{Envelopes: []Envelope{}}
	if metadata {
		if res.Envelopes, err = appendMetadata(ctx, svc, res.Envelopes); err != nil {
			return SyncResponse{}, err
		}
	}

	remaining := limit
	for origin, stream := range ours {
		from := have[origin]
		if from >= stream.Contiguous {
			continue
		}
		if remaining <= 0 {
			res.More = true
			break
		}
		// Only offer the contiguous prefix. Advancing a push watermark past
		// a local hole would skip it when the missing message finally arrives.
		count := min(remaining, int(stream.Contiguous-from))
		msgs, err := svc.Store().Range(ctx, origin, from, count)
		if err != nil {
			return SyncResponse{}, err
		}
		for i := range msgs {
			res.Envelopes = append(res.Envelopes, Envelope{Kind: KindMessage, Message: &msgs[i]})
		}
		remaining -= len(msgs)
		if stream.Contiguous > from+int64(len(msgs)) {
			res.More = true
		}
	}

	// Presence last: it is soft state, and a peer that has not caught up on
	// messages has no use for who is in a room yet.
	if metadata && !res.More {
		if res.Envelopes, err = appendPresence(ctx, svc, res.Envelopes); err != nil {
			return SyncResponse{}, err
		}
	}
	return res, nil
}

// appendMetadata adds every record this replica holds, tombstones included.
//
// Rooms first: a message for a room the caller has never heard of is of little
// use to it, and room records are few. Tombstones of every kind go too: a
// deleted record that was simply omitted would be handed straight back by
// whichever peer still held the live one.
func appendMetadata(ctx context.Context, svc *room.Service, envs []Envelope) ([]Envelope, error) {
	rooms, err := svc.Store().RoomsAll(ctx)
	if err != nil {
		return nil, err
	}
	for i := range rooms {
		envs = append(envs, Envelope{Kind: KindRoom, Room: &rooms[i]})
	}
	nodes, err := svc.Store().Nodes(ctx)
	if err != nil {
		return nil, err
	}
	for i := range nodes {
		n := nodes[i]
		n.Self = false // meaningful only to whoever served it
		envs = append(envs, Envelope{Kind: KindNode, Node: &n})
	}
	agents, err := svc.Store().AgentsAll(ctx)
	if err != nil {
		return nil, err
	}
	for i := range agents {
		envs = append(envs, Envelope{Kind: KindAgent, Agent: &agents[i]})
	}
	templates, err := svc.Store().TemplatesAll(ctx)
	if err != nil {
		return nil, err
	}
	for i := range templates {
		envs = append(envs, Envelope{Kind: KindTemplate, Template: &templates[i]})
	}
	prompts, err := svc.Store().PromptsAll(ctx)
	if err != nil {
		return nil, err
	}
	for i := range prompts {
		envs = append(envs, Envelope{Kind: KindPrompt, Prompt: &prompts[i]})
	}
	return envs, nil
}

// appendPresence adds who this node has in each live room.
func appendPresence(ctx context.Context, svc *room.Service, envs []Envelope) ([]Envelope, error) {
	rooms, err := svc.Store().RoomsAll(ctx)
	if err != nil {
		return nil, err
	}
	for _, rm := range rooms {
		if rm.State.Gone() {
			continue // nobody is in a deleted room
		}
		people, err := svc.LocalPresence(ctx, rm.ID)
		if err != nil {
			return nil, err
		}
		envs = append(envs, Envelope{
			Kind: KindPresence,
			Presence: &PresenceState{
				Node: svc.Identity().NodeID, Room: rm.ID, Participants: people,
			},
		})
	}
	return envs, nil
}

// handlePush applies envelopes a peer sent us.
func (h *Handler) handlePush(w http.ResponseWriter, r *http.Request) {
	var batch []Envelope
	if !decode(w, r, &batch) {
		return
	}
	from := peerID(r)
	applied := 0
	for _, env := range batch {
		ok, err := applyEnvelope(r.Context(), h.peers, env, from)
		if err != nil {
			// One unusable item must not cost the peer the rest of the batch.
			h.log.Warn("applying a pushed envelope", "kind", env.Kind, "peer", from, "err", err)
			continue
		}
		if ok {
			applied++
		}
	}
	writeJSON(w, map[string]int{"applied": applied})
}

// handleEvents streams this node's changes to a peer as they happen.
//
// Unlike the browser stream there is no backfill: a peer catches up through
// sync, which is watermark-driven and therefore exact, and listens here for
// what comes next. Mixing the two would mean sending history twice. What makes
// that split safe is the order the peer does things in — it opens this stream
// *first* and asks for its catch-up batch only once the headers are back — so
// the subscription below must exist before the response status is written.
// Subscribing after the flush would reopen the gap the peer is relying on
// this to close; see Link.session.
func (h *Handler) handleEvents(w http.ResponseWriter, r *http.Request) {
	peer := peerID(r)
	sub := h.svc.SubscribeBuffered("", peerSubBuffer)
	defer sub.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	rc.Flush()
	h.log.Info("peer stream opened", "peer", peer, "from", r.RemoteAddr)
	defer func() { h.log.Info("peer stream closed", "peer", peer) }()

	ticker := time.NewTicker(presenceInterval(h.svc.TTL()))
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			batch, err := presenceEnvelopes(r.Context(), h.svc)
			if err != nil {
				// Ending the stream makes the peer reconnect and catch up,
				// rather than letting our participants quietly expire there.
				// Say why, or the only trace is a link flapping at the far end.
				h.log.Warn("reading local presence for the peer stream", "peer", peer, "err", err)
				return
			}
			for _, env := range batch {
				body, err := json.Marshal(env)
				if err != nil {
					return
				}
				if _, err := fmt.Fprintf(w, "event: envelope\ndata: %s\n\n", body); err != nil {
					return
				}
			}
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			rc.Flush()
		case <-sub.Done():
			if sub.Lagged() {
				// The peer must re-sync; ending the stream makes its link
				// reconnect, which starts with exactly that.
				h.log.Warn("peer stream fell behind; forcing a resync", "peer", peer)
			}
			return
		case ev := <-sub.Events():
			// Never send a change straight back to where it came from, nor a
			// message back to the node that wrote it; see echoesTo.
			if echoesTo(ev, peer) {
				continue
			}
			env, ok := envelopeForEvent(h.svc, ev)
			if !ok {
				continue
			}
			body, err := json.Marshal(env)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "event: envelope\ndata: %s\n\n", body); err != nil {
				return
			}
			rc.Flush()
		}
	}
}

// peerID reads the caller's node id.
//
// A verified certificate is preferred, because that id was proved rather than
// asserted. The header is the fallback for an unsecured cluster, where it is
// advisory: it only decides which changes not to echo straight back, so a
// caller lying about it wastes its own bandwidth and nothing else.
func peerID(r *http.Request) string {
	if id, err := certifiedCaller(r); err == nil && id != "" {
		return id
	}
	if id := r.Header.Get(HeaderNode); id != "" {
		return id
	}
	return r.URL.Query().Get("node")
}

// HeaderNode carries the calling node's id on peer requests. It keeps the
// project's old name because an older build reads exactly this header, and a
// renamed one would make a mixed cluster echo changes back to their source
// until every machine was updated.
const HeaderNode = "X-Chatagents-Node"

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxPeerBody)
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Default().Warn("writing peer response", "err", err)
	}
}
