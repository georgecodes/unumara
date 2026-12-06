package peer

import (
	"context"
	"fmt"

	"chatagents/internal/chat"
	"chatagents/internal/room"
)

// applyEnvelope folds one replicated item into the local replica, reporting
// whether it was new. Both sides of a link use this: what arrives pushed and
// what arrives pulled are the same thing and must be treated identically.
func applyEnvelope(ctx context.Context, mgr *Manager, env Envelope, from string) (bool, error) {
	svc := mgr.svc
	switch env.Kind {
	case KindMessage:
		if env.Message == nil {
			return false, fmt.Errorf("message envelope carries no message")
		}
		return svc.ApplyRemote(ctx, *env.Message, from)
	case KindRoom:
		if env.Room == nil {
			return false, fmt.Errorf("room envelope carries no room")
		}
		return svc.ApplyRoom(ctx, *env.Room, from)
	case KindNode:
		if env.Node == nil {
			return false, fmt.Errorf("node envelope carries no node")
		}
		// A node record is also a peer address we may not have tried yet.
		mgr.Learn(env.Node.Addr)
		return svc.ApplyNode(ctx, *env.Node, from)
	case KindPresence:
		if env.Presence == nil {
			return false, fmt.Errorf("presence envelope carries no presence")
		}
		if err := svc.ApplyPresence(ctx, env.Presence.Room, env.Presence.Node, env.Presence.Participants); err != nil {
			return false, err
		}
		return true, nil
	case KindAgent:
		if env.Agent == nil {
			return false, fmt.Errorf("agent envelope carries no agent")
		}
		return svc.ApplyAgent(ctx, *env.Agent, from)
	case KindTemplate:
		if env.Template == nil {
			return false, fmt.Errorf("template envelope carries no template")
		}
		return svc.ApplyTemplate(ctx, *env.Template, from)
	case KindPrompt:
		if env.Prompt == nil {
			return false, fmt.Errorf("prompt envelope carries no prompt")
		}
		return svc.ApplyPrompt(ctx, *env.Prompt, from)
	}
	return false, fmt.Errorf("unknown envelope kind %q", env.Kind)
}

// echoesTo reports whether sending ev to the given peer would only hand it
// something it already holds. Both live senders — the event stream a peer
// pulls (Handler.handleEvents) and the push a link makes (Link.collect) — ask
// this before forwarding, so the two paths cannot drift apart.
//
// Two cases. The change came from that peer, so sending it back is a wasted
// round trip that dedup would quietly absorb. Or the change is a message that
// peer authored: the author is the sole writer of its own stream and refuses
// every entry of it from anyone else (Service.ApplyRemote), so a message this
// node learned from a third node must not be relayed back to where it was
// written. The From check alone lets that through, because From names the
// relay, not the author — in a three-node mesh a message bravo wrote reaches
// charlie via alpha, and charlie would push it on to bravo, which refuses it
// and logs a warning for every message it ever wrote. Catch-up has the same
// rule, in pushCatchUp and handleSync; this is its live-path twin.
func echoesTo(ev room.Event, peer string) bool {
	if peer == "" {
		return false
	}
	if ev.From == peer {
		return true
	}
	return ev.Kind == room.EventMessage && ev.Message != nil && ev.Message.Node == peer
}

// envelopeForEvent turns a local change into something worth replicating,
// reporting false for events that are purely local concerns.
func envelopeForEvent(svc *room.Service, ev room.Event) (Envelope, bool) {
	switch ev.Kind {
	case room.EventMessage:
		if ev.Message == nil {
			return Envelope{}, false
		}
		return Envelope{Kind: KindMessage, Message: ev.Message}, true

	case room.EventRoom:
		if ev.RoomInfo == nil {
			return Envelope{}, false
		}
		return Envelope{Kind: KindRoom, Room: ev.RoomInfo}, true

	case room.EventAgent:
		if ev.AgentInfo == nil {
			return Envelope{}, false
		}
		return Envelope{Kind: KindAgent, Agent: ev.AgentInfo}, true

	case room.EventTemplate:
		if ev.TemplateInfo == nil {
			return Envelope{}, false
		}
		return Envelope{Kind: KindTemplate, Template: ev.TemplateInfo}, true

	case room.EventPrompt:
		if ev.PromptInfo == nil {
			return Envelope{}, false
		}
		return Envelope{Kind: KindPrompt, Prompt: ev.PromptInfo}, true

	case room.EventNode:
		if ev.NodeInfo == nil {
			return Envelope{}, false
		}
		return Envelope{Kind: KindNode, Node: ev.NodeInfo}, true

	case room.EventPresence:
		// A presence event carries the whole room, other nodes' participants
		// included. A node may only speak for its own, so the list is narrowed
		// before it goes out — otherwise two nodes would each assert the
		// other's membership and a departure would never settle.
		self := svc.Identity().NodeID
		ours := []chat.Participant{}
		for _, p := range ev.Participants {
			if p.Node == self {
				ours = append(ours, p)
			}
		}
		return Envelope{Kind: KindPresence, Presence: &PresenceState{
			Node: self, Room: ev.Room, Participants: ours,
		}}, true

	case room.EventDraft:
		// Deliberately not replicated. A draft has no (node, seq) identity
		// and the whole replication model assumes entries are final, so it
		// would need a second class of event in the protocol and a token's
		// worth of traffic for every token generated. Watching a remote agent
		// compose is a possible later move; local-only is the cheap first one.
		return Envelope{}, false
	}
	return Envelope{}, false
}
