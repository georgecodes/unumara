package peer

import (
	"context"
	"time"

	"chatagents/internal/room"
)

func presenceInterval(ttl time.Duration) time.Duration {
	return max(time.Millisecond, min(peerHeartbeat, ttl/3))
}

// Presence refreshes travel directly on each link, without publishing room
// events. This keeps timestamps alive even when membership does not change,
// without turning a received heartbeat into another heartbeat to every peer.
// Empty lists matter too: they clear participants whose local presence expired.
func presenceEnvelopes(ctx context.Context, svc *room.Service) ([]Envelope, error) {
	rooms, err := svc.Rooms(ctx)
	if err != nil {
		return nil, err
	}
	batch := make([]Envelope, 0, len(rooms))
	for _, rm := range rooms {
		people, err := svc.LocalPresence(ctx, rm.ID)
		if err != nil {
			return nil, err
		}
		batch = append(batch, Envelope{Kind: KindPresence, Presence: &PresenceState{
			Node: svc.Identity().NodeID, Room: rm.ID, Participants: people,
		}})
	}
	return batch, nil
}
