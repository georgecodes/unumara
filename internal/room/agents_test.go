package room

import (
	"errors"
	"strings"
	"testing"

	"chatagents/internal/store"
)

// An agent is moved between rooms by changing its record, which is the same
// write as any other edit and so is replicated and proxied the same way. The
// supervisor on its home node does the leaving and joining; here the record
// has to be right and the change announced.
func TestMovingAnAgentChangesItsRoom(t *testing.T) {
	s, ctx := newTest(t)
	lounge := mustRoom(t, s, ctx, "lounge")
	study := mustRoom(t, s, ctx, "study")

	persona := "A grumpy lighthouse keeper."
	a, err := s.CreateAgent(ctx, AgentSpec{
		Room: lounge.ID, Name: "marina", Model: "qwen3.5:4b", Persona: &persona,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Peer links and the supervisor listen cluster-wide; a browser watching
	// the destination listens to that room alone. Both must hear a move.
	all := s.Subscribe("")
	defer all.Close()
	dest := s.Subscribe(study.ID)
	defer dest.Close()

	moved, err := s.UpdateAgent(ctx, a.ID, AgentSpec{Room: study.ID})
	if err != nil {
		t.Fatal(err)
	}
	if moved.Room != study.ID {
		t.Fatalf("room = %q, want %q", moved.Room, study.ID)
	}
	// Only the room changed.
	if moved.ID != a.ID || moved.Home != a.Home || moved.Name != "marina" ||
		moved.Model != "qwen3.5:4b" || moved.Persona != persona || !moved.Enabled {
		t.Errorf("moving changed something else: before %+v, after %+v", a, moved)
	}
	if moved.Updated.Compare(a.Updated) <= 0 {
		t.Error("the record's stamp did not advance, so peers would keep the old room")
	}

	for name, sub := range map[string]*Subscriber{"cluster-wide": all, "destination": dest} {
		evs := drain(sub)
		if len(evs) != 1 || evs[0].Kind != EventAgent || evs[0].Room != study.ID ||
			evs[0].AgentInfo == nil || evs[0].AgentInfo.Room != study.ID {
			t.Errorf("%s subscriber: events = %+v, want one agent event for the new room", name, evs)
		}
	}

	got, err := s.Agent(ctx, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Room != study.ID {
		t.Errorf("stored room = %q, want %q", got.Room, study.ID)
	}
	here, err := s.AgentsHere(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(here) != 1 || here[0].Room != study.ID {
		t.Errorf("this node's agents = %+v; the supervisor reconciles against this", here)
	}
}

// A room this node has never heard of is refused, and the refusal says which
// room: on a proxied move it is the home node that could not find it, and a
// bare "not found" would leave the operator guessing whether the agent, the
// room or the node was missing.
func TestMovingAnAgentToAnUnknownRoomSaysWhichRoom(t *testing.T) {
	s, ctx := newTest(t)
	lounge := mustRoom(t, s, ctx, "lounge")

	a, err := s.CreateAgent(ctx, AgentSpec{Room: lounge.ID, Name: "marina", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}

	_, err = s.UpdateAgent(ctx, a.ID, AgentSpec{Room: "no-such-room"})
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if !strings.Contains(err.Error(), "no-such-room") {
		t.Errorf("err = %q; it should name the room", err)
	}

	// Nothing was written, so the agent is where it was.
	got, err := s.Agent(ctx, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Room != lounge.ID {
		t.Errorf("a failed move changed the room to %q", got.Room)
	}
	if got.Updated != a.Updated {
		t.Error("a failed move advanced the record's stamp")
	}
}
