package chat

import (
	"slices"
	"testing"
)

var nodeNames = map[string]string{"n1": "studio", "n2": "barn"}

func people(spec ...[2]string) []Participant {
	out := make([]Participant, 0, len(spec))
	for _, s := range spec {
		out = append(out, Participant{Node: s[0], Name: s[1], Kind: AuthorHuman})
	}
	return out
}

func TestExtractMentionsSingleNode(t *testing.T) {
	d := NewDirectory(people([2]string{"n1", "alice"}, [2]string{"n1", "bob"}, [2]string{"n1", "marina"}), nodeNames)

	for _, tc := range []struct {
		name string
		text string
		want []string
	}{
		{"plain", "@bob hello", []string{"bob"}},
		{"case insensitive, canonical spelling wins", "@BOB hello", []string{"bob"}},
		{"mid sentence", "I think @alice is right", []string{"alice"}},
		{"several, in order", "@bob and @alice, thoughts?", []string{"bob", "alice"}},
		{"no repeats", "@bob @bob @BOB", []string{"bob"}},
		{"trailing full stop is punctuation", "ask @bob.", []string{"bob"}},
		{"trailing dash is punctuation", "@alice- what now", []string{"alice"}},
		{"glued to a word is not a mention", "email bob@alice now", nil},
		{"no mentions", "nothing to see here", nil},
		{"unknown name kept as typed", "@nobody are you there", []string{"nobody"}},
		{"unknown name loses punctuation", "@nobody.", []string{"nobody"}},
		{"bare at sign", "costs 5 @ each", nil},
		{"leading mention at start of text", "@marina?", []string{"marina"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ExtractMentions(tc.text, d)
			if len(tc.want) == 0 && len(got) == 0 {
				return
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("ExtractMentions(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

// A name present on one node only is shown and matched bare.
func TestDirectoryLeavesUniqueNamesBare(t *testing.T) {
	ps := people([2]string{"n1", "alice"}, [2]string{"n2", "bob"})
	d := NewDirectory(ps, nodeNames)

	if got := d.Display(ps[0]); got != "alice" {
		t.Errorf("Display(alice@studio) = %q, want %q", got, "alice")
	}
	if got := ExtractMentions("@alice hi", d); !slices.Equal(got, []string{"alice"}) {
		t.Errorf("bare mention = %v, want [alice]", got)
	}
	// The qualified spelling still resolves, to the same bare display name.
	if got := ExtractMentions("@alice@studio hi", d); !slices.Equal(got, []string{"alice"}) {
		t.Errorf("qualified mention = %v, want [alice]", got)
	}
}

// The case the old single-table design could not express: the same name on two
// machines at once.
func TestDirectoryQualifiesCollidingNames(t *testing.T) {
	ps := people([2]string{"n1", "alice"}, [2]string{"n2", "alice"}, [2]string{"n1", "bob"})
	d := NewDirectory(ps, nodeNames)

	if got := d.Display(ps[0]); got != "alice@studio" {
		t.Errorf("Display(alice on n1) = %q, want %q", got, "alice@studio")
	}
	if got := d.Display(ps[1]); got != "alice@barn" {
		t.Errorf("Display(alice on n2) = %q, want %q", got, "alice@barn")
	}
	if got := d.Display(ps[2]); got != "bob" {
		t.Errorf("Display(bob) = %q, want bare %q", got, "bob")
	}

	// Qualified addresses exactly one.
	if got := ExtractMentions("@alice@barn only you", d); !slices.Equal(got, []string{"alice@barn"}) {
		t.Errorf("qualified mention = %v, want [alice@barn]", got)
	}
	// Bare addresses both, deterministically ordered.
	got := ExtractMentions("@alice either of you", d)
	if !slices.Equal(got, []string{"alice@barn", "alice@studio"}) {
		t.Errorf("ambiguous mention = %v, want both alices sorted", got)
	}
}

// Node id works as a qualifier too, so a mention survives a node being renamed
// and an unknown node never breaks resolution.
func TestDirectoryAcceptsNodeIDAsQualifier(t *testing.T) {
	ps := people([2]string{"n1", "alice"}, [2]string{"n2", "alice"})
	d := NewDirectory(ps, nodeNames)

	if got := ExtractMentions("@alice@n2 hello", d); !slices.Equal(got, []string{"alice@barn"}) {
		t.Errorf("mention by node id = %v, want [alice@barn]", got)
	}
}

func TestDirectoryFallsBackToNodeIDWhenNameUnknown(t *testing.T) {
	ps := people([2]string{"n1", "alice"}, [2]string{"n9", "alice"})
	d := NewDirectory(ps, nodeNames) // n9 is not in nodeNames

	if got := d.Display(ps[1]); got != "alice@n9" {
		t.Errorf("Display = %q, want %q", got, "alice@n9")
	}
}

func TestExtractMentionsToleratesNilDirectory(t *testing.T) {
	if got := ExtractMentions("@bob hello", nil); !slices.Equal(got, []string{"bob"}) {
		t.Errorf("got %v, want [bob] kept as typed", got)
	}
}

func TestDisplayFallsBackForAbsentParticipant(t *testing.T) {
	d := NewDirectory(people([2]string{"n1", "alice"}), nodeNames)
	gone := Participant{Node: "n2", Name: "departed"}
	if got := d.Display(gone); got != "departed" {
		t.Errorf("Display of unknown participant = %q, want %q", got, "departed")
	}
}

func TestAddresses(t *testing.T) {
	m := Message{Mentions: []string{"alice", "bob@barn"}}
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"alice", true},
		{"ALICE", true},
		{"bob@barn", true},
		{"bob", false},
		{"carol", false},
		{"", false},
	} {
		if got := Addresses(m, tc.name); got != tc.want {
			t.Errorf("Addresses(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRoomStateValidity(t *testing.T) {
	for _, s := range []RoomState{RoomOpen, RoomClosed, RoomArchived} {
		if !s.Valid() {
			t.Errorf("%q should be valid", s)
		}
	}
	for _, s := range []RoomState{"", "ended", "OPEN"} {
		if RoomState(s).Valid() {
			t.Errorf("%q should not be valid", s)
		}
	}
	if !RoomOpen.Accepts() {
		t.Error("an open room should accept messages")
	}
	for _, s := range []RoomState{RoomClosed, RoomArchived} {
		if s.Accepts() {
			t.Errorf("%q should not accept messages", s)
		}
	}
}

func TestValidName(t *testing.T) {
	for _, s := range []string{"a", "alice", "A_b.c-d", "0123456789012345678901234567890a"} {
		if !ValidName(s) {
			t.Errorf("%q should be a valid name", s)
		}
	}
	for _, s := range []string{"", " ", "al ice", "alice@barn", "0123456789012345678901234567890ab", "héllo"} {
		if ValidName(s) {
			t.Errorf("%q should not be a valid name", s)
		}
	}
}
