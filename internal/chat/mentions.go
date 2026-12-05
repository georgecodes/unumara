package chat

import (
	"regexp"
	"slices"
	"strings"
)

// mentionRe matches an @mention that is not glued to a preceding word. The
// optional second half is the node qualifier, so both "@alice" and
// "@alice@barn" are recognised.
var mentionRe = regexp.MustCompile(`(?:^|[^A-Za-z0-9_.@-])@([A-Za-z0-9_.-]{1,32}(?:@[A-Za-z0-9_.-]{1,32})?)`)

// Directory resolves mention text against the people present in a room.
//
// Names are only unique within a node, so two machines can each have an
// "alice". The directory decides how each participant is displayed — bare when
// the name is unambiguous across the room, qualified as "alice@barn" when it is
// not — and resolves either spelling back to that display name.
type Directory struct {
	// display maps a lowercased lookup key to the canonical display name.
	// Both the bare and the qualified spelling are keys, except that a bare
	// name shared by several nodes is held in ambiguous instead.
	display map[string]string
	// ambiguous maps a lowercased bare name shared by more than one node to
	// every display name it could mean.
	ambiguous map[string][]string
	// names maps a participant's (node, lowercased name) to its display name.
	names map[participantKey]string
}

type participantKey struct {
	node string
	name string
}

// NewDirectory builds a directory for the given participants. nodeNames maps a
// node id to its operator-facing name and supplies the qualifier; a node
// missing from it is qualified by its id instead, which is ugly but never
// wrong.
func NewDirectory(participants []Participant, nodeNames map[string]string) *Directory {
	d := &Directory{
		display:   make(map[string]string, len(participants)),
		ambiguous: map[string][]string{},
		names:     make(map[participantKey]string, len(participants)),
	}

	// Which nodes hold each bare name decides whether it needs qualifying.
	nodesByName := map[string]map[string]bool{}
	for _, p := range participants {
		key := strings.ToLower(p.Name)
		if nodesByName[key] == nil {
			nodesByName[key] = map[string]bool{}
		}
		nodesByName[key][p.Node] = true
	}

	for _, p := range participants {
		bare := strings.ToLower(p.Name)
		qualifier := nodeNames[p.Node]
		if qualifier == "" {
			qualifier = p.Node
		}
		shown := p.Name
		if len(nodesByName[bare]) > 1 {
			shown = p.Name + "@" + qualifier
		}
		d.names[participantKey{p.Node, bare}] = shown

		// The qualified spelling always resolves, so someone can address a
		// specific alice even when the bare name happens to be unique.
		d.display[strings.ToLower(p.Name+"@"+qualifier)] = shown
		d.display[strings.ToLower(p.Name+"@"+p.Node)] = shown

		if len(nodesByName[bare]) > 1 {
			d.ambiguous[bare] = append(d.ambiguous[bare], shown)
			continue
		}
		d.display[bare] = shown
	}
	// Keep the ambiguous expansion deterministic whatever order the
	// participants arrived in, so two nodes record the same mention list.
	for _, names := range d.ambiguous {
		slices.Sort(names)
	}
	return d
}

// Display returns how a participant's name should be shown in this room.
func (d *Directory) Display(p Participant) string {
	if s, ok := d.names[participantKey{p.Node, strings.ToLower(p.Name)}]; ok {
		return s
	}
	return p.Name
}

// Lookup resolves one mention token to the display names it addresses. A bare
// name held by several nodes addresses all of them: the writer who meant just
// one should have qualified it. An unknown token resolves to nothing.
func (d *Directory) Lookup(token string) ([]string, bool) {
	key := strings.ToLower(strings.TrimPrefix(token, "@"))
	if shown, ok := d.display[key]; ok {
		return []string{shown}, true
	}
	if shown, ok := d.ambiguous[key]; ok {
		return shown, true
	}
	return nil, false
}

// ExtractMentions returns the display names addressed in text, in order of
// first appearance and without repeats.
//
// Resolution is case-insensitive, so "@ALICE" is recorded as "alice", and
// trailing '.' or '-' that turns out to be sentence punctuation rather than
// part of a name is peeled off. A token matching nobody present is kept as
// typed, minus that punctuation: the room may well know who was meant even
// when the server does not, and a departed participant should not have their
// name silently rewritten.
func ExtractMentions(text string, d *Directory) []string {
	if d == nil {
		d = NewDirectory(nil, nil)
	}
	out := []string{}
	seen := map[string]bool{}
	add := func(name string) {
		key := strings.ToLower(name)
		if name == "" || seen[key] {
			return
		}
		seen[key] = true
		out = append(out, name)
	}

	for _, m := range mentionRe.FindAllStringSubmatch(text, -1) {
		token := m[1]
		names, ok := resolve(token, d)
		if !ok {
			add(strings.TrimRight(token, ".-"))
			continue
		}
		for _, n := range names {
			add(n)
		}
	}
	return out
}

// resolve tries the token, then progressively shorter prefixes, dropping
// trailing '.' and '-' that are probably punctuation.
func resolve(token string, d *Directory) ([]string, bool) {
	for t := token; t != ""; t = t[:len(t)-1] {
		if names, ok := d.Lookup(t); ok {
			return names, true
		}
		if !strings.HasSuffix(t, ".") && !strings.HasSuffix(t, "-") {
			break
		}
	}
	return nil, false
}

// Addresses reports whether the message mentions the given display name.
func Addresses(m Message, name string) bool {
	for _, mention := range m.Mentions {
		if strings.EqualFold(mention, name) {
			return true
		}
	}
	return false
}
