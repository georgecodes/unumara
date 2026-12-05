package hlc

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// frozen returns a time source the test drives by hand.
func frozen(t time.Time) (func() time.Time, func(d time.Duration), func(time.Time)) {
	var mu sync.Mutex
	now := t
	return func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}, func(d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			now = now.Add(d)
		}, func(to time.Time) {
			mu.Lock()
			defer mu.Unlock()
			now = to
		}
}

var epoch = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

func TestNowStrictlyIncreasingWhileClockStands(t *testing.T) {
	now, _, _ := frozen(epoch)
	c := NewWithClock("aaaa", now)

	prev := c.Now()
	for i := range 100 {
		got := c.Now()
		if !prev.Before(got) {
			t.Fatalf("stamp %d: %s does not sort after %s", i, got, prev)
		}
		prev = got
	}
	if prev.Logical != 100 {
		t.Errorf("logical counter = %d, want 100", prev.Logical)
	}
}

// A wall clock that jumps backwards (ntp correction, VM suspend) must not let a
// node issue a stamp that sorts before one it has already issued.
func TestNowSurvivesClockGoingBackwards(t *testing.T) {
	now, _, set := frozen(epoch)
	c := NewWithClock("aaaa", now)

	first := c.Now()
	set(epoch.Add(-time.Hour))
	second := c.Now()

	if !first.Before(second) {
		t.Fatalf("after clock went back, %s does not sort after %s", second, first)
	}
}

func TestNowResetsLogicalWhenTimeMovesOn(t *testing.T) {
	now, advance, _ := frozen(epoch)
	c := NewWithClock("aaaa", now)

	c.Now()
	c.Now()
	if got := c.Peek().Logical; got != 1 {
		t.Fatalf("logical = %d, want 1", got)
	}
	advance(time.Second)
	if got := c.Now(); got.Logical != 0 {
		t.Errorf("logical = %d after time advanced, want 0", got.Logical)
	}
}

// The core guarantee: whatever a node says after seeing a message sorts after
// that message, even when the sender's clock is ahead of the receiver's.
func TestObserveEnforcesCausalityAcrossSkew(t *testing.T) {
	for _, skew := range []time.Duration{-time.Minute, 0, time.Minute} {
		t.Run(skew.String(), func(t *testing.T) {
			nowA, _, _ := frozen(epoch.Add(skew))
			nowB, _, _ := frozen(epoch)
			a := NewWithClock("aaaa", nowA)
			b := NewWithClock("bbbb", nowB)

			sent := a.Now()
			if _, err := b.Observe(sent); err != nil {
				t.Fatalf("observe: %v", err)
			}
			reply := b.Now()

			if !sent.Before(reply) {
				t.Errorf("reply %s does not sort after the message %s it answers", reply, sent)
			}
		})
	}
}

func TestObserveIsIdempotentlySafe(t *testing.T) {
	now, _, _ := frozen(epoch)
	c := NewWithClock("bbbb", now)
	remote := Stamp{Wall: epoch.UnixMilli(), Logical: 7, Node: "aaaa"}

	first, err := c.Observe(remote)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	second, err := c.Observe(remote)
	if err != nil {
		t.Fatalf("observe again: %v", err)
	}
	if !first.Before(second) {
		t.Errorf("re-observing went backwards: %s then %s", first, second)
	}
	if !remote.Before(first) {
		t.Errorf("%s does not sort after observed %s", first, remote)
	}
}

func TestObserveRejectsWildDrift(t *testing.T) {
	now, _, _ := frozen(epoch)
	c := NewWithClock("bbbb", now)
	c.Now()

	bogus := Stamp{Wall: epoch.Add(72 * time.Hour).UnixMilli(), Node: "aaaa"}
	got, err := c.Observe(bogus)
	if !errors.Is(err, ErrDrift) {
		t.Fatalf("err = %v, want ErrDrift", err)
	}
	if got.Wall >= bogus.Wall {
		t.Errorf("adopted the bogus wall clock: got %s", got)
	}
	// The clock must still be usable, and still moving forwards.
	if next := c.Now(); !got.Before(next) {
		t.Errorf("clock stalled after drift: %s then %s", got, next)
	}
}

func TestObserveAcceptsDriftWithinBound(t *testing.T) {
	now, _, _ := frozen(epoch)
	c := NewWithClock("bbbb", now)

	ahead := Stamp{Wall: epoch.Add(time.Minute).UnixMilli(), Node: "aaaa"}
	got, err := c.Observe(ahead)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	if got.Wall != ahead.Wall {
		t.Errorf("wall = %d, want the remote's %d", got.Wall, ahead.Wall)
	}
}

// Every node must sort the merged log identically, with no shared state.
func TestOrderConvergesAcrossNodes(t *testing.T) {
	nowA, advanceA, _ := frozen(epoch)
	nowB, _, _ := frozen(epoch.Add(-90 * time.Second)) // B's clock lags
	a := NewWithClock("aaaa", nowA)
	b := NewWithClock("bbbb", nowB)

	// A speaks, B sees it and replies, A sees the reply and speaks again,
	// while B also says something concurrently without having seen it.
	var log []Stamp
	m1 := a.Now()
	log = append(log, m1)

	if _, err := b.Observe(m1); err != nil {
		t.Fatal(err)
	}
	m2 := b.Now()
	log = append(log, m2)

	advanceA(10 * time.Millisecond)
	if _, err := a.Observe(m2); err != nil {
		t.Fatal(err)
	}
	m3 := a.Now()
	log = append(log, m3)

	m4 := b.Now() // concurrent with m3, B has not seen it
	log = append(log, m4)

	// Whatever order the messages arrive in, sorting yields one sequence.
	want := slices.Clone(log)
	slices.SortFunc(want, Stamp.Compare)

	for _, perm := range [][]int{{3, 1, 0, 2}, {2, 0, 3, 1}, {0, 1, 2, 3}, {3, 2, 1, 0}} {
		shuffled := make([]Stamp, 0, len(log))
		for _, i := range perm {
			shuffled = append(shuffled, log[i])
		}
		slices.SortFunc(shuffled, Stamp.Compare)
		if !slices.Equal(shuffled, want) {
			t.Errorf("arrival order %v sorted to %v, want %v", perm, shuffled, want)
		}
	}

	// And causality survives the sort: m1 < m2 < m3.
	if i, j := slices.Index(want, m1), slices.Index(want, m2); i >= j {
		t.Errorf("m1 at %d is not before m2 at %d", i, j)
	}
	if i, j := slices.Index(want, m2), slices.Index(want, m3); i >= j {
		t.Errorf("m2 at %d is not before m3 at %d", i, j)
	}
}

func TestCompareTiebreaksOnNode(t *testing.T) {
	x := Stamp{Wall: 1, Logical: 2, Node: "aaaa"}
	y := Stamp{Wall: 1, Logical: 2, Node: "bbbb"}

	if x.Compare(y) >= 0 {
		t.Errorf("%s should sort before %s", x, y)
	}
	if y.Compare(x) <= 0 {
		t.Errorf("compare is not antisymmetric")
	}
	if x.Compare(x) != 0 {
		t.Errorf("compare is not reflexive")
	}
}

func TestZeroStampSortsFirst(t *testing.T) {
	var zero Stamp
	if !zero.IsZero() {
		t.Error("zero stamp does not report IsZero")
	}
	for _, s := range []Stamp{
		{Wall: 1, Node: "aaaa"},
		{Node: "aaaa"},
		{Wall: epoch.UnixMilli(), Logical: 3, Node: "zzzz"},
	} {
		if !zero.Before(s) {
			t.Errorf("zero stamp does not sort before %s", s)
		}
	}
}

func TestStampRoundTrip(t *testing.T) {
	for _, want := range []Stamp{
		{Wall: epoch.UnixMilli(), Logical: 0, Node: "a1b2c3d4"},
		{Wall: 0, Logical: 4294967295, Node: "z"},
		{Wall: -1, Logical: 1, Node: "aaaa"},
	} {
		got, err := ParseStamp(want.String())
		if err != nil {
			t.Fatalf("ParseStamp(%q): %v", want.String(), err)
		}
		if got != want {
			t.Errorf("round trip of %s gave %s", want, got)
		}
	}
}

func TestParseStampEmptyIsZero(t *testing.T) {
	got, err := ParseStamp("")
	if err != nil {
		t.Fatalf("ParseStamp(\"\"): %v", err)
	}
	if !got.IsZero() {
		t.Errorf("ParseStamp(\"\") = %s, want the zero stamp", got)
	}
}

// The zero stamp is written out as "0.0." by any record whose Updated was never
// set. It must read back as the zero stamp, not fail.
func TestZeroStampRoundTrips(t *testing.T) {
	got, err := ParseStamp(Stamp{}.String())
	if err != nil {
		t.Fatalf("ParseStamp(%q): %v", Stamp{}.String(), err)
	}
	if !got.IsZero() {
		t.Errorf("ParseStamp(%q) = %s, want the zero stamp", Stamp{}.String(), got)
	}
}

func TestRestoreSurvivesRollbackButNotAWildPast(t *testing.T) {
	now := epoch
	c := NewWithClock("aaaa", func() time.Time { return now })
	rolledBack := Stamp{Wall: now.Add(4 * time.Minute).UnixMilli(), Logical: 3, Node: "aaaa"}
	if !c.Restore(rolledBack) {
		t.Fatal("a stamp within the drift bound was not restored")
	}
	if got := c.Now(); !rolledBack.Before(got) {
		t.Errorf("after restore Now() = %s, want after %s", got, rolledBack)
	}

	c = NewWithClock("aaaa", func() time.Time { return now })
	wild := Stamp{Wall: now.Add(24 * time.Hour).UnixMilli(), Node: "aaaa"}
	if c.Restore(wild) {
		t.Fatal("a stamp beyond the drift bound was restored")
	}
	if got := c.Now(); got.Wall != now.UnixMilli() {
		t.Errorf("after a refused restore Now() = %s, want real time", got)
	}
	if c.Restore(Stamp{Wall: now.UnixMilli(), Node: "bbbb"}) {
		t.Error("another node's stamp was restored as our own")
	}
}

func TestParseStampRejectsMalformed(t *testing.T) {
	for _, in := range []string{"1", "1.2", "x.2.aaaa", "1.x.aaaa", "1.2.", "1.-1.aaaa", "...."} {
		if got, err := ParseStamp(in); err == nil {
			t.Errorf("ParseStamp(%q) = %s, want an error", in, got)
		}
	}
}

func TestClockIsConcurrencySafe(t *testing.T) {
	c := New("aaaa")
	const workers, each = 8, 200

	var wg sync.WaitGroup
	stamps := make([][]Stamp, workers)
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := make([]Stamp, 0, each)
			for i := range each {
				if i%3 == 0 {
					s, _ := c.Observe(Stamp{Wall: epoch.UnixMilli(), Logical: uint32(i), Node: "bbbb"})
					out = append(out, s)
					continue
				}
				out = append(out, c.Now())
			}
			stamps[w] = out
		}()
	}
	wg.Wait()

	all := make([]Stamp, 0, workers*each)
	for _, s := range stamps {
		all = append(all, s...)
	}
	slices.SortFunc(all, Stamp.Compare)
	for i := 1; i < len(all); i++ {
		if all[i-1] == all[i] {
			t.Fatalf("duplicate stamp issued: %s", all[i])
		}
	}
}
