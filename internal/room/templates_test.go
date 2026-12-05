package room

import (
	"errors"
	"strings"
	"testing"

	"chatagents/internal/chat"
	"chatagents/internal/store"
)

func TestTemplateLifecycle(t *testing.T) {
	s, ctx := newTest(t)
	sub := s.Subscribe("")
	defer sub.Close()

	persona := "  A grumpy lighthouse keeper.  "
	created, err := s.CreateTemplate(ctx, TemplateSpec{
		Name: "marina", Model: "qwen3.5:4b", Persona: &persona,
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.Name != "marina" || created.Persona != "A grumpy lighthouse keeper." {
		t.Fatalf("created = %+v", created)
	}
	if created.Mode != chat.ModePassive || created.Params != chat.DefaultAgentParams() {
		t.Errorf("defaults not applied: %+v", created)
	}
	if created.CreatedBy != "node1" || created.Updated.Node != "node1" {
		t.Errorf("provenance = %q / %q, want this node", created.CreatedBy, created.Updated.Node)
	}

	// Announced, so peer links replicate it.
	evs := drain(sub)
	if len(evs) != 1 || evs[0].Kind != EventTemplate || evs[0].TemplateInfo == nil || evs[0].TemplateInfo.ID != created.ID {
		t.Fatalf("events = %+v", evs)
	}

	// A duplicate name is refused, case ignored.
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "Marina"}); !errors.Is(err, store.ErrTemplateNameTaken) {
		t.Errorf("duplicate err = %v, want ErrTemplateNameTaken", err)
	}

	// Updating one field leaves the rest alone and advances the stamp.
	updated, err := s.UpdateTemplate(ctx, created.ID, TemplateSpec{Mode: chat.ModeAssertive})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Mode != chat.ModeAssertive || updated.Model != "qwen3.5:4b" || updated.Persona != created.Persona {
		t.Errorf("update changed the wrong things: %+v", updated)
	}
	if !created.Updated.Before(updated.Updated) {
		t.Error("stamp did not advance on update")
	}

	// Deleting hides it from the list but keeps the tombstone, and is
	// idempotent.
	if err := s.DeleteTemplate(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteTemplate(ctx, created.ID); err != nil {
		t.Errorf("second delete: %v", err)
	}
	if list, _ := s.Templates(ctx); len(list) != 0 {
		t.Errorf("deleted template still listed: %+v", list)
	}
	if _, err := s.Template(ctx, created.ID); !errors.Is(err, ErrTemplateDeleted) {
		t.Errorf("reading a deleted template: err = %v", err)
	}
	if _, err := s.UpdateTemplate(ctx, created.ID, TemplateSpec{Model: "x"}); !errors.Is(err, ErrTemplateDeleted) {
		t.Errorf("updating a deleted template: err = %v", err)
	}
	// The name is free again.
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "marina"}); err != nil {
		t.Errorf("reusing a deleted template's name: %v", err)
	}
}

func TestTemplateValidatesLikeAnAgent(t *testing.T) {
	s, ctx := newTest(t)

	if _, err := s.CreateTemplate(ctx, TemplateSpec{}); !errors.Is(err, ErrInvalid) {
		t.Errorf("no name: err = %v, want ErrInvalid", err)
	}
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "has space"}); !errors.Is(err, ErrBadName) {
		t.Errorf("bad name: err = %v, want ErrBadName", err)
	}
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "system"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("reserved name: err = %v, want ErrInvalid", err)
	}
	long := strings.Repeat("x", MaxPersonaRunes+1)
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "ok", Persona: &long}); !errors.Is(err, ErrInvalid) {
		t.Errorf("long persona: err = %v, want ErrInvalid", err)
	}
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "ok", Mode: "loud"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("bad mode: err = %v, want ErrInvalid", err)
	}
	p := chat.DefaultAgentParams()
	p.Temperature = 3
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "ok", Params: &p}); !errors.Is(err, ErrInvalid) {
		t.Errorf("bad params: err = %v, want ErrInvalid", err)
	}
	// A model is optional: it is a preference, since the node an agent ends
	// up on may not have it.
	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "ok"}); err != nil {
		t.Errorf("template without a model refused: %v", err)
	}
}

// Building an agent from a template: the template fills in what the spec
// leaves blank and nothing more.
func TestAgentFromTemplate(t *testing.T) {
	s, ctx := newTest(t)
	rm := mustRoom(t, s, ctx, "lounge")

	persona := "A grumpy lighthouse keeper."
	params := chat.DefaultAgentParams()
	params.Temperature = 0.3
	tpl, err := s.CreateTemplate(ctx, TemplateSpec{
		Name: "marina", Model: "qwen3.5:4b", Persona: &persona, Mode: chat.ModeAssertive, Params: &params,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Everything from the template.
	a, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Template: tpl.ID})
	if err != nil {
		t.Fatal(err)
	}
	if a.Name != "marina" || a.Model != "qwen3.5:4b" || a.Persona != persona ||
		a.Mode != chat.ModeAssertive || a.Params.Temperature != 0.3 {
		t.Errorf("agent from template = %+v", a)
	}

	// The spec wins where it says something: a second marina on this node
	// needs a new name, and here a different model too.
	b, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Template: tpl.ID, Name: "marina2", Model: "other"})
	if err != nil {
		t.Fatal(err)
	}
	if b.Name != "marina2" || b.Model != "other" || b.Persona != persona {
		t.Errorf("overrides = %+v", b)
	}

	// Expanding clears the reference, so the result can travel to a home
	// node that need not resolve it.
	spec, err := s.FromTemplate(ctx, AgentSpec{Room: rm.ID, Template: tpl.ID})
	if err != nil {
		t.Fatal(err)
	}
	if spec.Template != "" || spec.Name != "marina" || spec.Persona == nil || *spec.Persona != persona {
		t.Errorf("expanded spec = %+v", spec)
	}

	// An unknown or deleted template is a clear error, not a blank agent.
	if _, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Template: "nope"}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown template: err = %v, want ErrNotFound", err)
	}
	if err := s.DeleteTemplate(ctx, tpl.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Template: tpl.ID, Name: "marina3"}); !errors.Is(err, ErrTemplateDeleted) {
		t.Errorf("deleted template: err = %v, want ErrTemplateDeleted", err)
	}
}

func TestApplyTemplateSettlesAndAnnounces(t *testing.T) {
	s, ctx := newTest(t)
	created, err := s.CreateTemplate(ctx, TemplateSpec{Name: "marina", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	sub := s.Subscribe("")
	defer sub.Close()

	// A peer's newer copy of a template this node wrote is taken: unlike an
	// agent there is no home, and somebody may well have edited it there.
	theirs := created
	theirs.Model = "edited-elsewhere"
	theirs.Updated = s.clock.Now()
	theirs.Updated.Node = "node2"
	changed, err := s.ApplyTemplate(ctx, theirs, "node2")
	if err != nil || !changed {
		t.Fatalf("apply newer: changed=%v err=%v", changed, err)
	}
	got, _ := s.Template(ctx, created.ID)
	if got.Model != "edited-elsewhere" {
		t.Errorf("peer edit not taken: %+v", got)
	}
	evs := drain(sub)
	if len(evs) != 1 || evs[0].Kind != EventTemplate || evs[0].From != "node2" {
		t.Errorf("events = %+v", evs)
	}

	// A stale copy is discarded silently, and nothing is published — a link
	// would otherwise echo it back and forth forever.
	changed, err = s.ApplyTemplate(ctx, created, "node2")
	if err != nil || changed {
		t.Fatalf("apply stale: changed=%v err=%v", changed, err)
	}
	if evs := drain(sub); len(evs) != 0 {
		t.Errorf("a discarded copy was announced: %+v", evs)
	}
}
