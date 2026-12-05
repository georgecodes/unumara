package room

import (
	"errors"
	"strings"
	"testing"

	"chatagents/internal/chat"
	"chatagents/internal/store"
)

func strp(s string) *string { return &s }

func TestPromptLifecycle(t *testing.T) {
	s, ctx := newTest(t)
	sub := s.Subscribe("")
	defer sub.Close()

	created, err := s.CreatePrompt(ctx, PromptSpec{Name: "  terse ", Text: strp("  You are {{name}}.\n  ")})
	if err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.Name != "terse" || created.Text != "You are {{name}}." {
		t.Fatalf("created = %+v", created)
	}
	if created.CreatedBy != "node1" || created.Updated.Node != "node1" {
		t.Errorf("provenance = %q / %q, want this node", created.CreatedBy, created.Updated.Node)
	}
	evs := drain(sub)
	if len(evs) != 1 || evs[0].Kind != EventPrompt || evs[0].PromptInfo == nil || evs[0].PromptInfo.ID != created.ID {
		t.Fatalf("events = %+v", evs)
	}

	// A name and some text are both required; a duplicate name is refused.
	if _, err := s.CreatePrompt(ctx, PromptSpec{Text: strp("x")}); !errors.Is(err, ErrInvalid) {
		t.Errorf("nameless err = %v, want ErrInvalid", err)
	}
	if _, err := s.CreatePrompt(ctx, PromptSpec{Name: "empty"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("textless err = %v, want ErrInvalid", err)
	}
	if _, err := s.CreatePrompt(ctx, PromptSpec{Name: "empty", Text: strp("   ")}); !errors.Is(err, ErrInvalid) {
		t.Errorf("blank text err = %v, want ErrInvalid", err)
	}
	if _, err := s.CreatePrompt(ctx, PromptSpec{Name: "Terse", Text: strp("x")}); !errors.Is(err, store.ErrPromptNameTaken) {
		t.Errorf("duplicate err = %v, want ErrPromptNameTaken", err)
	}
	long := strings.Repeat("x", MaxPromptRunes+1)
	if _, err := s.CreatePrompt(ctx, PromptSpec{Name: "long", Text: &long}); !errors.Is(err, ErrInvalid) {
		t.Errorf("overlong err = %v, want ErrInvalid", err)
	}
	if _, err := s.CreatePrompt(ctx, PromptSpec{Name: "two\nlines", Text: strp("x")}); !errors.Is(err, ErrInvalid) {
		t.Errorf("multi-line name err = %v, want ErrInvalid", err)
	}

	// An update of one field leaves the other alone and advances the stamp.
	updated, err := s.UpdatePrompt(ctx, created.ID, PromptSpec{Text: strp("Changed.")})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Name != "terse" || updated.Text != "Changed." || !created.Updated.Before(updated.Updated) {
		t.Errorf("update = %+v", updated)
	}
	if _, err := s.UpdatePrompt(ctx, created.ID, PromptSpec{Text: strp("")}); !errors.Is(err, ErrInvalid) {
		t.Errorf("clearing the text err = %v, want ErrInvalid", err)
	}
	if text, err := s.PromptText(ctx, created.ID); err != nil || text != "Changed." {
		t.Errorf("PromptText = %q, %v", text, err)
	}
	if text, err := s.PromptText(ctx, ""); err != nil || text != "" {
		t.Errorf("PromptText of the built-in = %q, %v; want empty and no error", text, err)
	}

	// Deleting hides it, keeps the tombstone, and is idempotent.
	if err := s.DeletePrompt(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePrompt(ctx, created.ID); err != nil {
		t.Errorf("second delete err = %v, want nil", err)
	}
	if _, err := s.Prompt(ctx, created.ID); !errors.Is(err, ErrPromptDeleted) {
		t.Errorf("deleted prompt err = %v, want ErrPromptDeleted", err)
	}
	if _, err := s.PromptText(ctx, created.ID); !errors.Is(err, ErrPromptDeleted) {
		t.Errorf("PromptText of a deleted prompt err = %v, want ErrPromptDeleted", err)
	}
	if _, err := s.UpdatePrompt(ctx, created.ID, PromptSpec{Name: "x"}); !errors.Is(err, ErrPromptDeleted) {
		t.Errorf("update of a deleted prompt err = %v", err)
	}
	list, _ := s.Prompts(ctx)
	if len(list) != 0 {
		t.Errorf("deleted prompt still listed: %+v", list)
	}
	// The name is free again.
	if _, err := s.CreatePrompt(ctx, PromptSpec{Name: "terse", Text: strp("again")}); err != nil {
		t.Errorf("reusing a deleted prompt's name: %v", err)
	}
}

// An agent or template may only be pointed at a prompt this node holds live,
// and the reference is carried from a template into the agent built from it.
func TestAgentsAndTemplatesReferencePrompts(t *testing.T) {
	s, ctx := newTest(t)
	rm, _ := s.CreateRoom(ctx, "lounge", "")
	p, err := s.CreatePrompt(ctx, PromptSpec{Name: "terse", Text: strp("You are {{name}}.")})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Name: "a", Model: "m", Prompt: strp("nope")}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown prompt on create err = %v, want ErrNotFound", err)
	}
	a, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Name: "marina", Model: "m", Prompt: strp(p.ID)})
	if err != nil {
		t.Fatal(err)
	}
	if a.Prompt != p.ID {
		t.Errorf("agent prompt = %q, want %q", a.Prompt, p.ID)
	}
	if _, err := s.UpdateAgent(ctx, a.ID, AgentSpec{Prompt: strp("nope")}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown prompt on update err = %v, want ErrNotFound", err)
	}
	// Leaving the field out leaves the reference alone; "" clears it.
	a, _ = s.UpdateAgent(ctx, a.ID, AgentSpec{Mode: chat.ModeAssertive})
	if a.Prompt != p.ID {
		t.Errorf("an unrelated update cleared the prompt: %+v", a)
	}
	a, _ = s.UpdateAgent(ctx, a.ID, AgentSpec{Prompt: strp("")})
	if a.Prompt != "" {
		t.Errorf("clearing the prompt left %q", a.Prompt)
	}

	if _, err := s.CreateTemplate(ctx, TemplateSpec{Name: "t", Prompt: strp("nope")}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown prompt on a template err = %v, want ErrNotFound", err)
	}
	tpl, err := s.CreateTemplate(ctx, TemplateSpec{Name: "keeper", Model: "m", Prompt: strp(p.ID)})
	if err != nil {
		t.Fatal(err)
	}
	built, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Template: tpl.ID})
	if err != nil {
		t.Fatal(err)
	}
	if built.Prompt != p.ID {
		t.Errorf("agent from template prompt = %q, want %q", built.Prompt, p.ID)
	}
	// What the spec says wins over the template.
	built2, err := s.CreateAgent(ctx, AgentSpec{Room: rm.ID, Name: "other", Template: tpl.ID, Prompt: strp("")})
	if err != nil {
		t.Fatal(err)
	}
	if built2.Prompt != "" {
		t.Errorf("spec's empty prompt lost to the template's: %q", built2.Prompt)
	}

	// A deleted prompt cannot be pointed at, but existing references stay:
	// the agent record is its home node's, and the runner falls back.
	if err := s.DeletePrompt(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateAgent(ctx, built.ID, AgentSpec{Prompt: strp(p.ID)}); !errors.Is(err, ErrPromptDeleted) {
		t.Errorf("pointing at a deleted prompt err = %v, want ErrPromptDeleted", err)
	}
	if got, _ := s.Agent(ctx, built.ID); got.Prompt != p.ID {
		t.Errorf("deleting the prompt rewrote the agent: %+v", got)
	}
}

// A peer's copy settles last-writer-wins, like a template's.
func TestApplyPromptSettlesOnStamp(t *testing.T) {
	s, ctx := newTest(t)
	p, err := s.CreatePrompt(ctx, PromptSpec{Name: "terse", Text: strp("mine")})
	if err != nil {
		t.Fatal(err)
	}
	stale := p
	stale.Text = "stale"
	stale.Updated.Wall -= 1000
	if changed, _ := s.ApplyPrompt(ctx, stale, "peer"); changed {
		t.Error("a stale copy was taken")
	}
	fresh := p
	fresh.Text = "theirs"
	fresh.Updated.Wall += 1000
	if changed, _ := s.ApplyPrompt(ctx, fresh, "peer"); !changed {
		t.Error("a newer copy was refused")
	}
	if got, _ := s.Prompt(ctx, p.ID); got.Text != "theirs" {
		t.Errorf("after apply = %+v", got)
	}
}
