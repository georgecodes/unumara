package store

import (
	"errors"
	"testing"

	"chatagents/internal/chat"
)

func prompt(id, name string, msOffset int64) chat.Prompt {
	return chat.Prompt{
		ID: id, Name: name, Text: "You are {{name}}. Reply {{pass}} to stay quiet.",
		CreatedBy: "node1", CreatedAt: epoch, Updated: stamp("node1", msOffset, 0),
	}
}

func TestPromptPutListAndHideTombstones(t *testing.T) {
	s, ctx := openTest(t)

	if err := s.PutPrompt(ctx, prompt("p1", "terse", 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPrompt(ctx, prompt("p2", "Chatty", 2)); err != nil {
		t.Fatal(err)
	}

	got, err := s.Prompt(ctx, "p1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "terse" || got.Text != prompt("p1", "terse", 1).Text || got.Updated != stamp("node1", 1, 0) {
		t.Errorf("round trip lost something: %+v", got)
	}

	list, err := s.Prompts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Name != "Chatty" || list[1].Name != "terse" {
		t.Errorf("prompts = %+v", list)
	}

	free, _ := s.PromptNameAvailable(ctx, "TERSE", "")
	if free {
		t.Error("a live prompt's name should not be available, case ignored")
	}
	free, _ = s.PromptNameAvailable(ctx, "TERSE", "p1")
	if !free {
		t.Error("a prompt should be allowed to keep its own name")
	}

	dead := prompt("p1", "terse", 3)
	dead.Deleted = true
	if err := s.PutPrompt(ctx, dead); err != nil {
		t.Fatal(err)
	}
	list, _ = s.Prompts(ctx)
	if len(list) != 1 || list[0].ID != "p2" {
		t.Errorf("after deletion prompts = %+v", list)
	}
	all, _ := s.PromptsAll(ctx)
	if len(all) != 2 {
		t.Errorf("PromptsAll = %d records, want the tombstone included", len(all))
	}
	if got, err := s.Prompt(ctx, "p1"); err != nil || !got.Deleted {
		t.Errorf("tombstone by id = %+v, %v", got, err)
	}
	if _, err := s.Prompt(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown prompt err = %v, want ErrNotFound", err)
	}
}

func TestUpsertPromptIsLastWriterWins(t *testing.T) {
	s, ctx := openTest(t)

	if err := s.PutPrompt(ctx, prompt("p1", "terse", 5)); err != nil {
		t.Fatal(err)
	}
	stale := prompt("p1", "older", 2)
	changed, err := s.UpsertPrompt(ctx, stale)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Error("an older copy should not replace what we hold")
	}
	newer := prompt("p1", "newer", 9)
	newer.Text = "changed"
	changed, err = s.UpsertPrompt(ctx, newer)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Error("a newer copy should be taken")
	}
	got, _ := s.Prompt(ctx, "p1")
	if got.Name != "newer" || got.Text != "changed" {
		t.Errorf("after upsert = %+v", got)
	}
	// The same stamp again changes nothing, so a link does not echo it.
	if changed, _ := s.UpsertPrompt(ctx, newer); changed {
		t.Error("re-applying an identical record reported a change")
	}
}

// The reference travels with the agent and the template records.
func TestAgentAndTemplateKeepTheirPrompt(t *testing.T) {
	s, ctx := openTest(t)

	a := chat.Agent{
		ID: "a1", Home: "node1", Room: "r", Name: "marina", Model: "m", Prompt: "p1",
		Mode: chat.ModePassive, Params: chat.DefaultAgentParams(), CreatedAt: epoch, Updated: stamp("node1", 1, 0),
	}
	if err := s.PutAgent(ctx, a); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Agent(ctx, "a1"); got.Prompt != "p1" {
		t.Errorf("agent prompt = %q, want p1", got.Prompt)
	}
	a.Prompt = "p2"
	a.Updated = stamp("node2", 2, 0)
	if _, err := s.UpsertAgent(ctx, a); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Agent(ctx, "a1"); got.Prompt != "p2" {
		t.Errorf("upserted agent prompt = %q, want p2", got.Prompt)
	}

	tp := tpl("t1", "marina", 1)
	tp.Prompt = "p1"
	if err := s.PutTemplate(ctx, tp); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Template(ctx, "t1"); got.Prompt != "p1" {
		t.Errorf("template prompt = %q, want p1", got.Prompt)
	}
	tp.Prompt = ""
	tp.Updated = stamp("node1", 2, 0)
	if _, err := s.UpsertTemplate(ctx, tp); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Template(ctx, "t1"); got.Prompt != "" {
		t.Errorf("upserted template prompt = %q, want cleared", got.Prompt)
	}
}
