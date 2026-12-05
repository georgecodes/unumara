package store

import (
	"errors"
	"testing"

	"chatagents/internal/chat"
)

func tpl(id, name string, msOffset int64) chat.AgentTemplate {
	return chat.AgentTemplate{
		ID: id, Name: name, Model: "qwen3.5:4b", Persona: "A lighthouse keeper.",
		Mode: chat.ModePassive, Params: chat.DefaultAgentParams(),
		CreatedBy: "node1", CreatedAt: epoch, Updated: stamp("node1", msOffset, 0),
	}
}

func TestTemplatePutListAndHideTombstones(t *testing.T) {
	s, ctx := openTest(t)

	if err := s.PutTemplate(ctx, tpl("t1", "marina", 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.PutTemplate(ctx, tpl("t2", "Ada", 2)); err != nil {
		t.Fatal(err)
	}

	got, err := s.Template(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "marina" || got.Model != "qwen3.5:4b" || got.Persona != "A lighthouse keeper." ||
		got.Params.History != chat.DefaultAgentParams().History || got.Updated != stamp("node1", 1, 0) {
		t.Errorf("round trip lost something: %+v", got)
	}

	// Listed by name, case ignored.
	list, err := s.Templates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Name != "Ada" || list[1].Name != "marina" {
		t.Errorf("templates = %+v", list)
	}

	// A tombstone is hidden from the list, kept for replication and still
	// readable by id so a caller can tell deleted from unknown.
	dead := tpl("t1", "marina", 3)
	dead.Deleted = true
	if err := s.PutTemplate(ctx, dead); err != nil {
		t.Fatal(err)
	}
	list, _ = s.Templates(ctx)
	if len(list) != 1 || list[0].ID != "t2" {
		t.Errorf("after deletion templates = %+v", list)
	}
	all, _ := s.TemplatesAll(ctx)
	if len(all) != 2 {
		t.Errorf("TemplatesAll = %d records, want the tombstone included", len(all))
	}
	got, err = s.Template(ctx, "t1")
	if err != nil || !got.Deleted {
		t.Errorf("tombstone by id = %+v, %v", got, err)
	}
	if _, err := s.Template(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown id err = %v, want ErrNotFound", err)
	}
}

func TestTemplateNameAvailableIgnoresCaseSelfAndTombstones(t *testing.T) {
	s, ctx := openTest(t)
	if err := s.PutTemplate(ctx, tpl("t1", "marina", 1)); err != nil {
		t.Fatal(err)
	}

	if ok, _ := s.TemplateNameAvailable(ctx, "MARINA", ""); ok {
		t.Error("a name in use, differently cased, was reported free")
	}
	if ok, _ := s.TemplateNameAvailable(ctx, "marina", "t1"); !ok {
		t.Error("a template renaming to its own name was reported taken")
	}
	if ok, _ := s.TemplateNameAvailable(ctx, "ada", ""); !ok {
		t.Error("an unused name was reported taken")
	}

	dead := tpl("t1", "marina", 2)
	dead.Deleted = true
	if err := s.PutTemplate(ctx, dead); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.TemplateNameAvailable(ctx, "marina", ""); !ok {
		t.Error("a deleted template still holds its name")
	}
}

func TestUpsertTemplateSettlesByStamp(t *testing.T) {
	s, ctx := openTest(t)

	changed, err := s.UpsertTemplate(ctx, tpl("t1", "marina", 5))
	if err != nil || !changed {
		t.Fatalf("first upsert: changed=%v err=%v", changed, err)
	}

	// An older copy, however it arrives, is discarded.
	stale := tpl("t1", "old-name", 2)
	changed, err = s.UpsertTemplate(ctx, stale)
	if err != nil || changed {
		t.Fatalf("stale upsert: changed=%v err=%v", changed, err)
	}
	got, _ := s.Template(ctx, "t1")
	if got.Name != "marina" {
		t.Errorf("stale copy overwrote the record: name = %q", got.Name)
	}

	// The same stamp is not newer either, so a re-delivery is a no-op.
	changed, _ = s.UpsertTemplate(ctx, tpl("t1", "marina", 5))
	if changed {
		t.Error("re-delivering the held record counted as a change")
	}

	// A newer copy from another node wins — here, one that deletes it. Any
	// node may write a template, so this is the normal case, not an attack.
	newer := tpl("t1", "marina", 9)
	newer.Updated.Node = "node2"
	newer.Deleted = true
	changed, err = s.UpsertTemplate(ctx, newer)
	if err != nil || !changed {
		t.Fatalf("newer upsert: changed=%v err=%v", changed, err)
	}
	got, _ = s.Template(ctx, "t1")
	if !got.Deleted || got.Updated.Node != "node2" {
		t.Errorf("newer copy did not take: %+v", got)
	}
}
