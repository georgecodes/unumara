package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"chatagents/internal/agent"
	"chatagents/internal/chat"
	"chatagents/internal/store"
)

func TestPromptEndpointsCreateListPatchDelete(t *testing.T) {
	h := newHarness(t)
	h.join("george")

	// The list offers the built-in text to start from, even when empty.
	var list struct {
		Prompts      []chat.Prompt `json:"prompts"`
		Default      string        `json:"default"`
		Placeholders []string      `json:"placeholders"`
	}
	h.expect(http.MethodGet, "/api/prompts", nil, http.StatusOK, &list)
	if len(list.Prompts) != 0 || list.Default != agent.DefaultPrompt || len(list.Placeholders) == 0 {
		t.Fatalf("empty list = %+v", list)
	}

	var created chat.Prompt
	h.expect(http.MethodPost, "/api/prompts", map[string]any{
		"name": "terse", "text": "You are {{name}}. Say {{pass}} to stay quiet.",
	}, http.StatusCreated, &created)
	if created.ID == "" || created.Name != "terse" || !strings.Contains(created.Text, "{{name}}") {
		t.Fatalf("created = %+v", created)
	}

	h.expect(http.MethodGet, "/api/prompts", nil, http.StatusOK, &list)
	if len(list.Prompts) != 1 || list.Prompts[0].ID != created.ID {
		t.Fatalf("prompts = %+v", list.Prompts)
	}

	var patched chat.Prompt
	h.expect(http.MethodPatch, "/api/prompts/"+created.ID,
		map[string]any{"text": "Changed."}, http.StatusOK, &patched)
	if patched.Text != "Changed." || patched.Name != "terse" {
		t.Errorf("patched = %+v", patched)
	}

	h.expect(http.MethodPost, "/api/prompts", map[string]any{"name": "Terse", "text": "x"}, http.StatusConflict, nil)

	h.expect(http.MethodDelete, "/api/prompts/"+created.ID, nil, http.StatusNoContent, nil)
	h.expect(http.MethodGet, "/api/prompts", nil, http.StatusOK, &list)
	if len(list.Prompts) != 0 {
		t.Errorf("a deleted prompt is still listed: %+v", list.Prompts)
	}
	h.expect(http.MethodPatch, "/api/prompts/"+created.ID, map[string]any{"name": "x"}, http.StatusGone, nil)
	h.expect(http.MethodDelete, "/api/prompts/"+created.ID, nil, http.StatusNoContent, nil)
	h.expect(http.MethodDelete, "/api/prompts/nope", nil, http.StatusNotFound, nil)
}

func TestPromptWritesRequireASessionAndValidate(t *testing.T) {
	h := newHarness(t)
	h.expect(http.MethodPost, "/api/prompts", map[string]any{"name": "terse", "text": "x"}, http.StatusUnauthorized, nil)
	h.expect(http.MethodPatch, "/api/prompts/x", map[string]any{"name": "terse"}, http.StatusUnauthorized, nil)
	h.expect(http.MethodDelete, "/api/prompts/x", nil, http.StatusUnauthorized, nil)
	h.expect(http.MethodGet, "/api/prompts", nil, http.StatusOK, nil)

	h.join("george")
	h.expect(http.MethodPost, "/api/prompts", map[string]any{}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/prompts", map[string]any{"name": "terse"}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/prompts", map[string]any{"text": "x"}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/prompts", map[string]any{"name": "ok", "text": "x", "bogus": 1}, http.StatusBadRequest, nil)
	h.expect(http.MethodPut, "/api/prompts", nil, http.StatusMethodNotAllowed, nil)
	h.expect(http.MethodPost, "/api/prompts/x", nil, http.StatusMethodNotAllowed, nil)
}

// An agent names a prompt by id, which must exist; so does a template, and
// an agent built from the template inherits it.
func TestAgentsAndTemplatesNameAPrompt(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")

	var p chat.Prompt
	h.expect(http.MethodPost, "/api/prompts", map[string]any{"name": "terse", "text": "You are {{name}}."}, http.StatusCreated, &p)

	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "marina", "model": "qwen3.5:4b", "prompt": "nope",
	}, http.StatusNotFound, nil)

	var a chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "marina", "model": "qwen3.5:4b", "prompt": p.ID,
	}, http.StatusCreated, &a)
	if a.Prompt != p.ID {
		t.Errorf("agent prompt = %q, want %q", a.Prompt, p.ID)
	}
	// A fresh struct: an empty prompt is omitted from the response, so decoding
	// over the old one would keep the old value and prove nothing.
	var cleared chat.Agent
	h.expect(http.MethodPatch, "/api/agents/"+a.ID, map[string]any{"prompt": ""}, http.StatusOK, &cleared)
	if cleared.Prompt != "" {
		t.Errorf("clearing the prompt left %q", cleared.Prompt)
	}

	var tpl chat.AgentTemplate
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "keeper", "prompt": p.ID}, http.StatusCreated, &tpl)
	if tpl.Prompt != p.ID {
		t.Errorf("template prompt = %q, want %q", tpl.Prompt, p.ID)
	}
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "bad", "prompt": "nope"}, http.StatusNotFound, nil)

	var built chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "name": "ada", "model": "qwen3.5:4b", "template": tpl.ID,
	}, http.StatusCreated, &built)
	if built.Prompt != p.ID {
		t.Errorf("agent from template prompt = %q, want %q", built.Prompt, p.ID)
	}
}

// A node running a build older than saved prompts would accept the write and
// drop the field. Refusing is the honest answer: the operator chose a prompt,
// and an agent silently running on the built-in one is worse than a 409.
func TestPromptRefusedForAHomeNodeWithoutPrompts(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")
	ctx := context.Background()

	var p chat.Prompt
	h.expect(http.MethodPost, "/api/prompts", map[string]any{"name": "terse", "text": "You are {{name}}."}, http.StatusCreated, &p)

	if _, err := h.svc.Store().UpsertNode(ctx, chat.Node{
		ID: "node2", Name: "barn", Models: []string{"qwen3.5:4b"}, Schema: store.PromptsSchema - 1,
		LastSeen: time.Now(), Updated: h.svc.Clock().Now(),
	}); err != nil {
		t.Fatal(err)
	}
	body := h.expect(http.MethodPost, "/api/agents", map[string]any{
		"home": "node2", "room": rm.ID, "name": "marina", "model": "qwen3.5:4b", "prompt": p.ID,
	}, http.StatusConflict, nil)
	if !strings.Contains(string(body), "older build") || !strings.Contains(string(body), "barn") {
		t.Errorf("refusal = %s; it should name the node and the reason", body)
	}
	// Without a prompt the write goes on to be proxied, and fails only for
	// want of a link — the usual answer for an unreachable node.
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"home": "node2", "room": rm.ID, "name": "marina", "model": "qwen3.5:4b",
	}, http.StatusServiceUnavailable, nil)
}
