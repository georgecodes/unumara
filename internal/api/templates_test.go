package api

import (
	"net/http"
	"testing"

	"chatagents/internal/chat"
)

func TestTemplateEndpointsCreateListPatchDelete(t *testing.T) {
	h := newHarness(t)
	h.join("george")

	var created chat.AgentTemplate
	h.expect(http.MethodPost, "/api/templates", map[string]any{
		"name": "marina", "model": "qwen3.5:4b", "persona": "A grumpy lighthouse keeper.",
	}, http.StatusCreated, &created)
	if created.ID == "" || created.Name != "marina" || created.Model != "qwen3.5:4b" {
		t.Fatalf("created = %+v", created)
	}
	if created.Mode != chat.ModePassive || created.Params.History == 0 {
		t.Errorf("defaults = %+v", created)
	}

	var list struct {
		Templates []chat.AgentTemplate `json:"templates"`
	}
	h.expect(http.MethodGet, "/api/templates", nil, http.StatusOK, &list)
	if len(list.Templates) != 1 || list.Templates[0].ID != created.ID {
		t.Fatalf("templates = %+v", list.Templates)
	}

	var patched chat.AgentTemplate
	h.expect(http.MethodPatch, "/api/templates/"+created.ID,
		map[string]any{"mode": "assertive"}, http.StatusOK, &patched)
	if patched.Mode != chat.ModeAssertive || patched.Persona != created.Persona || patched.Model != created.Model {
		t.Errorf("patched = %+v", patched)
	}

	// A second template may not take the name.
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "Marina"}, http.StatusConflict, nil)

	h.expect(http.MethodDelete, "/api/templates/"+created.ID, nil, http.StatusNoContent, nil)
	h.expect(http.MethodGet, "/api/templates", nil, http.StatusOK, &list)
	if len(list.Templates) != 0 {
		t.Errorf("a deleted template is still listed: %+v", list.Templates)
	}
	h.expect(http.MethodPatch, "/api/templates/"+created.ID, map[string]any{"mode": "passive"}, http.StatusGone, nil)
	h.expect(http.MethodDelete, "/api/templates/"+created.ID, nil, http.StatusNoContent, nil)
	h.expect(http.MethodDelete, "/api/templates/nope", nil, http.StatusNotFound, nil)
}

func TestTemplateWritesRequireASessionAndValidate(t *testing.T) {
	h := newHarness(t)
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "marina"}, http.StatusUnauthorized, nil)
	h.expect(http.MethodPatch, "/api/templates/x", map[string]any{"name": "marina"}, http.StatusUnauthorized, nil)
	h.expect(http.MethodDelete, "/api/templates/x", nil, http.StatusUnauthorized, nil)
	// Reading is open, like everything else.
	h.expect(http.MethodGet, "/api/templates", nil, http.StatusOK, nil)

	h.join("george")
	h.expect(http.MethodPost, "/api/templates", map[string]any{}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "no spaces"}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "ok", "mode": "loud"}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/templates", map[string]any{"name": "ok", "bogus": 1}, http.StatusBadRequest, nil)
	h.expect(http.MethodPut, "/api/templates", nil, http.StatusMethodNotAllowed, nil)
	h.expect(http.MethodPost, "/api/templates/x", nil, http.StatusMethodNotAllowed, nil)
}

// The use the issue asks for: describe an agent once, then build agents from
// the description.
func TestAgentCreatedFromATemplate(t *testing.T) {
	h := newHarness(t)
	h.join("george")
	rm := h.room("lounge")

	var tpl chat.AgentTemplate
	h.expect(http.MethodPost, "/api/templates", map[string]any{
		"name": "marina", "model": "qwen3.5:4b", "persona": "A grumpy lighthouse keeper.",
		"mode": "assertive",
	}, http.StatusCreated, &tpl)

	// Only the room and the template: everything else is the template's.
	var a chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "template": tpl.ID,
	}, http.StatusCreated, &a)
	if a.Name != "marina" || a.Model != "qwen3.5:4b" || a.Persona != tpl.Persona || a.Mode != chat.ModeAssertive {
		t.Errorf("agent from template = %+v", a)
	}

	// Fields given alongside the template override it.
	var b chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "template": tpl.ID, "name": "marina2", "mode": "passive",
	}, http.StatusCreated, &b)
	if b.Name != "marina2" || b.Mode != chat.ModePassive || b.Persona != tpl.Persona {
		t.Errorf("overridden agent = %+v", b)
	}

	// Delete and rebuild: the agent goes, the description stays.
	h.expect(http.MethodDelete, "/api/agents/"+a.ID, nil, http.StatusNoContent, nil)
	var again chat.Agent
	h.expect(http.MethodPost, "/api/agents", map[string]any{
		"room": rm.ID, "template": tpl.ID,
	}, http.StatusCreated, &again)
	if again.ID == a.ID || again.Name != "marina" || again.Persona != tpl.Persona {
		t.Errorf("rebuilt agent = %+v", again)
	}

	// A template that does not exist is named in the refusal.
	resp, body := h.do(http.MethodPost, "/api/agents", map[string]any{"room": rm.ID, "template": "nope"})
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown template: status %d: %s", resp.StatusCode, body)
	}
}
