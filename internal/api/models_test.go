package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"chatagents/internal/agent"
	"chatagents/internal/chat"
	"chatagents/internal/ollama"
	"chatagents/internal/room"
)

// fakeOllama serves the three endpoints that managing memory needs. Models are
// loaded by a promptless generate and listed by /api/ps, as the real one does.
func fakeOllama(t *testing.T, models ...string) string {
	t.Helper()
	var mu sync.Mutex
	var loaded []string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/tags", func(w http.ResponseWriter, r *http.Request) {
		list := []map[string]string{}
		for _, m := range models {
			list = append(list, map[string]string{"name": m})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"models": list})
	})
	mux.HandleFunc("GET /api/ps", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		list := []map[string]string{}
		for _, m := range loaded {
			list = append(list, map[string]string{"name": m})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"models": list})
	})
	mux.HandleFunc("POST /api/generate", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model     string `json:"model"`
			KeepAlive int    `json:"keep_alive"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if !slices.Contains(models, body.Model) {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprintf(w, `{"error":"model '%s' not found"}`, body.Model)
			return
		}
		mu.Lock()
		loaded = slices.DeleteFunc(loaded, func(m string) bool { return m == body.Model })
		if body.KeepAlive != 0 {
			loaded = append(loaded, body.Model)
		}
		mu.Unlock()
		fmt.Fprint(w, `{"done":true}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// withSupervisor wires a supervisor over a fake Ollama the way main does: the
// inventory it reads becomes this node's record.
func withSupervisor(t *testing.T, models ...string) func(*room.Service, *Options) {
	url := fakeOllama(t, models...)
	return func(svc *room.Service, o *Options) {
		o.Agents = agent.NewSupervisor(svc, ollama.New(url), agent.Options{
			Log: o.Log,
			OnInventory: func(inv agent.Inventory) {
				if err := svc.PublishSelf(context.Background(), "", inv.Models, inv.Loaded); err != nil {
					t.Error(err)
				}
			},
		})
	}
}

func TestLoadAndUnloadAModelHere(t *testing.T) {
	h := newHarnessWith(t, withSupervisor(t, "qwen3.5:4b", "llama3.3:70b"))
	h.join("george")

	var res struct {
		Node chat.Node `json:"node"`
	}
	h.expect(http.MethodPost, "/api/nodes/node1/models/load", map[string]string{"model": "qwen3.5:4b"}, http.StatusOK, &res)
	if res.Node.ID != "node1" || !slices.Equal(res.Node.Loaded, []string{"qwen3.5:4b"}) {
		t.Errorf("after load: node = %+v, want qwen3.5:4b in memory", res.Node)
	}
	if !res.Node.Self {
		t.Error("our own record was not flagged as self")
	}

	// The cluster view agrees without waiting for anything.
	var cluster clusterResponse
	h.expect(http.MethodGet, "/api/cluster", nil, http.StatusOK, &cluster)
	var self chat.Node
	for _, n := range cluster.Nodes {
		if n.Self {
			self = n
		}
	}
	if !slices.Equal(self.Loaded, []string{"qwen3.5:4b"}) {
		t.Errorf("cluster view shows %v in memory", self.Loaded)
	}

	h.expect(http.MethodPost, "/api/nodes/node1/models/unload", map[string]string{"model": "qwen3.5:4b"}, http.StatusOK, &res)
	if len(res.Node.Loaded) != 0 {
		t.Errorf("after unload: %v still in memory", res.Node.Loaded)
	}

	// Validation: the model must be named, and must be one this node has.
	h.expect(http.MethodPost, "/api/nodes/node1/models/load", map[string]string{}, http.StatusBadRequest, nil)
	h.expect(http.MethodPost, "/api/nodes/node1/models/load", map[string]string{"model": "nope"}, http.StatusNotFound, nil)
}

func TestModelWritesNeedANodeThatHostsModels(t *testing.T) {
	h := newHarness(t) // no supervisor: this node was started without Ollama
	h.join("george")
	ctx := context.Background()

	body := map[string]string{"model": "qwen3.5:4b"}
	h.expect(http.MethodPost, "/api/nodes/nobody/models/load", body, http.StatusNotFound, nil)
	h.expect(http.MethodPost, "/api/nodes/node1/models/load", body, http.StatusConflict, nil)

	// Another node's model, with no links to carry the request there.
	if _, err := h.svc.Store().UpsertNode(ctx, chat.Node{
		ID: "node2", Name: "barn", Models: []string{"qwen3.5:4b"},
		LastSeen: time.Now(), Updated: h.svc.Clock().Now(),
	}); err != nil {
		t.Fatal(err)
	}
	h.expect(http.MethodPost, "/api/nodes/node2/models/load", body, http.StatusServiceUnavailable, nil)
}
