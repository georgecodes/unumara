package api

import (
	"errors"
	"fmt"
	"net/http"

	"unumara/internal/chat"
	"unumara/internal/peer"
	"unumara/internal/store"
)

// Models in memory are managed through the node whose Ollama holds them, the
// way agent records are written through the agent's home: a model can only be
// loaded by the machine with the hardware. A request about another node is
// forwarded there and fails plainly if that machine cannot be reached, which
// is the operator's actual question answered.

// modelRequest names the model to load or unload on a node.
type modelRequest struct {
	Model string `json:"model"`
}

func (s *Server) handleLoadModel(w http.ResponseWriter, r *http.Request) {
	s.writeModel(w, r, peer.OpLoad)
}

func (s *Server) handleUnloadModel(w http.ResponseWriter, r *http.Request) {
	s.writeModel(w, r, peer.OpUnload)
}

// writeModel loads or unloads a model on a node and answers with that node's
// record as it stands afterwards, so the client can show what is in memory
// without waiting for the record to replicate back.
func (s *Server) writeModel(w http.ResponseWriter, r *http.Request, op peer.ModelOp) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req modelRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Model == "" {
		fail(w, http.StatusBadRequest, "model is required")
		return
	}
	nodeID := r.PathValue("id")
	if nodeID == s.svc.Identity().NodeID {
		s.writeModelHere(w, r, op, req.Model)
		return
	}

	node, ok, err := s.node(r, nodeID)
	if err != nil {
		s.failErr(w, err)
		return
	}
	if !ok {
		fail(w, http.StatusNotFound, "no such node: "+nodeID)
		return
	}
	s.log.Info("forwarding a model write to its node", "op", op, "model", req.Model, "node", nodeID)
	if s.links == nil {
		s.failWith(w, s.proxyError(node.Name, peer.ErrNoRoute))
		return
	}
	got, err := s.links.WriteModelAt(r.Context(), nodeID, peer.ModelWrite{Op: op, Model: req.Model})
	if err != nil {
		s.failWith(w, s.proxyError(node.Name, err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": got})
}

// writeModelHere loads or unloads a model on this node's own Ollama.
func (s *Server) writeModelHere(w http.ResponseWriter, r *http.Request, op peer.ModelOp, model string) {
	if s.agents == nil {
		fail(w, peer.ModelWriteStatus(peer.ErrNoModelHost),
			"this node hosts no models: it was started without an Ollama endpoint")
		return
	}
	var err error
	switch op {
	case peer.OpLoad:
		err = s.agents.LoadModel(r.Context(), model)
	case peer.OpUnload:
		err = s.agents.UnloadModel(r.Context(), model)
	}
	if err != nil {
		s.failModel(w, err)
		return
	}
	got, err := s.agents.NodeRecord(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": got})
}

// A node's own settings are written the same way as its models: by the node
// itself, at the request of whichever node the operator is sitting at. So far
// there is one, the context window its agents ask for.

// nodeRequest is a change to a node's settings. The field is a pointer so
// that leaving it out is a request that changes nothing, which is refused,
// rather than a request to reset it to zero.
type nodeRequest struct {
	ContextSize *int `json:"context_size"`
}

func (s *Server) handlePatchNode(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req nodeRequest
	if !decode(w, r, &req) {
		return
	}
	if req.ContextSize == nil {
		fail(w, http.StatusBadRequest, "context_size is required")
		return
	}
	// Checked here, where the operator is, so the answer is the same
	// whichever node the setting is for and nothing travels to be refused.
	if !chat.ValidContextSize(*req.ContextSize) {
		fail(w, http.StatusBadRequest, fmt.Sprintf(
			"context size must be 0, for Ollama's default, or at least %d tokens", chat.MinContextSize))
		return
	}
	nodeID := r.PathValue("id")
	if nodeID == s.svc.Identity().NodeID {
		if s.agents == nil {
			fail(w, peer.NodeWriteStatus(peer.ErrNoModelHost),
				"this node hosts no models: it was started without an Ollama endpoint")
			return
		}
		got, err := s.svc.SetContextSize(r.Context(), *req.ContextSize)
		if err != nil {
			s.failNode(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"node": got})
		return
	}

	node, ok, err := s.node(r, nodeID)
	if err != nil {
		s.failErr(w, err)
		return
	}
	if !ok {
		fail(w, http.StatusNotFound, "no such node: "+nodeID)
		return
	}
	// A build from before the setting existed has no column for it and no
	// endpoint to take it; it would answer a bare 404 that says nothing about
	// why. Say what the operator can do about it instead.
	if node.Schema < store.ContextSizeSchema {
		fail(w, http.StatusConflict, fmt.Sprintf(
			"node %s runs an older build without a context size setting (schema %d); update it", node.Name, node.Schema))
		return
	}
	s.log.Info("forwarding a node settings write to its node", "node", nodeID, "context_size", *req.ContextSize)
	if s.links == nil {
		s.failWith(w, s.proxyError(node.Name, peer.ErrNoRoute))
		return
	}
	got, err := s.links.WriteNodeAt(r.Context(), nodeID, peer.NodeWrite{ContextSize: req.ContextSize})
	if err != nil {
		s.failWith(w, s.proxyError(node.Name, err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": got})
}

// failNode answers a failed local settings write with the mapping the
// proxied path uses, so a client cannot tell which path it took.
func (s *Server) failNode(w http.ResponseWriter, err error) {
	status := peer.NodeWriteStatus(err)
	if status == http.StatusInternalServerError {
		s.log.Error("node settings write failed", "err", err)
		fail(w, status, "internal error")
		return
	}
	fail(w, status, err.Error())
}

// node finds a node in the cluster view by id.
func (s *Server) node(r *http.Request, id string) (chat.Node, bool, error) {
	nodes, err := s.svc.Store().Nodes(r.Context())
	if err != nil {
		return chat.Node{}, false, err
	}
	for _, n := range nodes {
		if n.ID == id {
			return n, true, nil
		}
	}
	return chat.Node{}, false, nil
}

// failModel answers a failed local model write with the same mapping the
// proxied path uses, so a client cannot tell which path it took.
func (s *Server) failModel(w http.ResponseWriter, err error) {
	status := peer.ModelWriteStatus(err)
	if status == http.StatusBadGateway && !errors.Is(err, chat.ErrUnknownModel) {
		// Ollama itself refused or is down. Its message is the useful part.
		s.log.Warn("model write failed", "err", err)
	}
	fail(w, status, err.Error())
}
