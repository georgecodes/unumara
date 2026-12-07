package api

import (
	"errors"
	"net/http"

	"unumara/internal/chat"
	"unumara/internal/peer"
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
