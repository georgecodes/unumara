package api

import (
	"errors"
	"net/http"

	"chatagents/internal/agent"
	"chatagents/internal/room"
	"chatagents/internal/store"
)

// Prompt endpoints: saved system prompts.
//
// Like a template, a prompt is read and written locally whichever node serves
// the request, and replicates from there last-writer-wins. The list carries
// the built-in prompt's text too, so a client can offer it as the starting
// point for a new one: the usual edit is a tweak to the wording, not a prompt
// written from nothing.

func (s *Server) handleListPrompts(w http.ResponseWriter, r *http.Request) {
	prompts, err := s.svc.Prompts(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"prompts":      prompts,
		"default":      agent.DefaultPrompt,
		"placeholders": agent.Placeholders,
	})
}

func (s *Server) handleCreatePrompt(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.PromptSpec
	if !decode(w, r, &spec) {
		return
	}
	p, err := s.svc.CreatePrompt(r.Context(), spec)
	if err != nil {
		s.failPrompt(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

func (s *Server) handlePatchPrompt(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.PromptSpec
	if !decode(w, r, &spec) {
		return
	}
	p, err := s.svc.UpdatePrompt(r.Context(), r.PathValue("id"), spec)
	if err != nil {
		s.failPrompt(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleDeletePrompt(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if err := s.svc.DeletePrompt(r.Context(), r.PathValue("id")); err != nil {
		s.failPrompt(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// failPrompt maps a prompt-write error to a status.
func (s *Server) failPrompt(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		fail(w, http.StatusNotFound, "no such prompt")
	case errors.Is(err, room.ErrPromptDeleted):
		fail(w, http.StatusGone, err.Error())
	case errors.Is(err, store.ErrPromptNameTaken), errors.Is(err, ErrPromptUnsupported):
		fail(w, http.StatusConflict, err.Error())
	case errors.Is(err, room.ErrInvalid):
		fail(w, http.StatusBadRequest, err.Error())
	default:
		s.failErr(w, err)
	}
}
