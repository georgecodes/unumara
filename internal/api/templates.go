package api

import (
	"errors"
	"net/http"

	"chatagents/internal/room"
	"chatagents/internal/store"
)

// Template endpoints: saved agent descriptions.
//
// A template is read and written locally, whichever node serves the request.
// Unlike an agent it describes no hardware, so there is no home node to defer
// to and nothing is proxied: the record replicates from here and settles
// last-writer-wins, as a room's does.

func (s *Server) handleListTemplates(w http.ResponseWriter, r *http.Request) {
	templates, err := s.svc.Templates(r.Context())
	if err != nil {
		s.failErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"templates": templates})
}

func (s *Server) handleCreateTemplate(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.TemplateSpec
	if !decode(w, r, &spec) {
		return
	}
	t, err := s.svc.CreateTemplate(r.Context(), spec)
	if err != nil {
		s.failTemplate(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

func (s *Server) handlePatchTemplate(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var spec room.TemplateSpec
	if !decode(w, r, &spec) {
		return
	}
	t, err := s.svc.UpdateTemplate(r.Context(), r.PathValue("id"), spec)
	if err != nil {
		s.failTemplate(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleDeleteTemplate(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if err := s.svc.DeleteTemplate(r.Context(), r.PathValue("id")); err != nil {
		s.failTemplate(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// failTemplate maps a template-write error to a status.
func (s *Server) failTemplate(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		fail(w, http.StatusNotFound, "no such template")
	case errors.Is(err, room.ErrTemplateDeleted):
		fail(w, http.StatusGone, err.Error())
	case errors.Is(err, store.ErrTemplateNameTaken):
		fail(w, http.StatusConflict, err.Error())
	default:
		s.failErr(w, err)
	}
}
