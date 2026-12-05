package room

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"chatagents/internal/chat"
	"chatagents/internal/store"
)

// ErrTemplateDeleted is returned for a template that has been removed.
var ErrTemplateDeleted = errors.New("that template has been deleted")

// TemplateSpec is a requested template. As with AgentSpec, empty fields mean
// "leave alone" on an update and "use the default" on a create.
type TemplateSpec struct {
	Name    string            `json:"name"`
	Model   string            `json:"model"`
	Persona *string           `json:"persona"`
	Prompt  *string           `json:"prompt"`
	Mode    chat.AgentMode    `json:"mode"`
	Params  *chat.AgentParams `json:"params"`
}

// Templates lists the saved agent templates.
func (s *Service) Templates(ctx context.Context) ([]chat.AgentTemplate, error) {
	return s.store.Templates(ctx)
}

// Template returns one live template by id.
func (s *Service) Template(ctx context.Context, id string) (chat.AgentTemplate, error) {
	t, err := s.store.Template(ctx, id)
	if err != nil {
		return chat.AgentTemplate{}, err
	}
	if t.Deleted {
		return chat.AgentTemplate{}, ErrTemplateDeleted
	}
	return t, nil
}

// CreateTemplate saves a new agent description. Any node may do this: a
// template describes no hardware, so there is no home to defer to.
func (s *Service) CreateTemplate(ctx context.Context, spec TemplateSpec) (chat.AgentTemplate, error) {
	t := chat.AgentTemplate{
		Mode:   chat.ModePassive,
		Params: chat.DefaultAgentParams(),
	}
	if err := applyTemplateSpec(&t, spec); err != nil {
		return chat.AgentTemplate{}, err
	}
	if err := s.requirePrompt(ctx, t.Prompt); err != nil {
		return chat.AgentTemplate{}, err
	}
	if t.Name == "" {
		return chat.AgentTemplate{}, fmt.Errorf("%w: a name is required", ErrInvalid)
	}
	free, err := s.store.TemplateNameAvailable(ctx, t.Name, "")
	if err != nil {
		return chat.AgentTemplate{}, err
	}
	if !free {
		return chat.AgentTemplate{}, store.ErrTemplateNameTaken
	}

	id, err := store.NewTemplateID()
	if err != nil {
		return chat.AgentTemplate{}, err
	}
	t.ID = id
	t.CreatedBy = s.id.NodeID
	t.CreatedAt = time.Now()
	t.Updated = s.clock.Now()
	if err := s.store.PutTemplate(ctx, t); err != nil {
		return chat.AgentTemplate{}, err
	}
	s.log.Info("template saved", "template", t.ID, "name", t.Name, "model", t.Model)
	s.publish(Event{Kind: EventTemplate, TemplateInfo: &t})
	return t, nil
}

// UpdateTemplate changes a saved description.
func (s *Service) UpdateTemplate(ctx context.Context, id string, spec TemplateSpec) (chat.AgentTemplate, error) {
	t, err := s.store.Template(ctx, id)
	if err != nil {
		return chat.AgentTemplate{}, err
	}
	if t.Deleted {
		return chat.AgentTemplate{}, ErrTemplateDeleted
	}
	before := t.Name
	if err := applyTemplateSpec(&t, spec); err != nil {
		return chat.AgentTemplate{}, err
	}
	if spec.Prompt != nil {
		if err := s.requirePrompt(ctx, t.Prompt); err != nil {
			return chat.AgentTemplate{}, err
		}
	}
	if !strings.EqualFold(before, t.Name) {
		free, err := s.store.TemplateNameAvailable(ctx, t.Name, t.ID)
		if err != nil {
			return chat.AgentTemplate{}, err
		}
		if !free {
			return chat.AgentTemplate{}, store.ErrTemplateNameTaken
		}
	}
	t.Updated = s.clock.Now()
	if err := s.store.PutTemplate(ctx, t); err != nil {
		return chat.AgentTemplate{}, err
	}
	s.log.Info("template changed", "template", t.ID, "name", t.Name, "model", t.Model)
	s.publish(Event{Kind: EventTemplate, TemplateInfo: &t})
	return t, nil
}

// DeleteTemplate tombstones a template. Deleting one twice is not an error.
func (s *Service) DeleteTemplate(ctx context.Context, id string) error {
	t, err := s.store.Template(ctx, id)
	if err != nil {
		return err
	}
	if t.Deleted {
		return nil
	}
	t.Deleted = true
	t.Updated = s.clock.Now()
	if err := s.store.PutTemplate(ctx, t); err != nil {
		return err
	}
	s.log.Info("template deleted", "template", t.ID, "name", t.Name)
	s.publish(Event{Kind: EventTemplate, TemplateInfo: &t})
	return nil
}

// ApplyTemplate folds a template replicated from a peer into this replica,
// settling by last-writer-wins on its stamp. Unlike ApplyAgent there is no
// home to defer to: a peer's copy of a template this node wrote may well be
// newer, if somebody edited it from there.
func (s *Service) ApplyTemplate(ctx context.Context, t chat.AgentTemplate, from string) (bool, error) {
	if _, err := s.clock.Observe(t.Updated); err != nil {
		s.log.Warn("peer clock drift", "peer", t.Updated.Node, "err", err)
	}
	changed, err := s.store.UpsertTemplate(ctx, t)
	if err != nil || !changed {
		return false, err
	}
	s.publish(Event{Kind: EventTemplate, TemplateInfo: &t, From: from})
	return true, nil
}

// FromTemplate expands an agent spec that names a template: whatever the spec
// leaves unsaid is taken from the template, and the template reference is
// cleared so the result can be written anywhere without being resolved again.
//
// It is done on the node that took the operator's request rather than on the
// agent's home node, for the same reason a create carries its room: templates
// replicate asynchronously, and the node the operator is sitting at is the one
// certain to hold what they just saved.
func (s *Service) FromTemplate(ctx context.Context, spec AgentSpec) (AgentSpec, error) {
	if spec.Template == "" {
		return spec, nil
	}
	t, err := s.Template(ctx, spec.Template)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return spec, fmt.Errorf("%w: no such template %q", store.ErrNotFound, spec.Template)
		}
		return spec, err
	}
	if spec.Name == "" {
		spec.Name = t.Name
	}
	if spec.Model == "" {
		spec.Model = t.Model
	}
	if spec.Persona == nil {
		persona := t.Persona
		spec.Persona = &persona
	}
	if spec.Prompt == nil {
		prompt := t.Prompt
		spec.Prompt = &prompt
	}
	if spec.Mode == "" {
		spec.Mode = t.Mode
	}
	if spec.Params == nil {
		params := t.Params
		spec.Params = &params
	}
	spec.Template = ""
	return spec, nil
}

// applyTemplateSpec folds a spec onto a template, validating as it goes. The
// rules are the agent's: a template's name is what the agent made from it will
// be called by default, and its persona and knobs are stored verbatim, so they
// must be acceptable to CreateAgent as they stand.
func applyTemplateSpec(t *chat.AgentTemplate, spec TemplateSpec) error {
	if spec.Name != "" {
		name := strings.TrimSpace(spec.Name)
		if !chat.ValidName(name) {
			return ErrBadName
		}
		if strings.EqualFold(name, chat.SystemAuthor) {
			return fmt.Errorf("%w: %q is reserved for the room itself", ErrInvalid, chat.SystemAuthor)
		}
		t.Name = name
	}
	if spec.Model != "" {
		t.Model = strings.TrimSpace(spec.Model)
	}
	if spec.Persona != nil {
		if utf8.RuneCountInString(*spec.Persona) > MaxPersonaRunes {
			return fmt.Errorf("%w: personality is longer than %d characters", ErrInvalid, MaxPersonaRunes)
		}
		t.Persona = strings.TrimSpace(*spec.Persona)
	}
	if spec.Prompt != nil {
		t.Prompt = strings.TrimSpace(*spec.Prompt)
	}
	if spec.Mode != "" {
		if !spec.Mode.Valid() {
			return fmt.Errorf("%w: unknown mode %q; want passive or assertive", ErrInvalid, spec.Mode)
		}
		t.Mode = spec.Mode
	}
	if spec.Params != nil {
		if err := validateParams(*spec.Params); err != nil {
			return err
		}
		t.Params = *spec.Params
	}
	return nil
}
