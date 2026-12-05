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

// ErrPromptDeleted is returned for a saved prompt that has been removed.
var ErrPromptDeleted = errors.New("that prompt has been deleted")

// Limits on a saved prompt.
const (
	// MaxPromptRunes caps the prompt text. Roomier than a persona, since a
	// prompt carries the whole protocol; the model's context is the real
	// limit.
	MaxPromptRunes = 16000
	// MaxPromptNameRunes caps the label. A prompt's name is never a
	// participant's, so it need not follow the participant rules.
	MaxPromptNameRunes = 64
)

// PromptSpec is a requested prompt. Empty fields mean "leave alone" on an
// update; a create needs both.
type PromptSpec struct {
	Name string  `json:"name"`
	Text *string `json:"text"`
}

// Prompts lists the saved system prompts.
func (s *Service) Prompts(ctx context.Context) ([]chat.Prompt, error) {
	return s.store.Prompts(ctx)
}

// Prompt returns one live prompt by id.
func (s *Service) Prompt(ctx context.Context, id string) (chat.Prompt, error) {
	p, err := s.store.Prompt(ctx, id)
	if err != nil {
		return chat.Prompt{}, err
	}
	if p.Deleted {
		return chat.Prompt{}, ErrPromptDeleted
	}
	return p, nil
}

// PromptText returns the text an agent's turn should be built on: the saved
// prompt it names, or empty for the built-in. A prompt that is gone — deleted
// after the agent was pointed at it, or not replicated here yet — is
// reported, and the caller decides whether to fall back.
func (s *Service) PromptText(ctx context.Context, id string) (string, error) {
	if id == "" {
		return "", nil
	}
	p, err := s.Prompt(ctx, id)
	if err != nil {
		return "", err
	}
	return p.Text, nil
}

// CreatePrompt saves a new system prompt. Any node may do this: a prompt
// describes no hardware, so there is no home to defer to.
func (s *Service) CreatePrompt(ctx context.Context, spec PromptSpec) (chat.Prompt, error) {
	var p chat.Prompt
	if err := applyPromptSpec(&p, spec); err != nil {
		return chat.Prompt{}, err
	}
	if p.Name == "" {
		return chat.Prompt{}, fmt.Errorf("%w: a name is required", ErrInvalid)
	}
	if p.Text == "" {
		return chat.Prompt{}, fmt.Errorf("%w: the prompt text is required", ErrInvalid)
	}
	free, err := s.store.PromptNameAvailable(ctx, p.Name, "")
	if err != nil {
		return chat.Prompt{}, err
	}
	if !free {
		return chat.Prompt{}, store.ErrPromptNameTaken
	}

	id, err := store.NewPromptID()
	if err != nil {
		return chat.Prompt{}, err
	}
	p.ID = id
	p.CreatedBy = s.id.NodeID
	p.CreatedAt = time.Now()
	p.Updated = s.clock.Now()
	if err := s.store.PutPrompt(ctx, p); err != nil {
		return chat.Prompt{}, err
	}
	s.log.Info("prompt saved", "prompt", p.ID, "name", p.Name)
	s.publish(Event{Kind: EventPrompt, PromptInfo: &p})
	return p, nil
}

// UpdatePrompt changes a saved prompt. Agents that name it pick the new text
// up on their next turn, on whichever node runs them, once the record has
// replicated there.
func (s *Service) UpdatePrompt(ctx context.Context, id string, spec PromptSpec) (chat.Prompt, error) {
	p, err := s.store.Prompt(ctx, id)
	if err != nil {
		return chat.Prompt{}, err
	}
	if p.Deleted {
		return chat.Prompt{}, ErrPromptDeleted
	}
	before := p.Name
	if err := applyPromptSpec(&p, spec); err != nil {
		return chat.Prompt{}, err
	}
	if p.Text == "" {
		return chat.Prompt{}, fmt.Errorf("%w: the prompt text is required", ErrInvalid)
	}
	if !strings.EqualFold(before, p.Name) {
		free, err := s.store.PromptNameAvailable(ctx, p.Name, p.ID)
		if err != nil {
			return chat.Prompt{}, err
		}
		if !free {
			return chat.Prompt{}, store.ErrPromptNameTaken
		}
	}
	p.Updated = s.clock.Now()
	if err := s.store.PutPrompt(ctx, p); err != nil {
		return chat.Prompt{}, err
	}
	s.log.Info("prompt changed", "prompt", p.ID, "name", p.Name)
	s.publish(Event{Kind: EventPrompt, PromptInfo: &p})
	return p, nil
}

// DeletePrompt tombstones a prompt. Deleting one twice is not an error.
//
// Agents still naming it are not touched: their records belong to their home
// nodes, and the reference may well be what the operator wants to keep while
// they write a replacement. Each such agent falls back to the built-in prompt
// and says so in its status.
func (s *Service) DeletePrompt(ctx context.Context, id string) error {
	p, err := s.store.Prompt(ctx, id)
	if err != nil {
		return err
	}
	if p.Deleted {
		return nil
	}
	p.Deleted = true
	p.Updated = s.clock.Now()
	if err := s.store.PutPrompt(ctx, p); err != nil {
		return err
	}
	s.log.Info("prompt deleted", "prompt", p.ID, "name", p.Name)
	s.publish(Event{Kind: EventPrompt, PromptInfo: &p})
	return nil
}

// ApplyPrompt folds a prompt replicated from a peer into this replica,
// settling by last-writer-wins on its stamp, exactly as ApplyTemplate does.
func (s *Service) ApplyPrompt(ctx context.Context, p chat.Prompt, from string) (bool, error) {
	if _, err := s.clock.Observe(p.Updated); err != nil {
		s.log.Warn("peer clock drift", "peer", p.Updated.Node, "err", err)
	}
	changed, err := s.store.UpsertPrompt(ctx, p)
	if err != nil || !changed {
		return false, err
	}
	s.publish(Event{Kind: EventPrompt, PromptInfo: &p, From: from})
	return true, nil
}

// requirePrompt checks that a prompt an agent or template is being pointed at
// exists here and is live. The empty id is the built-in prompt and always
// passes.
func (s *Service) requirePrompt(ctx context.Context, id string) error {
	if id == "" {
		return nil
	}
	_, err := s.Prompt(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("%w: no such prompt %q", store.ErrNotFound, id)
	}
	return err
}

// applyPromptSpec folds a spec onto a prompt, validating as it goes.
func applyPromptSpec(p *chat.Prompt, spec PromptSpec) error {
	if spec.Name != "" {
		name := strings.TrimSpace(spec.Name)
		if name == "" || utf8.RuneCountInString(name) > MaxPromptNameRunes || strings.ContainsAny(name, "\r\n\t") {
			return fmt.Errorf("%w: a prompt name is one line of at most %d characters", ErrInvalid, MaxPromptNameRunes)
		}
		p.Name = name
	}
	if spec.Text != nil {
		if utf8.RuneCountInString(*spec.Text) > MaxPromptRunes {
			return fmt.Errorf("%w: the prompt is longer than %d characters", ErrInvalid, MaxPromptRunes)
		}
		p.Text = strings.TrimSpace(*spec.Text)
	}
	return nil
}
