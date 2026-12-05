package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// usernameRe mirrors components/schemas/Username in openapi.yaml.
var usernameRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,32}$`)

// Message is a single chat message as returned by POST /api/chat.
type Message struct {
	ID        int64     `json:"id"`
	Kind      string    `json:"kind"` // "chat" or "action"
	Username  string    `json:"username"`
	Text      string    `json:"text"`
	Actor     string    `json:"actor,omitempty"`     // action only
	Recipient string    `json:"recipient,omitempty"` // action with a recipient only
	Mentions  []string  `json:"mentions"`
	CreatedAt time.Time `json:"created_at"`
}

// IsAction reports whether the message is a system notice (an action or the
// end of the chat) rather than something a user wrote.
func (m Message) IsAction() bool { return m.Kind == "action" || m.Kind == "end" }

// IsEnd reports whether the message is the notice that ended the chat.
func (m Message) IsEnd() bool { return m.Kind == "end" }

// From returns who is responsible for the message: the author of a chat
// message or the actor of an action notice.
func (m Message) From() string {
	if m.IsAction() && m.Actor != "" {
		return m.Actor
	}
	return m.Username
}

// Room is the room state carried on every hello and update response.
type Room struct {
	Ended   bool       `json:"ended"`
	EndedAt *time.Time `json:"ended_at,omitempty"`
	EndedBy string     `json:"ended_by,omitempty"`
	Reason  string     `json:"reason,omitempty"`
}

// ChatResponse is the body of a successful POST /api/chat, /api/action or /api/chat/end.
type ChatResponse struct {
	Messages []Message `json:"messages"`
	Users    []string  `json:"users"`
	Room     Room      `json:"room"`
}

// APIError is a non-2xx reply from the chat server.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("chat server: %d %s", e.Status, e.Message)
}

// ErrUnauthorized is returned when the server rejects the session (401).
var ErrUnauthorized = errors.New("session rejected")

// ErrNameTaken is returned when hello gets a 409.
var ErrNameTaken = errors.New("username already in use")

// ErrEnded is returned when posting is refused (409) because the chat has ended.
var ErrEnded = errors.New("the chat has ended")

// Chatroom is a client for the chat protocol in openapi.yaml.
type Chatroom struct {
	base     string
	http     *http.Client
	Username string
	token    string
}

func NewChatroom(endpoint string) *Chatroom {
	return &Chatroom{
		base: strings.TrimRight(endpoint, "/"),
		http: &http.Client{Timeout: 15 * time.Second},
	}
}

func (c *Chatroom) post(ctx context.Context, path string, body any, out any) error {
	buf, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(data, &e)
		if e.Error == "" {
			e.Error = strings.TrimSpace(string(data))
		}
		switch resp.StatusCode {
		case http.StatusUnauthorized:
			return fmt.Errorf("%w: %s", ErrUnauthorized, e.Error)
		case http.StatusConflict:
			if path == "/api/chat/hello" {
				return fmt.Errorf("%w: %s", ErrNameTaken, e.Error)
			}
			return fmt.Errorf("%w: %s", ErrEnded, e.Error)
		}
		return &APIError{Status: resp.StatusCode, Message: e.Error}
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

// Hello joins the room under the given username and stores the session token.
// It returns the room state so a caller can tell whether the chat has ended.
func (c *Chatroom) Hello(ctx context.Context, username string) (Room, error) {
	var res struct {
		Username string `json:"username"`
		Token    string `json:"token"`
		Room     Room   `json:"room"`
	}
	err := c.post(ctx, "/api/chat/hello", map[string]string{"username": username}, &res)
	if err != nil {
		return Room{}, err
	}
	c.Username = res.Username
	c.token = res.Token
	return res.Room, nil
}

// Chat posts text (or nothing when empty) and returns messages newer than since.
func (c *Chatroom) Chat(ctx context.Context, text string, since int64) (*ChatResponse, error) {
	body := map[string]any{
		"username": c.Username,
		"token":    c.token,
		"text":     text,
		"since":    since,
	}
	var res ChatResponse
	if err := c.post(ctx, "/api/chat", body, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// Action announces that the caller did something; recipient may be empty.
// Like Chat it returns messages newer than since.
func (c *Chatroom) Action(ctx context.Context, text, recipient string, since int64) (*ChatResponse, error) {
	body := map[string]any{
		"username": c.Username,
		"token":    c.token,
		"text":     text,
		"since":    since,
	}
	if recipient != "" {
		body["recipient"] = recipient
	}
	var res ChatResponse
	if err := c.post(ctx, "/api/action", body, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// End ends the chat for everyone. reason may be empty. Like Chat it returns
// messages newer than since, including the end notice.
func (c *Chatroom) End(ctx context.Context, reason string, since int64) (*ChatResponse, error) {
	body := map[string]any{
		"username": c.Username,
		"token":    c.token,
		"since":    since,
	}
	if reason != "" {
		body["reason"] = reason
	}
	var res ChatResponse
	if err := c.post(ctx, "/api/chat/end", body, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// Bye releases the username immediately.
func (c *Chatroom) Bye(ctx context.Context) error {
	if c.token == "" {
		return nil
	}
	return c.post(ctx, "/api/chat/bye", map[string]string{
		"username": c.Username,
		"token":    c.token,
	}, nil)
}
