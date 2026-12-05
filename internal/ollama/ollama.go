// Package ollama is a minimal client for the Ollama HTTP API: the model
// inventory, a model's capabilities, and one-shot chat completions.
//
// It is deliberately small. Only what the agent runtime needs is here, so
// there is nothing to keep in step with the rest of Ollama's surface.
package ollama

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// Message is one turn in a chat request.
type Message struct {
	Role      string     `json:"role"`
	Content   string     `json:"content"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"` // assistant turns that called tools
	ToolName  string     `json:"tool_name,omitempty"`  // role "tool": which tool this answers
}

// ToolCall is a model's request to invoke a tool.
type ToolCall struct {
	Function struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	} `json:"function"`
}

// Tool is a function the model may call.
type Tool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string         `json:"name"`
		Description string         `json:"description"`
		Parameters  map[string]any `json:"parameters"`
	} `json:"function"`
}

// Result is what the model answered: text, tool calls, or both.
type Result struct {
	Content   string
	ToolCalls []ToolCall
}

// Capabilities are the features a model advertises.
type Capabilities struct {
	// Tools is true when the model supports native tool calling.
	Tools bool
	// Thinking is true when the model has a separate reasoning mode. The
	// agent turns it off: it is slow and the output is discarded anyway.
	Thinking bool
}

// Client talks to one Ollama instance.
type Client struct {
	base string
	http *http.Client

	// caps memoises per-model capabilities. /api/show is a round trip per
	// call otherwise, and a model's capabilities do not change while it is
	// installed.
	mu   sync.Mutex
	caps map[string]Capabilities
}

// New returns a client for the Ollama instance at endpoint.
func New(endpoint string) *Client {
	return &Client{
		base: strings.TrimRight(endpoint, "/"),
		// Generous: a large model on a busy machine can take minutes for one
		// reply, and cutting it off mid-sentence is worse than waiting.
		http: &http.Client{Timeout: 10 * time.Minute},
		caps: map[string]Capabilities{},
	}
}

// Endpoint returns the base URL this client talks to.
func (c *Client) Endpoint() string { return c.base }

// Models lists the models installed locally, sorted by name. This is what a
// node publishes to the cluster so an operator anywhere can pick one.
func (c *Client) Models(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/api/tags", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ollama unreachable at %s: %w", c.base, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ollama: /api/tags: %s: %s", resp.Status, strings.TrimSpace(string(data)))
	}
	var out struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(out.Models))
	for _, m := range out.Models {
		if m.Name != "" {
			names = append(names, m.Name)
		}
	}
	slices.Sort(names)
	return names, nil
}

// Capabilities reports what a model supports, asking Ollama once per model.
func (c *Client) Capabilities(ctx context.Context, model string) (Capabilities, error) {
	c.mu.Lock()
	if caps, ok := c.caps[model]; ok {
		c.mu.Unlock()
		return caps, nil
	}
	c.mu.Unlock()

	body, err := json.Marshal(map[string]string{"model": model})
	if err != nil {
		return Capabilities{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/api/show", bytes.NewReader(body))
	if err != nil {
		return Capabilities{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return Capabilities{}, fmt.Errorf("ollama unreachable at %s: %w", c.base, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode != http.StatusOK {
		return Capabilities{}, fmt.Errorf("ollama: model %q: %s", model, strings.TrimSpace(string(data)))
	}
	var show struct {
		Capabilities []string `json:"capabilities"`
	}
	if err := json.Unmarshal(data, &show); err != nil {
		return Capabilities{}, err
	}
	var caps Capabilities
	for _, name := range show.Capabilities {
		switch name {
		case "tools":
			caps.Tools = true
		case "thinking":
			caps.Thinking = true
		}
	}
	c.mu.Lock()
	c.caps[model] = caps
	c.mu.Unlock()
	return caps, nil
}

// Request is one completion.
type Request struct {
	Model       string
	Messages    []Message
	Tools       []Tool
	Temperature float64
	// NoThinking switches off a model's reasoning mode when it has one.
	NoThinking bool
	// OnProgress, when set, makes the completion stream and is called with
	// the text generated so far each time more arrives. It is called from the
	// goroutine running Chat and must not block for long: the socket is not
	// being read while it runs. The final Result is the same either way, so a
	// caller that only wants the answer leaves it nil.
	OnProgress func(content string)
}

// Chat runs one completion and returns the whole reply.
//
// With OnProgress set the request streams, and Ollama answers with one JSON
// object per line, each carrying a fragment of the message, until one marked
// done. Without it the request asks for a single object. Both are read by the
// same loop: a decoder over the body yields one object or many, and the
// fragments are folded into one Result, so the two shapes are one code path
// and a server that ignores the stream flag — older Ollamas do, when tools
// are supplied — is handled without noticing.
func (c *Client) Chat(ctx context.Context, req Request) (*Result, error) {
	body := map[string]any{
		"model":    req.Model,
		"messages": req.Messages,
		"stream":   req.OnProgress != nil,
		"options":  map[string]any{"temperature": req.Temperature},
	}
	if len(req.Tools) > 0 {
		body["tools"] = req.Tools
	}
	if req.NoThinking {
		body["think"] = false
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/api/chat", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("ollama at %s: %w", c.base, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, fmt.Errorf("ollama: %s: %s", resp.Status, strings.TrimSpace(string(data)))
	}

	// One chunk of a reply. A non-streaming answer is a single chunk with
	// the whole message in it.
	type chunk struct {
		Message struct {
			Content   string     `json:"content"`
			ToolCalls []ToolCall `json:"tool_calls"`
		} `json:"message"`
		Done  bool   `json:"done"`
		Error string `json:"error"`
	}
	dec := json.NewDecoder(io.LimitReader(resp.Body, 32<<20))
	var out Result
	var content strings.Builder
	for n := 0; ; n++ {
		var ch chunk
		if err := dec.Decode(&ch); err != nil {
			if err == io.EOF && n > 0 {
				// The stream ended without a done marker. Take what came:
				// cutting a reply short at the boundary Ollama chose is
				// better than throwing away a whole generation.
				break
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("ollama: reading reply: %w", err)
		}
		if ch.Error != "" {
			return nil, fmt.Errorf("ollama: %s", ch.Error)
		}
		content.WriteString(ch.Message.Content)
		out.ToolCalls = append(out.ToolCalls, ch.Message.ToolCalls...)
		if req.OnProgress != nil && ch.Message.Content != "" {
			req.OnProgress(content.String())
		}
		if ch.Done {
			break
		}
	}
	out.Content = content.String()
	return &out, nil
}
