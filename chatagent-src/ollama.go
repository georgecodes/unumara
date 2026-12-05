package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// OllamaMessage is one turn in an Ollama chat request.
type OllamaMessage struct {
	Role      string     `json:"role"`
	Content   string     `json:"content"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"` // assistant turns that called tools
	ToolName  string     `json:"tool_name,omitempty"`  // role "tool": which tool this result is for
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

// ChatResult is what the model answered: text and/or tool calls.
type ChatResult struct {
	Content   string
	ToolCalls []ToolCall
}

// Ollama is a minimal client for the Ollama HTTP API (/api/chat, /api/show).
type Ollama struct {
	base  string
	model string
	http  *http.Client
	// think is sent as the "think" option when the model advertises the
	// thinking capability; nil means the field is omitted entirely.
	think *bool
	// SupportsTools is set by Probe when the model advertises tool calling.
	SupportsTools bool
}

func NewOllama(endpoint, model string) *Ollama {
	return &Ollama{
		base:  strings.TrimRight(endpoint, "/"),
		model: model,
		http:  &http.Client{Timeout: 5 * time.Minute},
	}
}

// Probe checks the model exists and records its capabilities: thinking is
// switched off when supported (slow and pointless in chat), and tool support
// decides how actions are offered to the model.
func (o *Ollama) Probe(ctx context.Context) error {
	body, _ := json.Marshal(map[string]string{"model": o.model})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.base+"/api/show", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.http.Do(req)
	if err != nil {
		return fmt.Errorf("ollama unreachable at %s: %w", o.base, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("ollama: model %q: %s", o.model, strings.TrimSpace(string(data)))
	}
	var show struct {
		Capabilities []string `json:"capabilities"`
	}
	_ = json.Unmarshal(data, &show)
	for _, c := range show.Capabilities {
		switch c {
		case "thinking":
			f := false
			o.think = &f
		case "tools":
			o.SupportsTools = true
		}
	}
	return nil
}

// Chat runs one non-streaming completion. tools may be nil.
func (o *Ollama) Chat(ctx context.Context, messages []OllamaMessage, tools []Tool) (*ChatResult, error) {
	reqBody := map[string]any{
		"model":    o.model,
		"messages": messages,
		"stream":   false,
		"options": map[string]any{
			"temperature": 0.8,
		},
	}
	if len(tools) > 0 {
		reqBody["tools"] = tools
	}
	if o.think != nil {
		reqBody["think"] = *o.think
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.base+"/api/chat", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ollama: %d %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	var res struct {
		Message struct {
			Content   string     `json:"content"`
			ToolCalls []ToolCall `json:"tool_calls"`
		} `json:"message"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	if res.Error != "" {
		return nil, fmt.Errorf("ollama: %s", res.Error)
	}
	return &ChatResult{Content: res.Message.Content, ToolCalls: res.Message.ToolCalls}, nil
}
