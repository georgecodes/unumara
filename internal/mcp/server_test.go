package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type counter struct {
	mu     sync.Mutex
	starts int
	ends   []*Session
	alive  int
}

func newTestServer(t *testing.T, c *counter, tools ...Tool) *httptest.Server {
	t.Helper()
	srv := New(Options{
		Name: "test", Version: "0", Instructions: "be nice",
		SessionTTL: time.Minute,
		Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnSessionStart: func(s *Session) {
			c.mu.Lock()
			c.starts++
			c.mu.Unlock()
			s.State = map[string]int{}
		},
		Keepalive: func(_ context.Context, s *Session) {
			c.mu.Lock()
			c.alive++
			c.mu.Unlock()
		},
		OnSessionEnd: func(s *Session) {
			c.mu.Lock()
			c.ends = append(c.ends, s)
			c.mu.Unlock()
		},
	}, tools...)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts
}

// call posts one JSON-RPC message and returns the response and its body.
func call(t *testing.T, ts *httptest.Server, session string, body string, headers ...string) (*http.Response, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if session != "" {
		req.Header.Set(headerSession, session)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if len(bytes.TrimSpace(data)) > 0 && strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatalf("response is not JSON: %s", data)
		}
	}
	return resp, out
}

func initialize(t *testing.T, ts *httptest.Server) string {
	t.Helper()
	resp, out := call(t, ts, "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","clientInfo":{"name":"t"}}}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initialize: %d %v", resp.StatusCode, out)
	}
	id := resp.Header.Get(headerSession)
	if id == "" {
		t.Fatal("initialize returned no session id")
	}
	return id
}

func result(t *testing.T, out map[string]any) map[string]any {
	t.Helper()
	if e, ok := out["error"]; ok {
		t.Fatalf("unexpected error: %v", e)
	}
	r, ok := out["result"].(map[string]any)
	if !ok {
		t.Fatalf("no result object in %v", out)
	}
	return r
}

func TestInitializeNegotiatesAVersionAndOpensASession(t *testing.T) {
	var c counter
	ts := newTestServer(t, &c)

	resp, out := call(t, ts, "", `{"jsonrpc":"2.0","id":"a","method":"initialize","params":{"protocolVersion":"2025-03-26"}}`)
	r := result(t, out)
	if r["protocolVersion"] != "2025-03-26" {
		t.Errorf("a version we speak should be agreed to, got %v", r["protocolVersion"])
	}
	if out["id"] != "a" {
		t.Errorf("id not echoed: %v", out["id"])
	}
	if r["instructions"] != "be nice" {
		t.Errorf("instructions = %v", r["instructions"])
	}
	if resp.Header.Get(headerSession) == "" {
		t.Error("no session id issued")
	}

	_, out = call(t, ts, "", `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}`)
	if v := result(t, out)["protocolVersion"]; v != LatestVersion() {
		t.Errorf("an unknown version should be answered with the latest, got %v", v)
	}
	if c.starts != 2 {
		t.Errorf("OnSessionStart ran %d times, want 2", c.starts)
	}
	// The initialized notification is accepted with no body.
	resp, _ = call(t, ts, "", `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("notification: %d, want 202", resp.StatusCode)
	}
}

func TestRequestsNeedASession(t *testing.T) {
	var c counter
	ts := newTestServer(t, &c)

	resp, out := call(t, ts, "", `{"jsonrpc":"2.0","id":1,"method":"ping"}`)
	if resp.StatusCode != http.StatusBadRequest || out["error"] == nil {
		t.Errorf("no session header: %d %v, want 400 with an error", resp.StatusCode, out)
	}
	resp, _ = call(t, ts, "nonsense", `{"jsonrpc":"2.0","id":1,"method":"ping"}`)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown session: %d, want 404", resp.StatusCode)
	}

	id := initialize(t, ts)
	_, out = call(t, ts, id, `{"jsonrpc":"2.0","id":7,"method":"ping"}`)
	if r := result(t, out); len(r) != 0 {
		t.Errorf("ping result = %v, want {}", r)
	}
	// JSON-RPC needs result present on a success, even when empty.
	if _, ok := out["result"]; !ok {
		t.Error("ping response lacks a result field")
	}
}

func TestDeleteEndsTheSession(t *testing.T) {
	var c counter
	ts := newTestServer(t, &c)
	id := initialize(t, ts)

	req, _ := http.NewRequest(http.MethodDelete, ts.URL, nil)
	req.Header.Set(headerSession, id)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete: %d", resp.StatusCode)
	}
	if len(c.ends) != 1 || c.ends[0].ID != id {
		t.Errorf("OnSessionEnd not called for the deleted session: %v", c.ends)
	}
	resp, _ = call(t, ts, id, `{"jsonrpc":"2.0","id":1,"method":"ping"}`)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("after delete: %d, want 404", resp.StatusCode)
	}
	// Deleting twice is not found, not a crash.
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("second delete: %d, want 404", resp.StatusCode)
	}
}

func TestSweepExpiresIdleSessionsAndRefreshesLiveOnes(t *testing.T) {
	var c counter
	srv := New(Options{
		SessionTTL: time.Minute,
		Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Keepalive: func(_ context.Context, s *Session) {
			c.mu.Lock()
			c.alive++
			c.mu.Unlock()
		},
		OnSessionEnd: func(s *Session) {
			c.mu.Lock()
			c.ends = append(c.ends, s)
			c.mu.Unlock()
		},
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	id := initialize(t, ts)
	now := time.Now()
	srv.Sweep(context.Background(), now.Add(30*time.Second))
	if c.alive != 1 || len(c.ends) != 0 {
		t.Fatalf("a fresh session should be kept alive, not ended: alive=%d ends=%d", c.alive, len(c.ends))
	}
	srv.Sweep(context.Background(), now.Add(2*time.Minute))
	if len(c.ends) != 1 || c.ends[0].ID != id {
		t.Fatalf("an idle session should have ended: %v", c.ends)
	}
	if srv.Sessions() != 0 {
		t.Error("expired session still held")
	}
	resp, _ := call(t, ts, id, `{"jsonrpc":"2.0","id":1,"method":"ping"}`)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expired session answered %d, want 404", resp.StatusCode)
	}
}

func TestToolsAreListedAndCalled(t *testing.T) {
	var c counter
	echo := Tool{
		Name: "echo", Description: "says it back", ReadOnly: true,
		InputSchema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`),
		Handler: func(_ context.Context, sess *Session, args json.RawMessage) (any, error) {
			var in struct{ Text string }
			if err := json.Unmarshal(args, &in); err != nil {
				return nil, err
			}
			if in.Text == "" {
				return nil, errors.New("text is required")
			}
			// State is the application's: here it counts calls.
			sess.State.(map[string]int)["calls"]++
			return map[string]any{"text": in.Text, "calls": sess.State.(map[string]int)["calls"]}, nil
		},
	}
	boom := Tool{Name: "boom", Description: "fails", Handler: func(context.Context, *Session, json.RawMessage) (any, error) {
		return nil, errors.New("no")
	}}
	ts := newTestServer(t, &c, echo, boom)
	id := initialize(t, ts)

	_, out := call(t, ts, id, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	tools := result(t, out)["tools"].([]any)
	if len(tools) != 2 {
		t.Fatalf("tools = %v", tools)
	}
	first := tools[0].(map[string]any)
	if first["name"] != "boom" {
		t.Errorf("tools should be listed by name; first = %v", first["name"])
	}
	if first["inputSchema"].(map[string]any)["type"] != "object" {
		t.Errorf("a tool without a schema should still describe an object: %v", first["inputSchema"])
	}
	second := tools[1].(map[string]any)
	if second["annotations"].(map[string]any)["readOnlyHint"] != true {
		t.Errorf("read-only tool not annotated: %v", second["annotations"])
	}

	_, out = call(t, ts, id, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi"}}}`)
	r := result(t, out)
	if r["isError"] == true {
		t.Fatalf("echo failed: %v", r)
	}
	content := r["content"].([]any)[0].(map[string]any)
	if content["type"] != "text" || !strings.Contains(content["text"].(string), `"text": "hi"`) {
		t.Errorf("content = %v", content)
	}
	if sc := r["structuredContent"].(map[string]any); sc["text"] != "hi" || sc["calls"] != float64(1) {
		t.Errorf("structuredContent = %v", sc)
	}

	// A handler's error is a tool error in the result, so the model sees it.
	_, out = call(t, ts, id, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"boom"}}`)
	r = result(t, out)
	if r["isError"] != true || r["content"].([]any)[0].(map[string]any)["text"] != "no" {
		t.Errorf("tool error not reported in the result: %v", r)
	}
	_, out = call(t, ts, id, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"echo","arguments":{}}}`)
	if r = result(t, out); r["isError"] != true {
		t.Errorf("a refused argument should be a tool error: %v", r)
	}

	// An unknown tool is a protocol error: the client asked for something
	// that is not on the list.
	_, out = call(t, ts, id, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope"}}`)
	if e, ok := out["error"].(map[string]any); !ok || e["code"] != float64(codeInvalidParams) {
		t.Errorf("unknown tool: %v", out)
	}
	_, out = call(t, ts, id, `{"jsonrpc":"2.0","id":6,"method":"resources/list"}`)
	if e, ok := out["error"].(map[string]any); !ok || e["code"] != float64(codeMethodNotFound) {
		t.Errorf("unknown method: %v", out)
	}
}

func TestMalformedMessages(t *testing.T) {
	var c counter
	ts := newTestServer(t, &c)
	id := initialize(t, ts)

	for _, tc := range []struct {
		name, body string
		code       int
	}{
		{"not json", `{`, codeParseError},
		{"batch", `[{"jsonrpc":"2.0","id":1,"method":"ping"}]`, codeInvalidRequest},
		{"wrong version", `{"jsonrpc":"1.0","id":1,"method":"ping"}`, codeInvalidRequest},
		{"request without id", `{"jsonrpc":"2.0","method":"ping"}`, codeInvalidRequest},
		{"nothing", `{"jsonrpc":"2.0"}`, codeInvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, out := call(t, ts, id, tc.body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Errorf("status %d, want 400", resp.StatusCode)
			}
			e, _ := out["error"].(map[string]any)
			if e == nil || e["code"] != float64(tc.code) {
				t.Errorf("error = %v, want code %d", out["error"], tc.code)
			}
		})
	}

	// A client's response to the server is accepted and ignored.
	resp, _ := call(t, ts, id, `{"jsonrpc":"2.0","id":9,"result":{}}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("client response: %d, want 202", resp.StatusCode)
	}
	resp, out := call(t, ts, id, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, headerProtocol, "1999-01-01")
	if resp.StatusCode != http.StatusBadRequest || out["error"] == nil {
		t.Errorf("unsupported protocol header: %d %v", resp.StatusCode, out)
	}
	resp, _ = call(t, ts, id, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, headerProtocol, "2025-06-18")
	if resp.StatusCode != http.StatusOK {
		t.Errorf("supported protocol header: %d", resp.StatusCode)
	}
}

func TestOriginMustBeOurOwn(t *testing.T) {
	var c counter
	ts := newTestServer(t, &c)
	host := strings.TrimPrefix(ts.URL, "http://")

	resp, _ := call(t, ts, "", `{"jsonrpc":"2.0","id":1,"method":"initialize"}`, "Origin", "http://evil.example")
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("foreign origin: %d, want 403", resp.StatusCode)
	}
	resp, _ = call(t, ts, "", `{"jsonrpc":"2.0","id":1,"method":"initialize"}`, "Origin", "http://"+host)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("own origin: %d, want 200", resp.StatusCode)
	}
}

func TestGetIsNotOffered(t *testing.T) {
	var c counter
	ts := newTestServer(t, &c)
	resp, err := ts.Client().Get(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") == "" {
		t.Errorf("GET: %d Allow=%q, want 405 naming the methods", resp.StatusCode, resp.Header.Get("Allow"))
	}
}
