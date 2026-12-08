package main

import (
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfigKeysAreFlagNamesAndParseLikeFlags(t *testing.T) {
	cfg, err := parseConfig(`{
		"name": "phone", "addr": "127.0.0.1:0", "presence-ttl": "2m",
		"debug-prompts": true, "agent-concurrency": 2, "ollama": "",
		"peer": ["a:1", "b:2"], "cluster-key": "k"
	}`)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Name != "phone" || cfg.PresenceTTL != 2*time.Minute || !cfg.DebugPrompts ||
		cfg.AgentConcurrency != 2 || cfg.OllamaURL != "" || cfg.ClusterKey != "k" {
		t.Errorf("parsed %+v", cfg)
	}
	if strings.Join(cfg.Peers, ",") != "a:1,b:2" {
		t.Errorf("peers %v", cfg.Peers)
	}
	// Left out means the flag's default, not the zero value.
	if cfg.InitialRoom != "lounge" || cfg.MCPAccess != "read" {
		t.Errorf("defaults not kept: room %q mcp %q", cfg.InitialRoom, cfg.MCPAccess)
	}
}

func TestConfigRejectsUnknownAndMalformedSettings(t *testing.T) {
	for _, in := range []string{
		`{"adress": "x"}`,          // typo: must be refused, not ignored
		`{"presence-ttl": "soon"}`, // the flag's own parse error
		`{"addr": {"host": "x"}}`,  // an object is not a flag value
		`[1,2]`,
	} {
		if _, err := parseConfig(in); err == nil {
			t.Errorf("%s accepted", in)
		}
	}
	if _, err := parseConfig(""); err != nil {
		t.Errorf("empty config should mean defaults: %v", err)
	}
}

func TestStartStatusStop(t *testing.T) {
	t.Cleanup(func() { _ = stopNode() })
	db := filepath.Join(t.TempDir(), "n.db")
	cfg := `{"name":"t","addr":"127.0.0.1:0","peer-addr":"127.0.0.1:0","ollama":"","cluster-key":"k","db":` + quote(db) + `}`

	if s := status(); s.Running {
		t.Fatal("running before start")
	}
	if err := start(cfg); err != nil {
		t.Fatal(err)
	}
	if err := start(cfg); err == nil {
		t.Error("second start accepted while running")
	}
	s := status()
	if !s.Running || s.Client == "" || s.Peer == "" || !s.TLS || s.Node != "t" || s.ID == "" {
		t.Fatalf("status %+v", s)
	}
	resp, err := http.Get("http://" + s.Client + "/api/cluster")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET /api/cluster: %s", resp.Status)
	}

	if err := stopNode(); err != nil {
		t.Fatal(err)
	}
	if err := stopNode(); err == nil {
		t.Error("stop accepted when not running")
	}
	if s := status(); s.Running || s.Error != "" {
		t.Errorf("after stop: %+v", s)
	}
	// The replica is released: the same path starts again.
	if err := start(cfg); err != nil {
		t.Fatal(err)
	}
}

func quote(s string) string { return `"` + strings.ReplaceAll(s, `\`, `\\`) + `"` }
