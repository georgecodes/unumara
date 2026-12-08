package node

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

// testConfig is the defaults with the paths and ports a test can own: an
// ephemeral client port, no agents, and a fresh replica.
func testConfig(t *testing.T) Config {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfg := Flags(fs)
	cfg.Name = "t"
	cfg.Addr = "127.0.0.1:0"
	cfg.PeerAddr = "127.0.0.1:0"
	cfg.DBPath = filepath.Join(t.TempDir(), "node.db")
	cfg.OllamaURL = ""
	return *cfg
}

func clusterJSON(t *testing.T, addr string) map[string]any {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + addr + "/api/cluster")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/cluster: %s", resp.Status)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestStartServesTheClientAPIAndCloses(t *testing.T) {
	cfg := testConfig(t)
	n, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if n.PeerAddr() != "" || n.TLS() {
		t.Errorf("standalone node has peer listener %q, tls %v", n.PeerAddr(), n.TLS())
	}
	if n.Identity().Name != "t" {
		t.Errorf("identity %+v", n.Identity())
	}
	clusterJSON(t, n.ClientAddr())

	n.Close()
	n.Close() // idempotent
	if _, err := http.Get("http://" + n.ClientAddr() + "/api/cluster"); err == nil {
		t.Error("client API still answers after Close")
	}
	select {
	case err := <-n.Done():
		if err != nil {
			t.Errorf("listener reported %v on a clean Close", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("listener did not finish after Close")
	}
}

func TestStartWithAClusterKeyListensForPeersOverTLS(t *testing.T) {
	cfg := testConfig(t)
	cfg.ClusterKey = "k"
	n, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if n.PeerAddr() == "" || !n.TLS() {
		t.Fatalf("peer listener %q, tls %v", n.PeerAddr(), n.TLS())
	}
	// Both ends are bound, so a second node on the same addresses fails at
	// Start rather than in the log.
	cfg2 := cfg
	cfg2.Addr = n.ClientAddr()
	cfg2.DBPath = filepath.Join(t.TempDir(), "other.db")
	if _, err := Start(context.Background(), cfg2); err == nil {
		t.Fatal("second node bound an address already in use")
	}
}

func TestStartRefusesPeersWithoutAKey(t *testing.T) {
	cfg := testConfig(t)
	cfg.Peers = []string{"127.0.0.1:1"}
	if _, err := Start(context.Background(), cfg); err == nil {
		t.Fatal("peers without a key should be refused")
	}
}

func TestStartReleasesTheReplicaWhenItFails(t *testing.T) {
	cfg := testConfig(t)
	cfg.MCPAccess = "nonsense"
	if _, err := Start(context.Background(), cfg); err == nil {
		t.Fatal("bad -mcp-access accepted")
	}
	// The replica was never opened, and the same path opens cleanly now.
	cfg.MCPAccess = "read"
	n, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Close()
}
