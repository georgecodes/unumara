package main

import (
	"flag"
	"io"
	"strings"
	"testing"
	"time"

	"unumara/internal/node"
)

// newSet is the node's real flag set, so the tests exercise the same types
// (durations, booleans, the repeatable -peer) the binary parses.
func newSet() (*flag.FlagSet, *string, *time.Duration, *bool, *[]string) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfg := node.Flags(fs)
	return fs, &cfg.Addr, &cfg.PresenceTTL, &cfg.PeerInsecure, &cfg.Peers
}

func mapEnv(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestEnvName(t *testing.T) {
	for in, want := range map[string]string{
		"addr":             "UNUMARA_ADDR",
		"cluster-key-file": "UNUMARA_CLUSTER_KEY_FILE",
		"debug-prompts":    "UNUMARA_DEBUG_PROMPTS",
	} {
		if got := envName(in); got != want {
			t.Errorf("envName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEnvFillsInUnsetFlags(t *testing.T) {
	fs, addr, ttl, insecure, peers := newSet()
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	err := applyEnv(fs, mapEnv(map[string]string{
		"UNUMARA_ADDR":          "0.0.0.0:9000",
		"UNUMARA_PRESENCE_TTL":  "2m",
		"UNUMARA_PEER_INSECURE": "true",
		"UNUMARA_PEER":          "a:1, b:2",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if *addr != "0.0.0.0:9000" || *ttl != 2*time.Minute || !*insecure {
		t.Errorf("addr=%q ttl=%v insecure=%v", *addr, *ttl, *insecure)
	}
	if got := strings.Join(*peers, ","); got != "a:1,b:2" {
		t.Errorf("peers = %q", got)
	}
}

func TestUnsetEnvLeavesDefaults(t *testing.T) {
	fs, addr, ttl, insecure, peers := newSet()
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if err := applyEnv(fs, mapEnv(nil)); err != nil {
		t.Fatal(err)
	}
	if *addr != "127.0.0.1:18080" || *ttl != 90*time.Second || *insecure || len(*peers) != 0 {
		t.Errorf("defaults changed: addr=%q ttl=%v insecure=%v peers=%v", *addr, *ttl, *insecure, *peers)
	}
}

// A flag on the command line must win outright: a stale UNUMARA_PEER in a
// shell must not append to -peer, or a node told about one peer dials two.
func TestCommandLineWinsOverEnv(t *testing.T) {
	fs, addr, _, _, peers := newSet()
	if err := fs.Parse([]string{"-addr", "127.0.0.1:1", "-peer", "cli:1"}); err != nil {
		t.Fatal(err)
	}
	err := applyEnv(fs, mapEnv(map[string]string{
		"UNUMARA_ADDR": "env:2",
		"UNUMARA_PEER": "env:3",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if *addr != "127.0.0.1:1" {
		t.Errorf("addr = %q, env overrode the command line", *addr)
	}
	if got := strings.Join(*peers, ","); got != "cli:1" {
		t.Errorf("peers = %q, want only the command-line peer", got)
	}
}

// An explicit empty value is still a value: UNUMARA_OLLAMA= must disable
// agent hosting the way -ollama "" does, not fall through to the default.
func TestEmptyEnvValueIsAValue(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	ollama := fs.String("ollama", "http://localhost:11434", "")
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if err := applyEnv(fs, mapEnv(map[string]string{"UNUMARA_OLLAMA": ""})); err != nil {
		t.Fatal(err)
	}
	if *ollama != "" {
		t.Errorf("ollama = %q, want empty", *ollama)
	}
}

func TestBadEnvValueNamesTheVariable(t *testing.T) {
	fs, _, _, _, _ := newSet()
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	err := applyEnv(fs, mapEnv(map[string]string{"UNUMARA_PRESENCE_TTL": "soon"}))
	if err == nil {
		t.Fatal("expected an error for an unparseable duration")
	}
	if !strings.Contains(err.Error(), "UNUMARA_PRESENCE_TTL") || !strings.Contains(err.Error(), "soon") {
		t.Errorf("error should name the variable and its value: %v", err)
	}
}

func TestUsageListsEveryVariable(t *testing.T) {
	fs, _, _, _, _ := newSet()
	var out strings.Builder
	fs.SetOutput(&out)
	usage(fs)()
	for _, want := range []string{"UNUMARA_ADDR", "UNUMARA_PRESENCE_TTL", "UNUMARA_PEER_INSECURE", "UNUMARA_PEER"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("help does not mention %s:\n%s", want, out.String())
		}
	}
}
