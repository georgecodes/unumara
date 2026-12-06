package main

import (
	"flag"
	"io"
	"strings"
	"testing"
	"time"
)

func newSet() (*flag.FlagSet, *string, *time.Duration, *bool, *peerList) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	addr := fs.String("addr", "127.0.0.1:8080", "")
	ttl := fs.Duration("presence-ttl", 90*time.Second, "")
	insecure := fs.Bool("peer-insecure", false, "")
	var peers peerList
	fs.Var(&peers, "peer", "")
	return fs, addr, ttl, insecure, &peers
}

func mapEnv(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestEnvName(t *testing.T) {
	for in, want := range map[string]string{
		"addr":             "CHATAGENTS_ADDR",
		"cluster-key-file": "CHATAGENTS_CLUSTER_KEY_FILE",
		"debug-prompts":    "CHATAGENTS_DEBUG_PROMPTS",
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
		"CHATAGENTS_ADDR":          "0.0.0.0:9000",
		"CHATAGENTS_PRESENCE_TTL":  "2m",
		"CHATAGENTS_PEER_INSECURE": "true",
		"CHATAGENTS_PEER":          "a:1, b:2",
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
	if *addr != "127.0.0.1:8080" || *ttl != 90*time.Second || *insecure || len(*peers) != 0 {
		t.Errorf("defaults changed: addr=%q ttl=%v insecure=%v peers=%v", *addr, *ttl, *insecure, *peers)
	}
}

// A flag on the command line must win outright: a stale CHATAGENTS_PEER in a
// shell must not append to -peer, or a node told about one peer dials two.
func TestCommandLineWinsOverEnv(t *testing.T) {
	fs, addr, _, _, peers := newSet()
	if err := fs.Parse([]string{"-addr", "127.0.0.1:1", "-peer", "cli:1"}); err != nil {
		t.Fatal(err)
	}
	err := applyEnv(fs, mapEnv(map[string]string{
		"CHATAGENTS_ADDR": "env:2",
		"CHATAGENTS_PEER": "env:3",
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

// An explicit empty value is still a value: CHATAGENTS_OLLAMA= must disable
// agent hosting the way -ollama "" does, not fall through to the default.
func TestEmptyEnvValueIsAValue(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	ollama := fs.String("ollama", "http://localhost:11434", "")
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if err := applyEnv(fs, mapEnv(map[string]string{"CHATAGENTS_OLLAMA": ""})); err != nil {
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
	err := applyEnv(fs, mapEnv(map[string]string{"CHATAGENTS_PRESENCE_TTL": "soon"}))
	if err == nil {
		t.Fatal("expected an error for an unparseable duration")
	}
	if !strings.Contains(err.Error(), "CHATAGENTS_PRESENCE_TTL") || !strings.Contains(err.Error(), "soon") {
		t.Errorf("error should name the variable and its value: %v", err)
	}
}

func TestUsageListsEveryVariable(t *testing.T) {
	fs, _, _, _, _ := newSet()
	var out strings.Builder
	fs.SetOutput(&out)
	usage(fs)()
	for _, want := range []string{"CHATAGENTS_ADDR", "CHATAGENTS_PRESENCE_TTL", "CHATAGENTS_PEER_INSECURE", "CHATAGENTS_PEER"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("help does not mention %s:\n%s", want, out.String())
		}
	}
}
