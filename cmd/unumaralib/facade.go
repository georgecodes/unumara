// Command unumaralib is the node as a C library, for embedding in a process
// that is not Go: build it with -buildmode=c-archive and link the archive.
// The iOS app does exactly that.
//
// The surface is three calls that take and return JSON, so it never has to
// grow: a setting added to the node is a key the configuration accepts, not a
// new C function. The keys are the node's flag names, spelled as on the
// command line, and parse the same way; a value may be a JSON string, number,
// boolean, or for -peer an array of strings. A key left out keeps the flag's
// default, exactly as an unset flag would.
//
// This file is the Go side, so it can be tested with go test; exports.go is
// the cgo boundary.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"unumara/internal/node"
)

// One node per process: the library is linked into an app that is itself one
// node, and a second UnumaraStart while one runs is a mistake, not a request
// for two.
var (
	mu      sync.Mutex
	current *node.Node
	cancel  context.CancelFunc
	failure error // why the running node stopped on its own, if it did
)

// start parses configJSON and starts the node. The error text is what the
// caller shows; it names the offending key where there is one.
func start(configJSON string) error {
	mu.Lock()
	defer mu.Unlock()
	if current != nil {
		select {
		case err := <-current.Done():
			// A listener died; the node is dead. Let a new start replace it,
			// but keep the reason until it is reported.
			failure = err
			current.Close()
			current = nil
		default:
			return errors.New("already running; call UnumaraStop first")
		}
	}

	cfg, err := parseConfig(configJSON)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(context.Background())
	n, err := node.Start(ctx, cfg)
	if err != nil {
		stop()
		return err
	}
	current, cancel, failure = n, stop, nil
	return nil
}

func stopNode() error {
	mu.Lock()
	defer mu.Unlock()
	if current == nil {
		return errors.New("not running")
	}
	cancel()
	current.Close()
	current, cancel = nil, nil
	return nil
}

// Status is what UnumaraStatus reports.
type Status struct {
	Running bool   `json:"running"`
	Client  string `json:"client,omitempty"` // host:port of the client API
	Peer    string `json:"peer,omitempty"`   // host:port of the peer protocol
	TLS     bool   `json:"tls"`              // peer links authenticated
	Node    string `json:"node,omitempty"`   // the node's name
	ID      string `json:"id,omitempty"`     // the node's id
	Error   string `json:"error,omitempty"`  // why it is no longer running, if it stopped by itself
}

func status() Status {
	mu.Lock()
	defer mu.Unlock()
	if current != nil {
		select {
		case err := <-current.Done():
			failure = err
			current.Close()
			current, cancel = nil, nil
		default:
			id := current.Identity()
			return Status{
				Running: true, Client: current.ClientAddr(), Peer: current.PeerAddr(),
				TLS: current.TLS(), Node: id.Name, ID: id.NodeID,
			}
		}
	}
	s := Status{}
	if failure != nil {
		s.Error = failure.Error()
	}
	return s
}

// parseConfig applies a JSON object of flag names to the node's flag set, so
// every value is parsed by the flag that owns it and a typo is reported with
// the list of names that exist.
func parseConfig(configJSON string) (node.Config, error) {
	fs := flag.NewFlagSet("unumaralib", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfg := node.Flags(fs)

	var raw map[string]json.RawMessage
	if strings.TrimSpace(configJSON) == "" {
		configJSON = "{}"
	}
	if err := json.Unmarshal([]byte(configJSON), &raw); err != nil {
		return node.Config{}, fmt.Errorf("config is not a JSON object: %w", err)
	}
	// In name order, so an error names the first bad key deterministically.
	keys := make([]string, 0, len(raw))
	for k := range raw {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if fs.Lookup(k) == nil {
			return node.Config{}, fmt.Errorf("unknown setting %q; the settings are the node's flag names: %s", k, flagNames(fs))
		}
		v, err := flagValue(raw[k])
		if err != nil {
			return node.Config{}, fmt.Errorf("%s: %w", k, err)
		}
		if err := fs.Set(k, v); err != nil {
			return node.Config{}, fmt.Errorf("%s: %w", k, err)
		}
	}
	return *cfg, nil
}

// flagValue renders a JSON value as the text the flag would have seen on the
// command line: strings as themselves, numbers and booleans as written, and
// an array as the comma-separated form the repeatable -peer accepts.
func flagValue(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return strings.Join(list, ","), nil
	}
	var scalar any
	if err := json.Unmarshal(raw, &scalar); err != nil {
		return "", err
	}
	switch scalar.(type) {
	case bool, float64:
		return string(raw), nil
	case nil:
		return "", nil
	}
	return "", fmt.Errorf("want a string, number, boolean or list of strings, not %s", raw)
}

func flagNames(fs *flag.FlagSet) string {
	var names []string
	fs.VisitAll(func(f *flag.Flag) { names = append(names, f.Name) })
	return strings.Join(names, ", ")
}
