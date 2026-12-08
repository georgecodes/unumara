// Command unumara is one node of a chat cluster: it serves a room, holds a
// full replica of the cluster's history, and runs LLM participants on the
// local machine.
//
// Run the same binary on each machine and point the nodes at one another; they
// federate into one shared set of rooms. The node itself is internal/node;
// this command gives it a command line, an environment and a signal handler.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"unumara/internal/chat"
	"unumara/internal/node"
	"unumara/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// defineFlags registers the node's settings and the command's own -version on
// fs. It is one function so a test can build the same set the binary parses
// and check the shipped service definitions against it.
func defineFlags(fs *flag.FlagSet) (cfg *node.Config, version *bool) {
	cfg = node.Flags(fs)
	version = fs.Bool("version", false, "print the build revision and schema version, then exit")
	fs.Usage = usage(fs)
	return cfg, version
}

func run() error {
	cfg, version := defineFlags(flag.CommandLine)
	flag.Parse()
	// After Parse, deliberately: the command line has to win, and only a
	// parsed flag set knows what the command line said. See applyEnv.
	if err := applyEnv(flag.CommandLine, os.LookupEnv); err != nil {
		return err
	}
	if *version {
		// The revision is what -debug and the peer schema warning compare
		// between machines; printing it is how an operator checks a machine
		// before the cluster has to tell them it is out of date.
		fmt.Printf("unumara %s schema %d\n", chat.Version(), store.SchemaVersion())
		return nil
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	n, err := node.Start(ctx, *cfg)
	if err != nil {
		return err
	}
	defer n.Close()

	select {
	case err := <-n.Done():
		if err != nil {
			return err
		}
	case <-ctx.Done():
		slog.Info("shutting down")
	}
	return nil
}
