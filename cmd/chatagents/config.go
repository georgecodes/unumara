package main

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
)

// envPrefix is what every configuration variable starts with, so a node's
// settings are recognisable in an env file and cannot collide with anything
// else the service manager sets.
const envPrefix = "CHATAGENTS_"

// envName is the environment variable that stands in for a flag: -cluster-key-file
// becomes CHATAGENTS_CLUSTER_KEY_FILE.
func envName(flagName string) string {
	return envPrefix + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

// applyEnv fills in, from the environment, every flag of fs that was not given
// on the command line. It must run after fs.Parse, because the command line
// wins and a parsed flag set is the only record of what the command line said.
//
// Doing it the other way round — seeding flags from the environment and then
// parsing — would let a repeatable flag like -peer append to the variable's
// value instead of replacing it, so a stale CHATAGENTS_PEER left in a shell
// would quietly make a node that was told one peer dial two. Here a flag on the
// command line means the variable is not consulted at all.
//
// lookup is os.LookupEnv in the binary and a map in tests.
func applyEnv(fs *flag.FlagSet, lookup func(string) (string, bool)) error {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	var err error
	fs.VisitAll(func(f *flag.Flag) {
		if err != nil || set[f.Name] {
			return
		}
		name := envName(f.Name)
		v, ok := lookup(name)
		if !ok {
			return
		}
		if e := f.Value.Set(v); e != nil {
			err = fmt.Errorf("%s=%q: %w", name, v, e)
		}
	})
	return err
}

// envUsage lists the environment variables a flag set accepts, for -help: the
// mapping is mechanical but an operator writing an env file should not have to
// know the rule.
func envUsage(fs *flag.FlagSet) string {
	var names []string
	fs.VisitAll(func(f *flag.Flag) { names = append(names, envName(f.Name)) })
	sort.Strings(names)
	return strings.Join(names, "\n  ")
}

// usage replaces flag's default help so the environment variables are listed
// alongside the flags they stand for.
func usage(fs *flag.FlagSet) func() {
	return func() {
		out := fs.Output()
		fmt.Fprintf(out, "Usage: %s [flags]\n\nFlags:\n", os.Args[0])
		fs.PrintDefaults()
		fmt.Fprintf(out, "\nEvery flag can also be set from the environment, as %s<NAME> with the\n"+
			"name uppercased and - replaced by _. A flag on the command line wins over the\n"+
			"environment, which wins over the default. The cluster key is better passed\n"+
			"with -cluster-key-file than in either, so a service manager can supply it as\n"+
			"a credential rather than in a world-readable unit file.\n\n  %s\n",
			envPrefix, envUsage(fs))
	}
}
