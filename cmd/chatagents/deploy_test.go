package main

import (
	"bufio"
	"encoding/xml"
	"flag"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The service definitions in deploy/ cannot be run here, so this checks the
// one thing about them that drifts: that every CHATAGENTS_ variable they set
// or document is one the binary answers to. A unit naming a variable that no
// flag has would otherwise be found by the first machine it was installed on,
// as a setting that silently did nothing.

func knownVariables(t *testing.T) map[string]bool {
	t.Helper()
	fs := flag.NewFlagSet("deploy", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	defineFlags(fs)
	known := map[string]bool{}
	fs.VisitAll(func(f *flag.Flag) { known[envName(f.Name)] = true })
	return known
}

var variableRef = regexp.MustCompile(`CHATAGENTS_[A-Z_]+`)

func checkVariables(t *testing.T, path string, text string) {
	t.Helper()
	known := knownVariables(t)
	for _, name := range variableRef.FindAllString(text, -1) {
		if !known[name] {
			t.Errorf("%s names %s, which no flag answers to", filepath.Base(path), name)
		}
	}
}

func readDeploy(t *testing.T, rel string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", rel))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestSystemdUnitNamesRealVariables(t *testing.T) {
	unit := readDeploy(t, "systemd/chatagents.service")
	checkVariables(t, "chatagents.service", unit)
	checkVariables(t, "chatagents.env", readDeploy(t, "systemd/chatagents.env"))

	// The key must travel as a credential, never in the environment or on
	// the command line, which is the point of the unit.
	if !strings.Contains(unit, "LoadCredential=cluster-key:") ||
		!strings.Contains(unit, "-cluster-key-file ${CREDENTIALS_DIRECTORY}/cluster-key") {
		t.Error("unit should pass the cluster key as a systemd credential")
	}
	if strings.Contains(unit, "CHATAGENTS_CLUSTER_KEY") || strings.Contains(unit, "-cluster-key ") {
		t.Error("unit must not carry the key in the environment or on the command line")
	}
}

// The env file is loaded by systemd, which is stricter than a shell: a line is
// NAME=value or a comment, with no `export` and no spaces round the =.
func TestSystemdEnvFileIsWellFormed(t *testing.T) {
	sc := bufio.NewScanner(strings.NewReader(readDeploy(t, "systemd/chatagents.env")))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, _, ok := strings.Cut(line, "=")
		if !ok || !variableRef.MatchString(name) || strings.ContainsAny(name, " \t") {
			t.Errorf("chatagents.env line %d is not NAME=value: %q", n, line)
		}
	}
}

func TestLaunchdPlistIsWellFormedAndNamesRealVariables(t *testing.T) {
	text := readDeploy(t, "launchd/io.github.georgecodes.chatagents.plist")
	checkVariables(t, "io.github.georgecodes.chatagents.plist", text)

	// Well-formed XML, with the EnvironmentVariables dict holding only
	// chatagents settings, each with a value element.
	var plist struct {
		Dict struct {
			Keys  []string `xml:"key"`
			Dicts []struct {
				Keys    []string `xml:"key"`
				Strings []string `xml:"string"`
			} `xml:"dict"`
		} `xml:"dict"`
	}
	if err := xml.Unmarshal([]byte(text), &plist); err != nil {
		t.Fatalf("plist is not well-formed XML: %v", err)
	}
	for _, want := range []string{"Label", "ProgramArguments", "EnvironmentVariables", "KeepAlive", "StandardErrorPath"} {
		found := false
		for _, k := range plist.Dict.Keys {
			found = found || k == want
		}
		if !found {
			t.Errorf("plist lacks %s", want)
		}
	}
	if len(plist.Dict.Dicts) != 1 {
		t.Fatalf("expected one nested dict (EnvironmentVariables), found %d", len(plist.Dict.Dicts))
	}
	env := plist.Dict.Dicts[0]
	if len(env.Keys) != len(env.Strings) {
		t.Errorf("EnvironmentVariables has %d keys but %d values", len(env.Keys), len(env.Strings))
	}
	for _, k := range env.Keys {
		if !variableRef.MatchString(k) {
			t.Errorf("EnvironmentVariables sets %q, which is not a chatagents setting", k)
		}
		if k == "CHATAGENTS_CLUSTER_KEY" {
			t.Error("the key belongs in a file, not the plist")
		}
	}
	if !strings.Contains(text, "<string>-cluster-key-file</string>") {
		t.Error("plist should pass the cluster key by file")
	}
}
