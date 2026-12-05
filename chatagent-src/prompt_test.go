package main

import (
	"strings"
	"testing"
)

func TestCleanReply(t *testing.T) {
	cases := []struct {
		in   string
		want string
		pass bool
	}{
		{"PASS", "", true},
		{"  pass. ", "", true},
		{"**PASS**", "", true},
		{"<think>hmm</think>\n\nPASS", "", true},
		{"", "", true},
		{"hello there", "hello there", false},
		{"alice: hello there", "hello there", false},
		{"@alice: hello there", "hello there", false},
		{"**alice**: hi", "hi", false},
		{"\"quoted reply\"", "quoted reply", false},
		{"```\nin a fence\n```", "in a fence", false},
		{"<think>reasoning</think>\nreal answer", "real answer", false},
		{"bob: not my name", "bob: not my name", false},
	}
	for _, c := range cases {
		got, pass := cleanReply(c.in, "alice")
		if got != c.want || pass != c.pass {
			t.Errorf("cleanReply(%q) = (%q, %v), want (%q, %v)", c.in, got, pass, c.want, c.pass)
		}
	}
}

func TestCleanReplyTruncates(t *testing.T) {
	long := make([]rune, 2500)
	for i := range long {
		long[i] = 'x'
	}
	got, pass := cleanReply(string(long), "alice")
	if pass || len([]rune(got)) != maxMessageRunes {
		t.Fatalf("got %d runes, pass=%v", len([]rune(got)), pass)
	}
}

func TestSanitizeUsername(t *testing.T) {
	cases := map[string]string{
		"alice":                      "alice",
		"@Bob_2":                     "Bob_2",
		"  Sir Reginald  ":           "SirReginald",
		"<think>x</think>\nnightowl": "nightowl",
		"My name is: \"j.doe\"":      "Mynameisj.doe",
		"":                           "",
		"!!!":                        "",
		"first-line\nsecond":         "first-line",
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	for in, want := range cases {
		if got := sanitizeUsername(in); got != want {
			t.Errorf("sanitizeUsername(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseMode(t *testing.T) {
	for in, want := range map[string]Mode{"passive": ModePassive, " Assertive ": ModeAssertive} {
		got, err := ParseMode(in)
		if err != nil || got != want {
			t.Errorf("ParseMode(%q) = %q, %v", in, got, err)
		}
	}
	if _, err := ParseMode("loud"); err == nil {
		t.Error("ParseMode(loud) should fail")
	}
}

func TestBuildSystemPromptMode(t *testing.T) {
	p := buildSystemPrompt("alice", []string{"alice", "bob"}, "dry", ModePassive, false)
	a := buildSystemPrompt("alice", []string{"alice", "bob"}, "dry", ModeAssertive, false)
	if !strings.Contains(p, "let it rest") || strings.Contains(p, "assertive") {
		t.Errorf("passive prompt wrong:\n%s", p)
	}
	if !strings.Contains(a, "You are assertive") || !strings.Contains(a, "dry") {
		t.Errorf("assertive prompt wrong:\n%s", a)
	}
}

func TestParseReply(t *testing.T) {
	cases := []struct {
		in        string
		cmd, rcpt string
		text      string
		pass      bool
	}{
		{"PASS", "", "", "", true},
		{"hello", "", "", "hello", false},
		{"/wave", "wave", "", "", false},
		{"/wave @bob", "wave", "bob", "", false},
		{"/wave bob.", "wave", "bob", "", false},
		{"**/wave @Bob**", "wave", "Bob", "", false},
		{"/wave @bob\nhi bob!", "wave", "bob", "hi bob!", false},
		{"/wave @alice\nhi", "wave", "", "hi", false}, // no waving at oneself
		{"/dance\nhi", "", "", "hi", false},           // unknown command dropped
		{"/dance", "", "", "", true},                  // unknown command alone = silence
		{"/wave\n/wave @bob", "wave", "", "", false},  // second action dropped
		{"<think>x</think>\n/wave @bob\nPASS", "wave", "bob", "", false},
		{"alice: /wave @bob", "", "", "/wave @bob", false}, // not on its own line; posted as text
		{"/end", "end", "", "", false},
		{"/end we keep going in circles.", "end", "we keep going in circles.", "", false},
		{"/end @bob is rude\nSorry all.", "end", "@bob is rude", "Sorry all.", false},
	}
	for _, c := range cases {
		act, text, pass := parseReply(c.in, "alice")
		cmd, rcpt := "", ""
		if act != nil {
			cmd, rcpt = act.Def.Command, act.Arg
		}
		if cmd != c.cmd || rcpt != c.rcpt || text != c.text || pass != c.pass {
			t.Errorf("parseReply(%q) = (%q,%q,%q,%v), want (%q,%q,%q,%v)", c.in, cmd, rcpt, text, pass, c.cmd, c.rcpt, c.text, c.pass)
		}
	}
}

func TestRenderOwnAction(t *testing.T) {
	m := Message{Kind: "action", Username: "system", Actor: "alice", Recipient: "bob", Text: "alice waves @bob"}
	if got := renderOwnAction(m, "alice", false); got != "/wave @bob" {
		t.Errorf("got %q", got)
	}
	m = Message{Kind: "action", Username: "system", Actor: "alice", Text: "alice waves"}
	if got := renderOwnAction(m, "alice", false); got != "/wave" {
		t.Errorf("got %q", got)
	}
	m = Message{Kind: "action", Username: "system", Actor: "alice", Text: "alice does a backflip"}
	if got := renderOwnAction(m, "alice", false); got != "* alice does a backflip" {
		t.Errorf("got %q", got)
	}
}

func TestSystemPromptListsActions(t *testing.T) {
	p := buildSystemPrompt("alice", nil, "", ModePassive, false)
	if !strings.Contains(p, "/wave [@name]") {
		t.Errorf("text prompt should list the wave command:\n%s", p)
	}
	p = buildSystemPrompt("alice", nil, "", ModePassive, true)
	if strings.Contains(p, "/wave") || !strings.Contains(p, "- wave: ") {
		t.Errorf("tool prompt should name the tool, not the slash syntax:\n%s", p)
	}
	if got := renderOwnAction(Message{Kind: "action", Actor: "alice", Text: "alice waves @bob", Recipient: "bob"}, "alice", true); got != "* alice waves @bob" {
		t.Errorf("tool-mode own action rendering = %q", got)
	}
}

func TestActionFromToolCall(t *testing.T) {
	act, ok := actionFromToolCall(waveCall("@Bob."), "alice")
	if !ok || act.Def.Command != "wave" || act.Recipient() != "Bob" {
		t.Errorf("got %+v %v", act, ok)
	}
	act, ok = actionFromToolCall(waveCall("alice"), "alice")
	if !ok || act.Recipient() != "" {
		t.Errorf("waving at oneself should drop the recipient: %+v", act)
	}
	act, ok = actionFromToolCall(endCall("  we are done  "), "alice")
	if !ok || act.Def.Kind != KindEnd || act.Reason() != "we are done" || act.Notice("alice") != "alice ended the chat: we are done" {
		t.Errorf("end call: %+v %v", act, ok)
	}
	var tc ToolCall
	tc.Function.Name = "dance"
	if _, ok := actionFromToolCall(tc, "alice"); ok {
		t.Error("unknown tool should be rejected")
	}
}

func TestSystemPromptEndRules(t *testing.T) {
	for _, tools := range []bool{false, true} {
		p := buildSystemPrompt("alice", nil, "", ModePassive, tools)
		for _, want := range []string{"end the chat for everyone", "no further communication is worthwhile", "Never end without warning or justification"} {
			if !strings.Contains(p, want) {
				t.Errorf("tools=%v: prompt missing %q", tools, want)
			}
		}
	}
	var endTool Tool
	for _, tl := range toolDefs() {
		if tl.Function.Name == "end" {
			endTool = tl
		}
	}
	req, _ := endTool.Function.Parameters["required"].([]string)
	if len(req) != 1 || req[0] != "reason" {
		t.Errorf("end tool should require a reason: %+v", endTool.Function.Parameters)
	}
}
