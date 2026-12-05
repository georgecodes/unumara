package main

import (
	"reflect"
	"testing"
)

func TestExtractMentions(t *testing.T) {
	known := []string{"Alice", "bob", "j.doe"}
	cases := []struct {
		text string
		want []string
	}{
		{"hello", []string{}},
		{"@bob hi", []string{"bob"}},
		{"hi @BOB, how are you?", []string{"bob"}},
		{"@alice @bob @Alice", []string{"Alice", "bob"}},
		{"ping @j.doe.", []string{"j.doe"}},
		{"ping @bob.", []string{"bob"}},
		{"ping @bob-", []string{"bob"}},
		{"ping @stranger.", []string{"stranger"}},
		{"email me@example.com", []string{}},
		{"lonely @ sign", []string{}},
		{"@...", []string{}},
		{"multi\nline @bob\n@alice", []string{"bob", "Alice"}},
	}
	for _, c := range cases {
		if got := extractMentions(c.text, known); !reflect.DeepEqual(got, c.want) {
			t.Errorf("extractMentions(%q) = %v, want %v", c.text, got, c.want)
		}
	}
}
