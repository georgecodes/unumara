package main

import (
	"regexp"
	"strings"
)

// mentionRegex matches an @username that is not glued to a preceding word.
var mentionRegex = regexp.MustCompile(`(?:^|[^A-Za-z0-9_.-])@([A-Za-z0-9_.-]{1,32})`)

// extractMentions returns the usernames addressed in text, in order of first
// appearance and without duplicates. Names are resolved case-insensitively
// against known users so the canonical spelling is stored; a token that does
// not match a known user is kept as typed, minus trailing punctuation.
func extractMentions(text string, known []string) []string {
	canonical := make(map[string]string, len(known))
	for _, name := range known {
		canonical[strings.ToLower(name)] = name
	}

	mentions := []string{}
	seen := map[string]bool{}
	for _, m := range mentionRegex.FindAllStringSubmatch(text, -1) {
		name := resolveMention(m[1], canonical)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if seen[key] {
			continue
		}
		seen[key] = true
		mentions = append(mentions, name)
	}
	return mentions
}

// resolveMention tries the token and then progressively shorter prefixes
// (dropping trailing '.' or '-' that are probably sentence punctuation)
// against the known users. If nothing matches it returns the trimmed token.
func resolveMention(token string, canonical map[string]string) string {
	t := token
	for {
		if name, ok := canonical[strings.ToLower(t)]; ok {
			return name
		}
		if !strings.HasSuffix(t, ".") && !strings.HasSuffix(t, "-") {
			break
		}
		t = t[:len(t)-1]
	}
	return strings.TrimRight(token, ".-")
}
