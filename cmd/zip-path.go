package cmd

import (
	"errors"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/encoding/simplifiedchinese"
)

var errAmbiguousArchivePath = errors.New("multiple archive entries match the requested path")

type archiveMatcher struct {
	segments [][]string
}

// A nil matcher means that only a literal byte comparison is possible.
func newArchiveMatcher(name string) *archiveMatcher {
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) == len(name) {
		return nil
	}
	enc := simplifiedchinese.GB18030.NewEncoder()
	m := &archiveMatcher{}
	different := false
	// Include '/' in the comparison: a shorter encoding must compare at
	// the separator, not at the end of an isolated component.
	for _, s := range strings.SplitAfter(name, "/") {
		choices := []string{s}
		if gb, err := enc.String(s); err == nil && gb != s {
			choices = append(choices, gb)
			different = true
		}
		m.segments = append(m.segments, choices)
	}
	if !different {
		return nil
	}
	return m
}

func (m *archiveMatcher) match(raw string, prefix bool) bool {
	for i, choices := range m.segments {
		part := raw
		if i < len(m.segments)-1 {
			j := strings.IndexByte(raw, '/')
			if j < 0 {
				return false
			}
			part, raw = raw[:j+1], raw[j+1:]
		}
		matched := false
		for _, c := range choices {
			if part == c || (prefix && i == len(m.segments)-1 && strings.HasPrefix(part, c)) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (m *archiveMatcher) bounds() (string, string) {
	var lo, hi strings.Builder
	for _, c := range m.segments {
		lo.WriteString(min(c[0], c[len(c)-1]))
		hi.WriteString(max(c[0], c[len(c)-1]))
	}
	return lo.String(), hi.String()
}

func archiveDisplayName(raw string) (string, bool) {
	if utf8.ValidString(raw) {
		return raw, true
	}
	parts := strings.Split(raw, "/")
	gb := simplifiedchinese.GB18030
	for i, p := range parts {
		if utf8.ValidString(p) {
			continue
		}
		s, err := gb.NewDecoder().String(p)
		if err != nil {
			return "", false
		}
		if back, err := gb.NewEncoder().String(s); err != nil || back != p {
			return "", false
		}
		parts[i] = s
	}
	return strings.Join(parts, "/"), true
}
