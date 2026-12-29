package api

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCleanText(t *testing.T) {
	for in, want := range map[string]string{
		"go\x00test\x00./...\x00":          "go test ./...",
		"  a \t\r\n\u00a0\u2003 b  ":       "a b",
		"\x1b]0;title\x07\x1b[31mred":      "]0;title[31mred",
		"a\u009b31mb":                      "a31mb",
		"rm \u202egnp.exe":                 "rm gnp.exe",
		"a\u200b\u200d\ufeff\u2060\u00adb": "ab",
		"a\u3164\u115f\uffa0\u2800\ufe0fb": "ab",
		"a\U000e0041\U000e0100\ue000b":     "ab",
		"bad \xff\xfe utf":                 "bad ? utf",
		"привет, 世界 é e\u0301":             "привет, 世界 é e\u0301",
		"z" + strings.Repeat("\u0301", 50): "z\u0301\u0301",
		"\x00\x00":                         "",
	} {
		if got := CleanText(in, 300); got != want {
			t.Errorf("%q: %q instead of %q", in, got, want)
		}
	}
	for n := range 12 {
		s := CleanText("один два три", n+1)
		if l := utf8.RuneCountInString(s); l > n+1 || n < 11 && !strings.HasSuffix(s, "…") {
			t.Errorf("%d: %q", n+1, s)
		}
	}
	if s := CleanText(strings.Repeat("я", 5000), 300); utf8.RuneCountInString(s) != 300 {
		t.Error(len(s))
	}
}
