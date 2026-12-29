package api

import (
	"strings"
	"unicode"
)

// CleanText makes a line that is safe to show out of what foreign code wrote: without
// control characters, without marks that hide text or turn it around, n characters at most.
func CleanText(s string, n int) string {
	var b strings.Builder
	left, space, marks := n, false, 0
	for _, r := range strings.ToValidUTF8(s, "?") {
		if r == 0 || unicode.IsSpace(r) {
			space = b.Len() > 0
			continue
		}
		if invisible(r) {
			continue
		}
		if unicode.In(r, unicode.Mn, unicode.Me) {
			// A pile of accents on one letter would cover the lines around it.
			if marks++; marks > 2 {
				continue
			}
		} else {
			marks = 0
		}
		need := 1
		if space {
			need = 2
		}
		if left < need {
			t := []rune(b.String())
			return string(t[:n-1]) + "…"
		}
		if space {
			b.WriteByte(' ')
			space = false
		}
		b.WriteRune(r)
		left -= need
	}
	return b.String()
}

func invisible(r rune) bool {
	return !unicode.IsPrint(r) || r == 0x2800 || // the empty Braille pattern
		unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}
