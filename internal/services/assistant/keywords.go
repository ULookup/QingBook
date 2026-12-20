package assistant

import (
	"strings"
	"unicode"
)

// Break neighboring Han characters into pairs for group evidence.
func terms(text string) map[string]bool {
	out := map[string]bool{}
	var prev rune
	var word []rune
	flush := func() {
		if len(word) > 1 {
			out[string(word)] = true
		}
		word = word[:0]
	}
	for _, r := range strings.ToLower(text) {
		if unicode.Is(unicode.Han, r) {
			flush()
			if prev != 0 {
				out[string([]rune{prev, r})] = true
			}
			prev = r
		} else {
			prev = 0
			if unicode.IsLetter(r) || unicode.IsNumber(r) {
				word = append(word, r)
			} else {
				flush()
			}
		}
	}
	flush()
	return out
}
