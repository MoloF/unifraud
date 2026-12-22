package config

import (
	"strings"
	"testing"
)

// The limit of the text is kept to the byte. A file whose aliases repeat as
// many bytes as the limit is read, and one more alias, of a scalar of one
// byte, is over it. The count is of bytes and not of characters: a problem
// quotes a value at its length in bytes, so text of four bytes for a
// character counted by the character would get four times the limit through.
func TestParse_aliasTextLimitToTheByte(t *testing.T) {
	// length is how many bytes of text one alias of the long value repeats.
	const length = 1000
	if maxAliasedBytes%length != 0 {
		t.Fatalf("the test needs a limit that %d divides, the limit is %d", length, maxAliasedBytes)
	}
	cases := []struct {
		name string
		// long is a value of length bytes.
		long string
	}{
		{"one byte for a character", strings.Repeat("x", length)},
		{"two bytes for a character", strings.Repeat("é", length/2)},
		{"four bytes for a character", strings.Repeat("😀", length/4)},
	}
	for _, tc := range cases {
		if len(tc.long) != length {
			t.Fatalf("%s: the value has %d bytes, want %d", tc.name, len(tc.long), length)
		}
		atLimit := "sources:\n  - {name: a, group: &long " + tc.long + "}\n" +
			strings.Repeat("  - {name: a, group: *long}\n", maxAliasedBytes/length)
		// The last line holds one more alias: it repeats one byte.
		over := atLimit + "  - {name: a, group: &one y}\n  - {name: a, group: *one}\n"

		t.Run(tc.name, func(t *testing.T) {
			t.Run("at the limit", func(t *testing.T) {
				if _, err := parse([]byte(atLimit)); err != nil {
					t.Fatalf("parse: %v", err)
				}
			})

			t.Run("one byte over the limit", func(t *testing.T) {
				_, err := parse([]byte(over))
				located := aliasLimitError(err)
				if located == nil {
					t.Fatalf("parse error = %v, want the error of the limit of the aliases", err)
				}
				if want := strings.Count(over, "\n"); located.line != want {
					t.Errorf("parse error line = %d, want %d, the line of the alias over the limit", located.line, want)
				}
				if !strings.Contains(located.reason, "bytes of text") {
					t.Errorf("parse error reason = %q, want it to name the bytes of text", located.reason)
				}
			})
		})
	}
}
