package config

import (
	"fmt"
	"strings"
)

// lineError is a problem of the first two steps: it stands on a line of the
// file and stops the reading at once.
type lineError struct {
	line   int
	reason string
}

func (e *lineError) Error() string {
	return fmt.Sprintf("line %d: %s", e.line, e.reason)
}

// expandEnv substitutes environment variables in the text of a config:
// ${VAR} gives the value of VAR, ${VAR:-default} gives the default when VAR
// is not set or is empty.
//
// The substitution is textual and knows nothing about YAML: it works in
// comments too. It takes one pass, so a substituted value is not expanded
// again. A "$" that no "{" follows is an ordinary character.
func expandEnv(text string, lookupEnv func(string) (string, bool)) (string, error) {
	var out strings.Builder
	line := 1
	for i := 0; i < len(text); {
		if text[i] == '\n' {
			line++
		}
		if text[i] != '$' || i+1 >= len(text) || text[i+1] != '{' {
			out.WriteByte(text[i])
			i++
			continue
		}
		// A reference does not cross the end of its line: otherwise a stray
		// "${" would swallow the text up to the next "}" of the file.
		rest := text[i+2:]
		if end := strings.IndexByte(rest, '\n'); end >= 0 {
			rest = rest[:end]
		}
		end := strings.IndexByte(rest, '}')
		if end < 0 {
			return "", &lineError{line: line, reason: `"${" is not closed: expected ${NAME} or ${NAME:-default}`}
		}
		name, fallback, hasFallback := strings.Cut(rest[:end], ":-")
		if !isVariableName(name) {
			// A reference that does not read is an error, not text: a typo
			// in it must not become the value of a secret.
			return "", &lineError{line: line, reason: `"${" is not followed by a variable name: expected ${NAME} or ${NAME:-default}`}
		}
		value, set := lookupEnv(name)
		switch {
		case hasFallback && (!set || value == ""):
			value = fallback
		case !hasFallback && !set:
			return "", &lineError{line: line, reason: fmt.Sprintf("environment variable %s is not set", name)}
		}
		out.WriteString(value)
		i += 2 + end + 1
	}
	return out.String(), nil
}

// isVariableName reports whether name is [A-Za-z_][A-Za-z0-9_]*.
func isVariableName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		digit := c >= '0' && c <= '9'
		if !letter && !(digit && i > 0) {
			return false
		}
	}
	return true
}
