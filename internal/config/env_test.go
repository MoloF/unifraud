package config

import (
	"errors"
	"strings"
	"testing"
)

// lookup makes the environment of a test out of a map: a name that is not in
// the map is a variable that is not set.
func lookup(variables map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, set := variables[name]
		return value, set
	}
}

func TestExpandEnv(t *testing.T) {
	env := lookup(map[string]string{
		"SET":    "value",
		"EMPTY":  "",
		"NESTED": "${SET}",
		"SIGNS":  `a: b #c, [d] {e} *f & !g %h`,
		"_low9":  "underscore",
	})
	cases := []struct {
		name string
		text string
		want string
	}{
		{"no variables", "listen: \":8080\"\n", "listen: \":8080\"\n"},
		{"variable", "a: ${SET}", "a: value"},
		{"variable set to an empty string", "a: \"${EMPTY}\"", "a: \"\""},
		{"name with an underscore and a digit", "a: ${_low9}", "a: underscore"},
		{"default of a variable that is not set", "a: ${UNSET:-x}", "a: x"},
		{"default of an empty variable", "a: ${EMPTY:-x}", "a: x"},
		{"default is not used when the variable has a value", "a: ${SET:-x}", "a: value"},
		{"empty default", "a: \"${UNSET:-}\"", "a: \"\""},
		{"default with a colon and a dash", "a: ${UNSET:-localhost:9092}", "a: localhost:9092"},
		{"default with the marker inside", "a: ${UNSET:-x:-y}", "a: x:-y"},
		{"dollar without a brace", "a: $5 and $SET and $", "a: $5 and $SET and $"},
		{"two dollars", "a: $$", "a: $$"},
		{"dollar before a variable", "a: $${SET}", "a: $value"},
		{"substituted value is not expanded again", "a: ${NESTED}", "a: ${SET}"},
		{"substituted value is kept as it is", "a: '${SIGNS}'", "a: 'a: b #c, [d] {e} *f & !g %h'"},
		{"default may hold a quote and a backslash", `a: ${UNSET:-"x\n"}`, `a: "x\n"`},
		{"several on a line", "${SET}-${UNSET:-d}-${SET}", "value-d-value"},
		{"inside a comment", "# uses ${SET}\na: 1", "# uses value\na: 1"},
		{"closing brace on its own", "a: }", "a: }"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := expandEnv(tc.text, env)
			if err != nil {
				t.Fatalf("expandEnv(%q): %v", tc.text, err)
			}
			if got != tc.want {
				t.Errorf("expandEnv(%q) = %q, want %q", tc.text, got, tc.want)
			}
		})
	}
}

func TestExpandEnv_error(t *testing.T) {
	env := lookup(map[string]string{"SET": "value"})
	cases := []struct {
		name   string
		text   string
		line   int
		reason string
	}{
		{"variable is not set", "a: ${UNSET}", 1, "environment variable UNSET is not set"},
		{"variable is not set, third line", "a: 1\nb: ${SET}\nc: ${UNSET}\n", 3, "environment variable UNSET is not set"},
		{"variable is not set, in a comment", "a: 1\n# see ${UNSET}\n", 2, "environment variable UNSET is not set"},
		{"the first one is reported", "a: ${FIRST}\nb: ${SECOND}", 1, "environment variable FIRST is not set"},
		{"no name", "a: ${}", 1, "variable name"},
		{"name starts with a digit", "a: ${1A}", 1, "variable name"},
		{"space in the name", "a: ${A B}", 1, "variable name"},
		{"dash without a colon", "a: ${SET-x}", 1, "variable name"},
		{"not closed", "a: ${SET", 1, "not closed"},
		{"not closed on its line", "a: ${SET\nb: }", 1, "not closed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := expandEnv(tc.text, env)
			if err == nil {
				t.Fatalf("expandEnv(%q) = %q, want an error", tc.text, got)
			}
			var located *lineError
			if !errors.As(err, &located) {
				t.Fatalf("expandEnv(%q) error is %T, want *lineError", tc.text, err)
			}
			if located.line != tc.line {
				t.Errorf("expandEnv(%q) line = %d, want %d", tc.text, located.line, tc.line)
			}
			if !strings.Contains(located.reason, tc.reason) {
				t.Errorf("expandEnv(%q) reason = %q, want it to contain %q", tc.text, located.reason, tc.reason)
			}
		})
	}
}
