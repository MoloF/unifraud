package main

import (
	"strings"
	"testing"
)

// A file that is not a config, or one written to break the reading, ends the
// command with code 2 and one line in stderr that names the place. The
// reading neither crashes nor hangs on it: a crash would end the test binary,
// and the limits of the YAML and expression parsers answer nesting and size
// with an error.
func TestRunValidate_hostileFile(t *testing.T) {
	// rule puts an expression into the condition of a rule. The folded block
	// takes any characters without quoting.
	rule := func(when string) string {
		return "pipelines:\n  - name: user-orders\n    entity_type: user\n    rules:\n      - name: many-orders\n        when: >-\n          " + when + "\n"
	}
	const ruleWhen = ": pipelines[0].rules[0].when: "

	cases := []struct {
		name string
		text string
		// place is what follows the path in the line of stderr: the line of
		// the file or the path to the key.
		place string
	}{
		// Not a text, not YAML.
		{"bytes that are not text", "\xff\xfe\xfd server: {}\n", ":1: "},
		{"zero byte", "server: {listen: \"\x00\"}\n", ":1: "},
		{"reference to a variable that is not closed", "server:\n  listen: ${\n", ":2: "},

		// Anchors and aliases.
		{"alias of an anchor that is not defined", "server: *nope\n", ":1: "},
		{"list that holds itself", "sources: &all [*all]\n", ":1: sources[0]: "},

		// Depth and length.
		{"lists nested 20000 deep", "server: " + strings.Repeat("[", 20000) + strings.Repeat("]", 20000) + "\n", ":1: "},
		{"mappings nested 20000 deep", "server: " + strings.Repeat("{a: ", 20000) + "1" + strings.Repeat("}", 20000) + "\n", ":1: "},
		{"line of a megabyte before the problem", "# " + strings.Repeat("x", 1<<20) + "\nserver: {}\nlistn: 1\n", ":3: unknown field listn"},

		// Numbers past their types.
		{"integer out of range", "engine:\n  max_batch: 99999999999999999999999999\n", ":2: engine.max_batch: "},
		{"duration out of range", "storage:\n  decision_ttl: 9999999999999999999999w\n", ": storage.decision_ttl: "},

		// Expressions.
		{"parentheses nested 100000 deep", rule(strings.Repeat("(", 100000) + "true" + strings.Repeat(")", 100000)), ruleWhen},
		{"100000 negations", rule(strings.Repeat("!", 100000) + "true"), ruleWhen},
		{"sum of 200000 terms", rule(strings.Repeat("1 + ", 200000) + "1 > 0"), ruleWhen},
		{"integer literal out of range", rule("99999999999999999999999999 > 0"), ruleWhen},
		{"remainder of a division by zero", rule("1 % 0 == 0"), ruleWhen},
		{"pattern that does not compile", rule(`e.name matches "("`), ruleWhen},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.text)
			code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2\nstderr: %s", code, clip(stderr))
			}
			if stdout != "" {
				t.Errorf("stdout = %q, want it empty", clip(stdout))
			}
			if !strings.HasPrefix(stderr, path+tc.place) {
				t.Errorf("stderr = %q, want it to start with the path and %q", clip(stderr), tc.place)
			}
			if strings.Count(stderr, "\n") != 1 || !strings.HasSuffix(stderr, "\n") {
				t.Errorf("stderr = %q, want one line", clip(stderr))
			}
		})
	}
}

// clip cuts an output for a message of a failed test: a hostile file may be
// quoted in it at full length.
func clip(text string) string {
	const limit = 300
	if len(text) <= limit {
		return text
	}
	return text[:limit] + "..."
}
