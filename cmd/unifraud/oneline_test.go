package main

import (
	"strings"
	"testing"
)

// A problem takes one line of stderr, whatever the file holds. A key of the
// file and a piece of an expression that a reason quotes may carry a line
// break of their own; a script that reads the output counts lines, so the
// break must not reach it.
func TestRunValidate_problemTakesOneLine(t *testing.T) {
	const rules = "pipelines:\n  - name: user-orders\n    entity_type: user\n    features:\n      - {name: orders_1h, agg: count, window: 1h}\n    rules:\n"
	cases := []struct {
		name string
		text string
		// problems is the number of problems the file has: one line each.
		problems int
	}{
		{
			name:     "unknown field with a line break in its name",
			text:     "server: {}\n\"listn\\nx\": 1\n",
			problems: 1,
		},
		{
			name:     "unknown field with a carriage return in its name",
			text:     "server: {}\n\"listn\\rx\": 1\n",
			problems: 1,
		},
		{
			name:     "attribute with a line break in its name",
			text:     "routes:\n  - name: orders\n    topics: [orders.created]\n    event:\n      type: orders.created\n      entity: {type: user, id: =body.user_id}\n      attrs:\n        \"amount\\nx\": =f.orders_1h\n",
			problems: 1,
		},
		{
			name:     "pattern with a line break that does not compile",
			text:     rules + "      - {name: many-orders, when: 'e.name matches \"[\\n\"'}\n",
			problems: 1,
		},
		{
			name:     "feature read by a name with a line break",
			text:     rules + "      - {name: many-orders, when: 'f[\"orders\\n1h\"] > 1'}\n",
			problems: 1,
		},
		{
			name:     "field of a string read by a name with a line break",
			text:     rules + "      - {name: many-orders, when: 'route[\"a\\nb\"] == 1'}\n",
			problems: 1,
		},
		{
			name:     "two problems, the first quotes a line break",
			text:     rules + "      - {name: many-orders, when: 'e.name matches \"[\\n\"'}\n      - {name: few-orders, when: f.orders_7d < 1}\n",
			problems: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.text)
			code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
			if code != 2 || stdout != "" {
				t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s", code, stdout, stderr)
			}
			if strings.Contains(stderr, "\r") {
				t.Errorf("stderr holds a carriage return: %q", stderr)
			}
			lines := strings.Split(strings.TrimSuffix(stderr, "\n"), "\n")
			if len(lines) != tc.problems {
				t.Fatalf("stderr has %d lines, want %d, one for each problem: %q", len(lines), tc.problems, stderr)
			}
			for _, line := range lines {
				if !strings.HasPrefix(line, path+":") {
					t.Errorf("a line of stderr does not start with the path: %q", line)
				}
			}
		})
	}
}
