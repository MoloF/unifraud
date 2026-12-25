package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Every config below has one thing wrong with the rules, the policy or the
// selection of its second pipeline, or with a number the loop needs: the path
// to the key names the pipeline and the key.
func TestValidate_pipelines(t *testing.T) {
	const first = "pipelines:\n  - {name: first, entity_type: user}\n  - name: second\n    entity_type: user\n"
	rules := func(items ...string) string {
		return first + "    rules:\n      - " + strings.Join(items, "\n      - ") + "\n"
	}
	const right = "{name: many, when: score > 0.5}"
	cases := []struct {
		name   string
		text   string
		key    string
		reason string
	}{
		{"name of a rule off the pattern", rules(right, "{name: Many-Orders, when: score > 0.5}"), "pipelines[1].rules[1].name", `"Many-Orders" does not match [a-z][a-z0-9_-]{0,62}`},
		{"repeated name of a rule", rules(right, right), "pipelines[1].rules[1].name", `"many" is already the name of pipelines[1].rules[0]`},
		{"score of a rule above 1", rules("{name: many, when: score > 0.5, score: 1.01}"), "pipelines[1].rules[0].score", "expected from 0 to 1"},
		{"score of a rule below 0", rules("{name: many, when: score > 0.5, score: -0.01}"), "pipelines[1].rules[0].score", "expected from 0 to 1"},
		{"flag_at of zero", first + "    policy: {flag_at: 0}\n", "pipelines[1].policy.flag_at", "expected more than 0"},
		{"negative flag_at", first + "    policy: {flag_at: -0.5}\n", "pipelines[1].policy.flag_at", "expected more than 0"},
		{"flag_at above act_at", first + "    policy: {flag_at: 0.9, act_at: 0.5}\n", "pipelines[1].policy.flag_at", "expected no more than act_at, which is 0.5"},
		{"flag_at above the default of act_at", first + "    policy: {flag_at: 1}\n", "pipelines[1].policy.flag_at", "expected no more than act_at, which is 0.999"},
		{"act_at above 1", first + "    policy: {act_at: 1.1}\n", "pipelines[1].policy.act_at", "expected 1 or less"},
		{"when of a pipeline reads a feature", first + "    features:\n      - {name: orders_1h, agg: count, window: 1h}\n    when: f.orders_1h > 1\n", "pipelines[1].when", "f"},
		{"decision_ttl below a minute", "storage: {decision_ttl: 59s}\n", "storage.decision_ttl", "expected 1m or more"},
		{"decision_ttl of zero", "storage: {decision_ttl: 0}\n", "storage.decision_ttl", "expected 1m or more"},
		{"decision_ttl without a unit is one problem", "storage: {decision_ttl: 5}\n", "storage.decision_ttl", "without a unit"},
		{"negative number of workers", "engine: {workers: -1}\n", "engine.workers", "expected from 0 to 1024"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, problems := read([]byte(tc.text), lookup(nil))
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v", len(problems), problems)
			}
			if problems[0].Key != tc.key || !strings.Contains(problems[0].Reason, tc.reason) {
				t.Errorf("problem %q: %q, want %q: %q", problems[0].Key, problems[0].Reason, tc.key, tc.reason)
			}
		})
	}
}

// The numbers at the edge of what the check allows are allowed.
func TestValidate_pipelinesAtTheLimits(t *testing.T) {
	const pipeline = "pipelines:\n  - name: a\n    entity_type: user\n"
	cases := []struct {
		name string
		text string
	}{
		{"scores of 0 and 1", pipeline + "    rules:\n      - {name: low, when: score > 0.5, score: 0}\n      - {name: high, when: score > 0.5, score: 1}\n"},
		{"equal thresholds", pipeline + "    policy: {flag_at: 0.5, act_at: 0.5}\n"},
		{"act_at of 1", pipeline + "    policy: {act_at: 1}\n"},
		{"decision_ttl of a minute", "storage: {decision_ttl: 1m}\n"},
		{"workers by the number of cores", "engine: {workers: 0}\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, problems := read([]byte(tc.text), lookup(nil)); len(problems) > 0 {
				t.Errorf("read: %+v", problems)
			}
		})
	}
}

// A value of a variable cannot hold any of the line breaks of YAML, wherever
// the reference to it stands: after one the rest of the value would be read as
// lines of the file.
func TestLoad_lineBreaks(t *testing.T) {
	breaks := []struct{ name, text string }{
		{"line feed", "\n"},
		{"carriage return", "\r"},
		{"next line", "\u0085"},
		{"line separator", "\u2028"},
		{"paragraph separator", "\u2029"},
	}
	places := []struct {
		name string
		text string
		line string
	}{
		{"single quotes", "server:\n  admin_token: '${TOKEN}'\n", "2"},
		{"double quotes", "server:\n  listen: \":8080\"\n  admin_token: \"${TOKEN}\"\n", "3"},
		{"no quotes", "server:\n  admin_token: ${TOKEN}\n", "2"},
		{"comment", "server: {}\n\n# the token is ${TOKEN}\n", "3"},
	}
	for _, place := range places {
		for _, lineBreak := range breaks {
			t.Run(place.name+"/"+lineBreak.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				if err := os.WriteFile(path, []byte(place.text), 0o600); err != nil {
					t.Fatal(err)
				}
				// After the break the value opens a section of its own.
				value := "xx-first" + lineBreak.text + "engine: {workers: 7}" + lineBreak.text + "#"
				loaded, _, err := Load(path, lookup(map[string]string{"TOKEN": value}))
				if err == nil {
					t.Fatalf("Load took the value, engine.workers = %d", loaded.Engine.Workers)
				}
				want := path + ":" + place.line + ": "
				if !strings.HasPrefix(err.Error(), want) || strings.Contains(err.Error(), "\n") {
					t.Fatalf("error %q, want one line that starts with %q", err, want)
				}
				reason := strings.TrimPrefix(err.Error(), want)
				if !strings.Contains(reason, "TOKEN") {
					t.Errorf("the reason %q does not name the variable", reason)
				}
				for _, piece := range []string{"xx-first", "workers"} {
					if strings.Contains(reason, piece) {
						t.Errorf("the reason %q holds %q of the value", reason, piece)
					}
				}
			})
		}
	}
}
