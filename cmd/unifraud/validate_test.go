package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// writeConfig puts a config into the temporary directory of the test and
// returns its path.
func writeConfig(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestRunValidate_example(t *testing.T) {
	// The path is given the way a user gives it from the root of the
	// repository; the test runs in the directory of the package.
	const path = "../../examples/minimal.yaml"
	// The example leaves storage.path at its default, ./data. A run of the
	// engine from the root of the repository leaves that directory behind, so
	// the test looks at what validate adds, not at what was there before.
	directories := []string{"data", "../../data"}
	existed := make(map[string]bool, len(directories))
	for _, directory := range directories {
		_, err := os.Stat(directory)
		existed[directory] = err == nil
	}
	code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr: %s", code, stderr)
	}
	if want := path + ": ok\n"; stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
	if stderr != "" {
		t.Errorf("stderr = %q, want it empty", stderr)
	}
	for _, directory := range directories {
		if existed[directory] {
			continue
		}
		if _, err := os.Stat(directory); !os.IsNotExist(err) {
			t.Errorf("validate created the data directory %s (err = %v)", directory, err)
		}
	}
}

func TestRunValidate_flagForms(t *testing.T) {
	const path = "../../examples/minimal.yaml"
	forms := [][]string{
		{"validate", "-c", path},
		{"validate", "--c", path},
		{"validate", "-c=" + path},
		{"validate", "--c=" + path},
	}
	for _, args := range forms {
		code, stdout, stderr := execute(args, noEnv)
		if code != 0 || stdout != path+": ok\n" || stderr != "" {
			t.Errorf("%q: exit code = %d, stdout = %q, stderr = %q", args, code, stdout, stderr)
		}
	}
}

func TestRunValidate_dataDirectoryIsNotCreated(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	path := writeConfig(t, "storage:\n  path: "+data+"\npipelines:\n  - {name: user-orders, entity_type: user}\n")
	code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
	if code != 0 || stdout != path+": ok\n" || stderr != "" {
		t.Fatalf("exit code = %d, stdout = %q, stderr = %q", code, stdout, stderr)
	}
	if _, err := os.Stat(data); !os.IsNotExist(err) {
		t.Errorf("the data directory exists after validate (err = %v)", err)
	}
}

// An empty file is a valid config: every key has its default. The warning
// goes to stderr and does not change the exit code.
func TestRunValidate_emptyFile(t *testing.T) {
	for _, text := range []string{"", "# nothing is set\n"} {
		path := writeConfig(t, text)
		code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstderr: %s", code, stderr)
		}
		if want := path + ": ok\n"; stdout != want {
			t.Errorf("stdout = %q, want %q", stdout, want)
		}
		if want := path + ": warning: no pipelines are configured"; !strings.HasPrefix(stderr, want) || strings.Count(stderr, "\n") != 1 {
			t.Errorf("stderr = %q, want one line that starts with %q", stderr, want)
		}
	}
}

func TestRunValidate_rejected(t *testing.T) {
	cases := []struct {
		name string
		text string
		// lines are what follows the path in each line of stderr.
		lines []string
	}{
		{
			name:  "problem of the substitution",
			text:  "server:\n  admin_token: \"${UNSET_TOKEN}\"\n",
			lines: []string{":2: environment variable UNSET_TOKEN is not set"},
		},
		{
			name:  "problem of the parse",
			text:  "server:\n  listn: \":8080\"\n",
			lines: []string{":2: unknown field server.listn"},
		},
		{
			name:  "problem of the check",
			text:  "pipelines:\n  - {name: user-orders}\n",
			lines: []string{`: pipelines[0].entity_type: is required when key is "entity"`},
		},
		{
			name: "two problems of the check",
			text: "pipelines:\n  - {name: User_Orders, entity_type: user, emit: sometimes}\n",
			lines: []string{
				`: pipelines[0].name: "User_Orders" does not match [a-z][a-z0-9_-]{0,62}`,
				`: pipelines[0].emit: unknown value "sometimes": expected one of flagged, all`,
			},
		},
		{
			name: "thresholds in the wrong order and a negative number of workers",
			text: "engine: {workers: -1}\npipelines:\n  - {name: user-orders, entity_type: user, policy: {flag_at: 0.9, act_at: 0.5}}\n",
			lines: []string{
				": engine.workers: out of range: expected from 0 to 1024",
				": pipelines[0].policy.flag_at: out of range: expected no more than act_at, which is 0.5",
			},
		},
		{
			name:  "problem of the parse hides the problems of the check",
			text:  "pipelines:\n  - {name: User_Orders, emit: sometimes}\nlistn: 1\n",
			lines: []string{":3: unknown field listn"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.text)
			code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2\nstderr: %s", code, stderr)
			}
			if stdout != "" {
				t.Errorf("stdout = %q, want it empty", stdout)
			}
			var want strings.Builder
			for _, line := range tc.lines {
				want.WriteString(path + line + "\n")
			}
			if stderr != want.String() {
				t.Errorf("stderr:\n%swant:\n%s", stderr, want.String())
			}
		})
	}
}

// A file of a few kilobytes where aliases stand for blocks that hold aliases:
// 300 pipelines, each with 300 features, each with a list of 100 types of
// events, all written once. Read in full it is millions of nodes; the reading
// stops at the limit of the aliases with one problem on the line of an alias.
func TestRunValidate_aliasesMultiply(t *testing.T) {
	const pipelines, features, types = 300, 300, 100
	var text strings.Builder
	text.WriteString("pipelines:\n  - &pipeline\n    name: user-orders\n    entity_type: user\n    features:\n")
	text.WriteString("      - &feature\n        name: orders_1h\n        agg: count\n        window: 1h\n")
	text.WriteString("        on: [orders.created" + strings.Repeat(", orders.created", types-1) + "]\n")
	text.WriteString(strings.Repeat("      - *feature\n", features))
	// The first alias of a pipeline stands on the line after these.
	firstLine := strings.Count(text.String(), "\n") + 1
	text.WriteString(strings.Repeat("  - *pipeline\n", pipelines))

	path := writeConfig(t, text.String())
	code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
	if code != 2 || stdout != "" {
		t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s", code, clip(stdout), clip(stderr))
	}
	if strings.Count(stderr, "\n") != 1 || !strings.HasSuffix(stderr, "\n") {
		t.Fatalf("stderr = %q, want one line", clip(stderr))
	}
	place, reason, found := strings.Cut(strings.TrimPrefix(stderr, path+":"), ": ")
	line, err := strconv.Atoi(place)
	if !found || err != nil || line < firstLine || line >= firstLine+pipelines {
		t.Errorf("stderr = %q, want the path and the line of an alias of the pipeline, from %d to %d", clip(stderr), firstLine, firstLine+pipelines-1)
	}
	if !strings.Contains(reason, "aliases") {
		t.Errorf("reason = %q, want it to name the aliases", reason)
	}
}

// A file where a thousand aliases stand for one scalar of ten kilobytes. Each
// alias is one node, so the limit of the nodes lets them through, and the
// text would be read once for every alias. The reading stops at the limit of
// the text with one problem on the line of an alias. It does so both for a
// value the check would turn down, with a problem that quotes it for every
// alias, and for an expression the check would accept, after compiling it
// for every alias.
func TestRunValidate_aliasesOfLongText(t *testing.T) {
	const length, aliases = 10_000, 1000
	cases := []struct {
		name string
		// head is the top of the file, with the anchor; alias gives the line
		// that repeats it for the i-th time.
		head  string
		alias func(i int) string
	}{
		{
			name:  "name that no pipeline has",
			head:  "outputs:\n  - name: results\n    type: stdout\n    pipelines:\n      - &long " + strings.Repeat("x", length) + "\n",
			alias: func(int) string { return "      - *long\n" },
		},
		{
			// But for the limit this file is a config the check accepts.
			name:  "expression that compiles",
			head:  "pipelines:\n  - name: user-orders\n    entity_type: user\n    when: &long " + strings.Repeat("1 + ", length/4-2) + "1 > 0\n    features:\n",
			alias: func(i int) string { return fmt.Sprintf("      - {name: orders_%d, when: *long}\n", i) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The first alias stands on the line after the head.
			firstLine := strings.Count(tc.head, "\n") + 1
			var text strings.Builder
			text.WriteString(tc.head)
			for i := 0; i < aliases; i++ {
				text.WriteString(tc.alias(i))
			}
			path := writeConfig(t, text.String())
			code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
			if code != 2 || stdout != "" {
				t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s", code, clip(stdout), clip(stderr))
			}
			if strings.Count(stderr, "\n") != 1 || !strings.HasSuffix(stderr, "\n") {
				t.Fatalf("stderr = %q, want one line", clip(stderr))
			}
			place, reason, found := strings.Cut(strings.TrimPrefix(stderr, path+":"), ": ")
			line, err := strconv.Atoi(place)
			if !found || err != nil || line < firstLine || line >= firstLine+aliases {
				t.Errorf("stderr = %q, want the path and the line of an alias, from %d to %d", clip(stderr), firstLine, firstLine+aliases-1)
			}
			if !strings.Contains(reason, "aliases") {
				t.Errorf("reason = %q, want it to name the aliases", reason)
			}
		})
	}
}

// A file of a few kilobytes where aliases put one pattern into 19300 fields
// of mappings. The pattern is short, and its repeat stands for a program of
// megabytes: compiled for every field, it would keep the check busy for
// minutes. The pattern is turned down before anything compiles it, with a
// problem at every key that holds it; the same file with a pattern of an
// ordinary size is accepted.
func TestRunValidate_patternTooLarge(t *testing.T) {
	const routes, fields = 193, 100
	config := func(pattern string) string {
		var text strings.Builder
		text.WriteString("pipelines:\n  - {name: user-orders, entity_type: user}\nroutes:\n")
		text.WriteString("  - name: orders\n    topics: [orders.created]\n    event:\n      type: orders.created\n      entity: {type: user, id: =body.user_id}\n      attrs: &attrs\n")
		text.WriteString("        a0: &pattern '=key matches \"" + pattern + "\"'\n")
		for i := 1; i < fields; i++ {
			text.WriteString(fmt.Sprintf("        a%d: *pattern\n", i))
		}
		for i := 1; i < routes; i++ {
			text.WriteString(fmt.Sprintf("  - {name: orders-%d, topics: [orders.created], event: {type: orders.created, entity: {type: user, id: =body.user_id}, attrs: *attrs}}\n", i))
		}
		return text.String()
	}
	const words = "aA|bA|cA|dA|eA|fA|gA|hA|iA|jA|kA|lA|mA|nA|oA|pA|qA|rA|sA|tA|uA|vA|wA|xA|yA|zA"

	t.Run("repeat of 1000", func(t *testing.T) {
		path := writeConfig(t, config("("+words+"){1000}"))
		code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
		if code != 2 || stdout != "" {
			t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s", code, clip(stdout), clip(stderr))
		}
		lines := strings.Split(strings.TrimSuffix(stderr, "\n"), "\n")
		if len(lines) != routes*fields {
			t.Fatalf("stderr has %d lines, want %d, one for each field: %s", len(lines), routes*fields, clip(stderr))
		}
		first := path + ": routes[0].event.attrs.a0: pattern too large: its repeats {n} expand to 79000 instructions, the limit is 2000 (1:5)"
		if lines[0] != first {
			t.Errorf("the first line of stderr = %q, want %q", clip(lines[0]), first)
		}
		last := fmt.Sprintf("%s: routes[%d].event.attrs.a%d: pattern too large", path, routes-1, fields-1)
		if !strings.HasPrefix(lines[len(lines)-1], last) {
			t.Errorf("the last line of stderr = %q, want it to start with %q", clip(lines[len(lines)-1]), last)
		}
	})

	t.Run("repeat of 20", func(t *testing.T) {
		path := writeConfig(t, config("("+words+"){20}"))
		code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
		if code != 0 || stderr != "" {
			t.Fatalf("exit code = %d, stderr = %q; want 0 and an empty stderr", code, clip(stderr))
		}
		if stdout != path+": ok\n" {
			t.Errorf("stdout = %q, want the path and ok", clip(stdout))
		}
	})
}

// The secrets of a config come from the environment and never show in the
// output, whether the config is accepted or not.
func TestRunValidate_secretsStayOut(t *testing.T) {
	secrets := map[string]string{
		"TEST_ADMIN_TOKEN":    "token-4f9d2c71",
		"TEST_KAFKA_PASSWORD": "password-8a31e6b0",
		"TEST_WEBHOOK_SECRET": "secret-c57d09aa",
	}
	lookupEnv := func(name string) (string, bool) {
		value, set := secrets[name]
		return value, set
	}
	const head = `
server:
  admin_token: "${TEST_ADMIN_TOKEN}"
sources:
  - name: main
    type: kafka
    brokers: [localhost:9092]
    topics: [orders.created]
    sasl: {mechanism: plain, username: reader, password: "${TEST_KAFKA_PASSWORD}"}
outputs:
  - name: hook
    type: webhook
    url: https://hooks.example/results
    secret: "${TEST_WEBHOOK_SECRET}"
`
	cases := []struct {
		name string
		text string
		code int
	}{
		{"accepted", head + "pipelines:\n  - {name: user-orders, entity_type: user}\n", 0},
		{"accepted with a warning", head, 0},
		{"problems of the check", head + "pipelines:\n  - {name: User_Orders, emit: sometimes}\n", 2},
		{"problem beside a secret", strings.Replace(head, "mechanism: plain, username: reader", "mechanism: gssapi", 1), 2},
		{"problem of the parse", head + "listn: 1\n", 2},
		{"secret of a wrong type", strings.Replace(head, `"${TEST_ADMIN_TOKEN}"`, `["${TEST_ADMIN_TOKEN}"]`, 1), 2},
		{"secret in a number", "engine:\n  max_batch: ${TEST_ADMIN_TOKEN}\n", 2},
		{"secret in a duration", "engine:\n  linger: ${TEST_ADMIN_TOKEN}\n", 2},
		{"secret in an unknown field", "server:\n  token: ${TEST_ADMIN_TOKEN}\n", 2},
		{"secret as an alias", "server:\n  admin_token: *${TEST_ADMIN_TOKEN}\n", 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.text)
			code, stdout, stderr := execute([]string{"validate", "-c", path}, lookupEnv)
			if code != tc.code {
				t.Fatalf("exit code = %d, want %d\nstderr: %s", code, tc.code, stderr)
			}
			for name, secret := range secrets {
				if strings.Contains(stdout, secret) || strings.Contains(stderr, secret) {
					t.Errorf("the output holds the value of %s\nstdout: %s\nstderr: %s", name, stdout, stderr)
				}
			}
		})
	}
}

// Every mistake in the definition of a feature, a window, a key or the rings
// of a pipeline stops validate with the code 2 and the path to the key: it
// names the pipeline and the feature by their places.
func TestRunValidate_definitionsOfFeatures(t *testing.T) {
	// good is a sound feature before the one with the mistake.
	const good = "      - {name: orders_1h, agg: count, window: 1h}\n"
	feature := func(keys string) string {
		return "pipelines:\n  - name: user-orders\n    entity_type: user\n    features:\n" + good + "      - {" + keys + "}\n"
	}
	pipeline := func(keys string) string {
		return "pipelines:\n  - {name: user-orders, " + keys + "}\n"
	}
	const at = "pipelines[0].features[1]."
	cases := []struct {
		name string
		text string
		key  string
	}{
		// Windows.
		{"window below the range", feature("name: a, agg: count, window: 500ms"), at + "window"},
		{"window above the range", feature("name: a, agg: count, window: 367d"), at + "window"},
		{"window with a part of a second", feature("name: a, agg: count, window: 1500ms"), at + "window"},
		{"buckets below the range", feature("name: a, agg: count, window: 1h, buckets: 0"), at + "buckets"},
		{"buckets above the range", feature("name: a, agg: count, window: 1h, buckets: 241"), at + "buckets"},
		{"buckets that do not divide the window", feature("name: a, agg: count, window: 1h, buckets: 7"), at + "buckets"},
		{"buckets of a window of all time", feature("name: a, agg: count, window: all, buckets: 2"), at + "buckets"},

		// Aggregations.
		{"unknown aggregation", feature("name: a, agg: median, value: e.amount, window: 1h"), at + "agg"},
		{"both agg and expr", feature("name: a, agg: count, window: 1h, expr: f.orders_1h"), at + "expr"},
		{"neither agg nor expr", feature("name: a"), at + "agg"},
		{"no value", feature("name: a, agg: sum, window: 1h"), at + "value"},
		{"no window", feature("name: a, agg: count"), at + "window"},
		{"window that is not needed", feature("name: a, agg: last, value: e.amount, window: 1h"), at + "window"},
		{"value that is not needed", feature("name: a, agg: count, value: e.amount, window: 1h"), at + "value"},
		{"window of a derived feature", feature("name: a, expr: f.orders_1h, window: 1h"), at + "window"},
		{"expr reads itself", feature("name: a, expr: f.a + 1"), at + "expr"},
		{"expr reads a feature below", feature("name: a, expr: f.b}\n      - {name: b, agg: age"), at + "expr"},
		{"expr reads an unknown name", feature("name: a, expr: f.nosuch"), at + "expr"},
		{"expr does not compile", feature("name: a, expr: f.orders_1h +"), at + "expr"},
		{"when does not compile", feature("name: a, agg: age, when: e.amount >"), at + "when"},
		{"value does not compile", feature("name: a, agg: last, value: e.amount +"), at + "value"},

		// The schema.
		{"name off the pattern", feature("name: 1a, agg: age"), at + "name"},
		{"name longer than 63 characters", feature("name: " + strings.Repeat("a", 64) + ", agg: age"), at + "name"},
		{"repeated name", feature("name: orders_1h, agg: age"), at + "name"},
		{"257 features", feature("name: a, agg: age") + manyFeatures(255), "pipelines[0].features"},

		// The state.
		{"history above the range", pipeline("entity_type: user, history: 501"), "pipelines[0].history"},
		{"history below the range", pipeline("entity_type: user, history: -1"), "pipelines[0].history"},
		{"dedup above the range", pipeline("entity_type: user, dedup: 1025"), "pipelines[0].dedup"},
		{"key of another form", pipeline("entity_type: user, key: device"), "pipelines[0].key"},
		{"key without a name of a link", pipeline("entity_type: user, key: links."), "pipelines[0].key"},
		{"key entity without entity_type", pipeline("key: entity"), "pipelines[0].entity_type"},
		{"cache of no states", "storage: {cache_entities: 0}\n" + pipeline("entity_type: user"), "storage.cache_entities"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.text)
			code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
			if code != 2 || stdout != "" {
				t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s", code, stdout, stderr)
			}
			if want := path + ": " + tc.key + ": "; !strings.HasPrefix(stderr, want) || strings.Count(stderr, "\n") != 1 {
				t.Errorf("stderr = %q, want one line that starts with %q", stderr, want)
			}
		})
	}
}

// manyFeatures writes count sound features.
func manyFeatures(count int) string {
	var text strings.Builder
	for i := range count {
		fmt.Fprintf(&text, "      - {name: more_%d, agg: age}\n", i)
	}
	return text.String()
}
