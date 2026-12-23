package config

import (
	"strings"
	"testing"
)

// checked reads a text through the first three steps and runs the checks of
// routes and pipelines, so that a test can see what the validator kept.
func checked(t *testing.T, text string) *validator {
	t.Helper()
	doc, err := parse([]byte(text))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	applyDefaults(doc)
	v := newValidator(doc)
	v.routes(doc.config.Routes, doc.config.Sources)
	v.pipelines(doc.config.Pipelines)
	return v
}

// An expression that aliases repeat is compiled once, and its problem is
// still reported at every key that holds it. Without that a file of a few
// kilobytes makes the check compile one expression tens of thousands of
// times.
func TestValidate_expressionCompiledOnce(t *testing.T) {
	const routes, fields = 40, 50
	var text strings.Builder
	text.WriteString("routes:\n  - name: orders\n    topics: [orders.created]\n")
	text.WriteString("    when: &when 'body.kind == \"created\" && score > 1'\n")
	text.WriteString("    event:\n      type: orders.created\n      entity: {type: user, id: =body.user_id}\n      attrs: &attrs\n")
	text.WriteString("        a0: &amount '=num(body.amount) + limit'\n")
	for i := 1; i < fields; i++ {
		text.WriteString("        a" + strings.Repeat("x", i) + ": *amount\n")
	}
	for i := 1; i < routes; i++ {
		text.WriteString("  - {name: orders-" + strings.Repeat("x", i) + ", topics: [orders.created], when: *when, event: {type: orders.created, entity: {type: user, id: =body.user_id}, attrs: *attrs}}\n")
	}

	v := checked(t, text.String())

	// One when for all the routes; the fields are the type, the two fields
	// of the entity and the attribute.
	if len(v.expressions) != 1 {
		t.Errorf("the check compiled %d expressions, want 1", len(v.expressions))
	}
	if len(v.fields) != 4 {
		t.Errorf("the check read %d texts of fields, want 4", len(v.fields))
	}
	// Every when and every attribute is a problem of its own key.
	if want := routes + routes*fields; len(v.problems) != want {
		t.Fatalf("the check gave %d problems, want %d", len(v.problems), want)
	}
	keys := make(map[string]bool)
	for _, problem := range v.problems {
		keys[problem.Key] = true
		switch {
		case strings.HasSuffix(problem.Key, ".when"):
			if !strings.Contains(problem.Reason, "unknown name score") {
				t.Errorf("problem of %s = %q, want the unknown name score", problem.Key, problem.Reason)
			}
		default:
			if !strings.Contains(problem.Reason, "unknown name limit") {
				t.Errorf("problem of %s = %q, want the unknown name limit", problem.Key, problem.Reason)
			}
		}
	}
	if len(keys) != len(v.problems) {
		t.Errorf("the problems name %d keys, want %d, one for each", len(keys), len(v.problems))
	}
}

// What an expression gave is kept for its text in its scope, and for nothing
// else: the same text compiles in one place and does not compile in another.
// The features of a pipeline are compared with it at every place, without
// compiling it again.
func TestValidate_sameTextInAnotherPlace(t *testing.T) {
	pipeline := func(name string, features string) string {
		return "  - name: " + name + "\n    entity_type: user\n    features: [" + features + "]\n" +
			"    rules:\n      - {name: many-orders, when: f.ab > 1}\n"
	}
	feature := func(name string) string {
		return "{name: " + name + ", agg: count, window: 1h}"
	}
	cases := []struct {
		name string
		text string
		// keys are the keys of the problems, in the order of the file.
		keys []string
		// compiled is how many expressions the check compiled.
		compiled int
	}{
		{
			name: "record and event",
			text: "routes:\n  - name: orders\n    topics: [orders.created]\n    when: key != \"\"\n" +
				"    event: {type: orders.created, entity: {type: user, id: =body.user_id}}\n" +
				"pipelines:\n  - name: user-orders\n    entity_type: user\n    when: key != \"\"\n",
			keys:     []string{"pipelines[0].when"},
			compiled: 2,
		},
		{
			name: "event and rule",
			text: "pipelines:\n  - name: user-orders\n    entity_type: user\n    when: score > 0.5\n" +
				"    rules:\n      - {name: high-score, when: score > 0.5}\n",
			keys:     []string{"pipelines[0].when"},
			compiled: 2,
		},
		{
			name: "field of a mapping and condition",
			text: "routes:\n  - name: orders\n    topics: [orders.created]\n    when: =limit\n" +
				"    event: {type: orders.created, entity: {type: user, id: =limit}}\n",
			keys:     []string{"routes[0].when", "routes[0].event.entity.id"},
			compiled: 1,
		},
		{
			name: "pipelines with other features",
			text: "pipelines:\n" + pipeline("first", feature("ab")) + pipeline("second", feature("cd")) +
				pipeline("third", feature("ab")),
			keys:     []string{"pipelines[1].rules[0].when"},
			compiled: 1,
		},
		{
			name:     "features whose names give the same text when joined",
			text:     "pipelines:\n" + pipeline("first", feature("ab")) + pipeline("second", feature("a")+", "+feature("b")),
			keys:     []string{"pipelines[1].rules[0].when"},
			compiled: 1,
		},
		{
			name: "derived feature above and below what it reads",
			text: "pipelines:\n  - name: first\n    entity_type: user\n    features: [" + feature("ab") + ", {name: twice, expr: f.ab * 2}]\n" +
				"  - name: second\n    entity_type: user\n    features: [{name: twice, expr: f.ab * 2}, " + feature("ab") + "]\n",
			keys:     []string{"pipelines[1].features[0].expr"},
			compiled: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := checked(t, tc.text)
			var keys []string
			for _, problem := range v.problems {
				keys = append(keys, problem.Key)
			}
			if strings.Join(keys, " ") != strings.Join(tc.keys, " ") {
				t.Errorf("the problems are of %q, want %q: %+v", keys, tc.keys, v.problems)
			}
			if len(v.expressions) != tc.compiled {
				t.Errorf("the check compiled %d expressions, want %d", len(v.expressions), tc.compiled)
			}
		})
	}
}
