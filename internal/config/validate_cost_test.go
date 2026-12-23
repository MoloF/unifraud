package config

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/exprx"
)

// allocated returns how many bytes of memory work takes from the allocator.
// It counts every allocation, also the ones that are freed at once.
func allocated(work func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	work()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A file may hold one expression at hundreds of keys: aliases repeat it at
// the price of a few bytes each. Reading such a file compiles the expression
// once for all the keys of one scope, whatever features their pipelines have,
// not once for every key that holds it.
//
// The count of compilations shows in the memory they take. The pattern of the
// expressions below stands at the largest size a pattern may have, and one
// compilation of it allocates about a megabyte, far more than the rest of the
// reading of a small file. A reading that compiled the expression at every
// key would allocate hundreds of times that.
func TestRead_expressionRepeatedByAliases(t *testing.T) {
	// keys is how many keys hold the expression in each file. budget is how
	// many compilations the reading of a file may cost in memory: a few for
	// the expression itself and the YAML around it, and far fewer than keys.
	const keys, budget = 300, 20

	const recordCondition = `key matches "x{0,1000}"`
	const eventCondition = `type matches "x{0,1000}"`
	const ruleCondition = `f.orders_1h > 1 && type matches "x{0,1000}"`

	// lines writes one line for each key from the first to the last and puts
	// the number of the key into it.
	lines := func(line string, first, last int) string {
		var text strings.Builder
		for i := first; i <= last; i++ {
			text.WriteString(fmt.Sprintf(line, i))
		}
		return text.String()
	}
	const event = "event: {type: orders.created, entity: {type: user, id: =body.user_id}}"
	pipeline := func(name string, more string) string {
		return "  - name: " + name + "\n    entity_type: user\n" +
			"    features:\n      - {name: orders_1h, agg: count, window: 1h}\n" + more + "    rules:\n"
	}
	otherPipelines := func() string {
		var text strings.Builder
		for i := 1; i < keys; i++ {
			text.WriteString(pipeline(fmt.Sprintf("p%d", i), fmt.Sprintf("      - {name: n%d, agg: count, window: 1h}\n", i)))
			text.WriteString("      - {name: r, when: *when}\n")
		}
		return text.String()
	}
	cases := []struct {
		name string
		// source is the expression; scope and features are where it stands.
		source   string
		scope    exprx.Scope
		features []string
		// text holds the expression at one key with an anchor and at
		// keys-1 keys through aliases of it.
		text string
	}{
		{
			name:   "condition of a route",
			source: recordCondition,
			scope:  exprx.ScopeRecord,
			text: "routes:\n" +
				"  - {name: orders, topics: [orders.created], when: &when '" + recordCondition + "', " + event + "}\n" +
				lines("  - {name: orders-%d, topics: [orders.created], when: *when, "+event+"}\n", 1, keys-1),
		},
		{
			name:   "field of a mapping",
			source: recordCondition,
			scope:  exprx.ScopeRecord,
			text: "routes:\n  - name: orders\n    topics: [orders.created]\n    event:\n" +
				"      type: orders.created\n      entity: {type: user, id: =body.user_id}\n      attrs:\n" +
				"        a0: &field '=" + recordCondition + "'\n" +
				lines("        a%d: *field\n", 1, keys-1),
		},
		{
			name:   "condition of the features of two pipelines",
			source: eventCondition,
			scope:  exprx.ScopeEvent,
			text: "pipelines:\n  - name: user-orders\n    entity_type: user\n    features:\n" +
				"      - {name: n0, agg: count, window: 1h, when: &when '" + eventCondition + "'}\n" +
				lines("      - {name: n%d, agg: count, window: 1h, when: *when}\n", 1, keys/2-1) +
				"  - name: other-orders\n    entity_type: user\n    features:\n" +
				lines("      - {name: n%d, agg: count, window: 1h, when: *when}\n", keys/2, keys-1),
		},
		{
			name:     "condition of a rule in two pipelines with the same features",
			source:   ruleCondition,
			scope:    exprx.ScopeRule,
			features: []string{"orders_1h"},
			text: "pipelines:\n" +
				pipeline("first", "") +
				"      - {name: r0, when: &when '" + ruleCondition + "'}\n" +
				lines("      - {name: r%d, when: *when}\n", 1, keys/2-1) +
				pipeline("second", "") +
				lines("      - {name: r%d, when: *when}\n", keys/2, keys-1),
		},
		{
			name:     "condition of a rule in pipelines with different features",
			source:   ruleCondition,
			scope:    exprx.ScopeRule,
			features: []string{"orders_1h"},
			text: "pipelines:\n" +
				pipeline("p0", "") +
				"      - {name: r, when: &when '" + ruleCondition + "'}\n" +
				otherPipelines(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := strings.Count(tc.text, "*when") + strings.Count(tc.text, "*field"); got != keys-1 {
				t.Fatalf("the file repeats the expression through %d aliases, want %d", got, keys-1)
			}
			var compileErr error
			once := allocated(func() {
				_, compileErr = exprx.Compile(tc.source, tc.scope, tc.features)
			})
			if compileErr != nil {
				t.Fatalf("Compile(%q): %v", tc.source, compileErr)
			}

			var problems []Problem
			reading := allocated(func() {
				_, _, problems = read([]byte(tc.text), lookup(nil))
			})
			if len(problems) > 0 {
				t.Fatalf("read gave %d problems, want none; the first: %+v", len(problems), problems[0])
			}
			if reading > budget*once {
				t.Errorf("reading the file allocated %d bytes, %d times one compilation of its expression (%d bytes); want no more than %d times: the expression is compiled once",
					reading, reading/once, once, budget)
			}
		})
	}
}
