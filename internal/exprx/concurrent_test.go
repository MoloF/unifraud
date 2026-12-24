package exprx

import (
	"reflect"
	"sync"
	"testing"
)

// One program is evaluated by many goroutines at once, each with variables of
// its own: a program keeps nothing between evaluations and changes none of its
// constants. The race detector is what makes this a check.
func TestProgram_concurrentUse(t *testing.T) {
	cases := []struct {
		name   string
		source string
		// want gives the result for the score.
		want func(score float64) any
	}{
		{"variables", `f.orders_1h > 5 && score > 0.5`, func(score float64) any { return score > 0.5 }},
		{"constant pattern", `(type matches "^orders\\.[a-z]+$") && score > 0.5`, func(score float64) any { return score > 0.5 }},
		{"computed pattern", `(type matches "^" + entity) || score > 0.5`, func(score float64) any { return score > 0.5 }},
		{"set of constants", `entity in ["u-1", "u-2", "u-3"] ? score : -1`, func(score float64) any { return score }},
		{"constants through functions that order", `sort([3, 1, 2])[0] + reverse([4, 5])[0] + score`, func(score float64) any { return 6 + score }},
		{"variable and predicate", `let least = score; filter([0.0, 0.25, 0.75], # >= least)`, func(score float64) any {
			var kept []any
			for _, value := range []float64{0, 0.25, 0.75} {
				if value >= score {
					kept = append(kept, value)
				}
			}
			if kept == nil {
				kept = []any{}
			}
			return kept
		}},
		{"functions of the config", `num(e.amount) + score`, func(score float64) any { return 10 + score }},
		{"error", `e.name.first.second > score`, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := Compile(tc.source, ScopeRule, []string{"orders_1h"})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			var group sync.WaitGroup
			for worker := range 8 {
				group.Go(func() {
					for turn := range 200 {
						score := float64((worker*turn)%100) / 100
						vars := RuleVars{
							EventVars: EventVars{Type: "orders.created", Entity: "u-1", E: map[string]any{"amount": "10", "name": "plain"}},
							F:         map[string]float64{"orders_1h": 7},
							Score:     score,
						}
						got, err := program.Eval(&vars)
						if tc.want == nil {
							if err == nil {
								t.Errorf("Eval = %v, want an error", got)
							}
							continue
						}
						if want := tc.want(score); err != nil || !reflect.DeepEqual(got, want) {
							t.Errorf("Eval with the score %v = %v, %v; want %v", score, got, err, want)
						}
					}
				})
			}
			group.Wait()
		})
	}
}
