package rule

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

var features = []string{"orders_1h", "amount_24h"}

func number(value float64) *float64 {
	return &value
}

// fileRules are the rules of the file in the tests below.
func fileRules() []config.Rule {
	return []config.Rule{
		{Name: "many-orders", When: "f.orders_1h >= 10", Level: event.LevelFlag, Action: "hold", Reason: "10 or more orders"},
		{Name: "off", When: "f.orders_1h >= 0", Level: event.LevelAct, Disabled: true},
		{Name: "large", When: "e.amount > 5000", Level: event.LevelAct, Score: number(0.7)},
	}
}

func namesOf(rules []*Rule) []string {
	names := []string{}
	for _, rule := range rules {
		names = append(names, rule.Name)
	}
	return names
}

func TestSet_Fire(t *testing.T) {
	cases := []struct {
		name    string
		overlay Overlay
		orders  float64
		amount  any
		fired   []string
		failed  []string
	}{
		{"nothing fires", Overlay{}, 1, 1.0, []string{}, []string{}},
		{"every rule that is true fires", Overlay{}, 10, 6000.0, []string{"many-orders", "large"}, []string{}},
		{"added rules stand after the file", Overlay{Added: []Rule{{Name: "b", When: "true"}, {Name: "a", When: "true"}}}, 10, 6000.0, []string{"many-orders", "large", "b", "a"}, []string{}},
		{"a rule of the file is off by the overlay", Overlay{Disabled: []string{"many-orders"}}, 10, 6000.0, []string{"large"}, []string{}},
		{"a name the file does not have does nothing", Overlay{Added: []Rule{{Name: "a", When: "true"}}, Disabled: []string{"a", "gone"}}, 1, 1.0, []string{"a"}, []string{}},
		{"an added rule that is off", Overlay{Added: []Rule{{Name: "a", When: "true", Disabled: true}}}, 1, 1.0, []string{}, []string{}},
		{"a comparison with a missing attribute is an error", Overlay{}, 1, nil, []string{}, []string{"large"}},
		{"a condition without a value is false", Overlay{Added: []Rule{{Name: "a", When: "e.nosuch"}}}, 1, 1.0, []string{}, []string{}},
		{"an error stops only its rule", Overlay{Added: []Rule{{Name: "a", When: "true"}}}, 10, "text", []string{"many-orders", "a"}, []string{"large"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			set, err := Compile(fileRules(), tc.overlay, features)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			attributes := map[string]any{}
			if tc.amount != nil {
				attributes["amount"] = tc.amount
			}
			vars := exprx.RuleVars{EventVars: exprx.EventVars{E: attributes}, F: map[string]float64{"orders_1h": tc.orders}}
			fired, failed := set.Fire(&vars, nil, nil)
			if !slices.Equal(namesOf(fired), tc.fired) || !slices.Equal(namesOf(failed), tc.failed) {
				t.Errorf("fired %q, failed %q; want %q and %q", namesOf(fired), namesOf(failed), tc.fired, tc.failed)
			}
		})
	}
}

// A rule comes out of a set with everything the config says of it, and a rule
// of an overlay with the default level.
func TestCompile_fields(t *testing.T) {
	set, err := Compile(fileRules(), Overlay{Added: []Rule{{Name: "added", When: "true"}, {Name: "zero", When: "true", Score: number(0)}}}, features)
	if err != nil {
		t.Fatal(err)
	}
	if set.Len() != 4 {
		t.Errorf("%d rules work, want 4", set.Len())
	}
	fired, _ := set.Fire(&exprx.RuleVars{EventVars: exprx.EventVars{E: map[string]any{"amount": 9000.0}}, F: map[string]float64{"orders_1h": 11}}, nil, nil)
	if len(fired) != 4 {
		t.Fatalf("%d rules fired, want 4", len(fired))
	}
	if r := fired[0]; r.Level != event.LevelFlag || r.Action != "hold" || r.Reason != "10 or more orders" || r.Score != nil {
		t.Errorf("rule %+v", r)
	}
	if r := fired[1]; r.Level != event.LevelAct || r.Score == nil || *r.Score != 0.7 {
		t.Errorf("rule %+v", r)
	}
	if r := fired[2]; r.Level != event.LevelFlag || r.Score != nil {
		t.Errorf("rule %+v, want the level flag", r)
	}
	if r := fired[3]; r.Score == nil || *r.Score != 0 {
		t.Errorf("rule %+v, want the score 0 that is set", r)
	}
}

func TestCompile_error(t *testing.T) {
	cases := []struct {
		name  string
		added Rule
		want  []string
	}{
		{"error in the expression", Rule{Name: "night", When: "f.orders_1h >"}, []string{"rule night: when: ", "(1:"}},
		{"unknown feature", Rule{Name: "night", When: "1 > 0 && f.orders_7d > 1"}, []string{"rule night: when: ", "orders_7d", "(1:"}},
		{"error in a rule that is off", Rule{Name: "night", When: "nosuch", Disabled: true}, []string{"rule night: when: ", "nosuch"}},
		{"no expression", Rule{Name: "night"}, []string{"rule night: when: "}},
		{"name of a rule of the file", Rule{Name: "large", When: "true"}, []string{"rule large: the name is taken"}},
		{"name off the pattern", Rule{Name: "Night", When: "true"}, []string{`rule "Night": the name does not match [a-z]`}},
		{"no name", Rule{When: "true"}, []string{`rule "": the name does not match`}},
		{"level none", Rule{Name: "night", When: "true", Level: event.LevelNone}, []string{"rule night: level: ", "none"}},
		{"score above 1", Rule{Name: "night", When: "true", Score: number(1.5)}, []string{"rule night: score: out of range"}},
		{"score below 0", Rule{Name: "night", When: "true", Score: number(-0.1)}, []string{"rule night: score: out of range"}},
		{"score that is not a number", Rule{Name: "night", When: "true", Score: number(math.NaN())}, []string{"rule night: score: out of range"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(fileRules(), Overlay{Added: []Rule{tc.added}}, features)
			if err == nil {
				t.Fatal("the set compiled")
			}
			for _, part := range tc.want {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q, want it to contain %q", err, part)
				}
			}
		})
	}
	if _, err := Compile(nil, Overlay{Added: []Rule{{Name: "a", When: "true"}, {Name: "a", When: "true"}}}, features); err == nil || !strings.Contains(err.Error(), "rule a: the name is taken") {
		t.Errorf("two added rules with one name: %v", err)
	}
}

func TestOverlay_CheckDisabled(t *testing.T) {
	if err := (Overlay{Disabled: []string{"large", "off"}}).CheckDisabled(fileRules()); err != nil {
		t.Errorf("names of the file: %v", err)
	}
	// An added rule is not a rule of the file.
	foreign := Overlay{Added: []Rule{{Name: "night", When: "true"}}, Disabled: []string{"large", "night"}}
	if err := foreign.CheckDisabled(fileRules()); err == nil || !strings.Contains(err.Error(), `"night"`) {
		t.Errorf("a name the file does not have: %v", err)
	}
}
