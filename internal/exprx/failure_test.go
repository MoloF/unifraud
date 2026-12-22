package exprx

import "testing"

// A failure inside the language comes back from Eval as an error. An integer
// divided by zero and an index past the end are panics of the Go runtime
// where they happen; they concern one event and must not take the process
// down.
func TestProgram_Eval_failureIsAnError(t *testing.T) {
	vars := EventVars{
		Hour: 9,
		E: map[string]any{
			"name":  "first",
			"items": []any{int64(1), int64(2)},
			"zero":  int64(0),
		},
	}
	cases := []struct {
		name   string
		source string
	}{
		{"remainder of a division by zero", `hour % (hour - hour) == 0`},
		{"remainder of a division by a zero of the data", `7 % e.zero == 0`},
		{"index past the end of a list", `e.items[10] == 1`},
		{"index before the start of a list", `e.items[-10] == 1`},
		{"text where a whole number is expected", `int(e.name) > 0`},
		{"list where a number is expected", `e.items + 1 > 0`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := Compile(tc.source, ScopeEvent, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			if got, err := program.Eval(vars); err == nil {
				t.Errorf("Eval(%q) = %#v, want an error", tc.source, got)
			}
			if got, err := program.EvalBool(vars); err == nil {
				t.Errorf("EvalBool(%q) = %v, want an error", tc.source, got)
			}
		})
	}
}
