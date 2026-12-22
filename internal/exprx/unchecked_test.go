package exprx

import (
	"errors"
	"reflect"
	"testing"
)

// An expression that cannot be evaluated on any data does not compile,
// wherever its problem stands: a name outside the scope, now(), an unknown
// function, type() in the scope of an event, types that are known not to fit.
// Here the problem stands under a call whose result has a known type: in the
// arguments of div, log1p and sqrt, and in an expression a method is called
// on. expr-lang checks an expression once more for every visitor of its tree
// and, on a later pass, takes such a call for checked: it does not look under
// it again, and the error of the first pass is lost.
func TestCompile_errorUnderCall(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
		// column is where the problem stands.
		column int
	}{
		{"unknown name in a route", ScopeRecord, `div(limit, 2)`, 5},
		{"now() in a route", ScopeRecord, `div(now().Unix(), 60) > 1`, 5},
		{"f in a route", ScopeRecord, `div(f.orders_1h, 2)`, 5},
		{"score in a route", ScopeRecord, `sqrt(score) > 1`, 6},
		{"unknown function in a route", ScopeRecord, `log1p(total(body.items))`, 7},
		{"types that do not fit in a route", ScopeRecord, `div(topic + 1, 2)`, 11},
		{"now() under a method in a route", ScopeRecord, `date(now()).Unix() > 0`, 6},
		{"unknown name as an argument of a method", ScopeRecord, `date(body.at).Format(layout) == "x"`, 22},

		{"body in a feature", ScopeEvent, `div(body.amount, 2) > 1`, 5},
		{"score in a feature", ScopeEvent, `sqrt(score) > 1`, 6},
		{"now() in a feature", ScopeEvent, `log1p(now().Unix()) > 1`, 7},
		{"type() in the scope of an event", ScopeEvent, `div(type(), 2) > 1`, 5},
		{"body under a method in a feature", ScopeEvent, `date(body.at).Hour() > 1`, 6},

		{"e in a derived feature", ScopeDerived, `div(e.amount, f.orders_1h)`, 5},
		{"now() in a derived feature", ScopeDerived, `log1p(now().Unix())`, 7},

		{"body in a rule", ScopeRule, `div(body.amount, 2) > 1`, 5},
		{"now() in a rule", ScopeRule, `sqrt(now().Unix()) > 1`, 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, features)
			if err == nil {
				t.Fatalf("Compile(%q) compiled, want an error", tc.source)
			}
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error is %T, want *CompileError: %v", tc.source, err, err)
			}
			if compileErr.Line != 1 || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d, the place of the problem: %v", tc.source, compileErr.Line, compileErr.Column, tc.column, err)
			}
		})
	}
}

// A name that is not a variable of the scope does not compile, wherever it
// stands in the expression. expr-lang looks a name up only where it checks
// the types, and it checks neither the bounds of a slice of a value whose
// type it does not know nor the arguments of a call of such a value. A field
// of a record or of an event is such a value. A name in one of these places
// compiles, and the read then fails on every record and every event.
func TestCompile_nameBesideFieldOfData(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
		// column is where the name stands. It is 0 where any place will do:
		// a call of a field of the data may be turned down as a whole.
		column int
	}{
		// The bounds of a slice.
		{"unknown name", ScopeRecord, `body.items[limit:]`, 12},
		{"f in a route", ScopeRecord, `body.items[:f.orders_1h]`, 13},
		{"body in a feature", ScopeEvent, `e.items[body.offset:]`, 9},
		{"score in a feature", ScopeEvent, `len(e.items[score:]) > 0`, 13},
		{"body in a rule", ScopeRule, `len(e.items[body.offset:]) > 0`, 13},
		{"now()", ScopeEvent, `e.items[now():]`, 9},
		{"now() in a route", ScopeRecord, `len(body.items[:now().Hour()]) > 0`, 17},
		// pick is a name the language does not have. A function of the
		// language, such as first, is a bound in its place: see the table of
		// TestProgram_Eval_sliceAndCallInTheirPlace.
		{"unknown function", ScopeRecord, `body.items[pick(body.offsets):]`, 12},
		{"type() in the scope of an event", ScopeEvent, `e.items[type():]`, 9},
		{"function that is not called", ScopeRecord, `body.items[len:1]`, 12},
		{"slice of a slice", ScopeRecord, `body.items[1:2][limit:]`, 17},

		// The arguments of a call.
		{"unknown name as an argument", ScopeRecord, `body.format(limit)`, 0},
		{"score as an argument in a route", ScopeRecord, `body.format(score)`, 0},
		{"now() as an argument", ScopeEvent, `e.format(now())`, 0},
		{"function that is not called as an argument", ScopeRecord, `body.format(upper)`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, features)
			if err == nil {
				t.Fatalf("Compile(%q) compiled, want an error", tc.source)
			}
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error is %T, want *CompileError: %v", tc.source, err, err)
			}
			if tc.column == 0 {
				return
			}
			if compileErr.Line != 1 || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d, the place of the name: %v", tc.source, compileErr.Line, compileErr.Column, tc.column, err)
			}
		})
	}
}

// The same places with what the scope does have compile and evaluate: a slice
// of a field of the data with numbers, fields and results of functions for
// bounds, a function with a typed result, a method of a time.
func TestProgram_Eval_sliceAndCallInTheirPlace(t *testing.T) {
	body, err := DecodeJSON([]byte(`{"items": ["a", "b", "c", "d"], "offset": 2, "offsets": [1, 2], "at": "2026-03-03T09:15:00Z"}`))
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	vars := RecordVars{Body: body, Key: "ab"}
	cases := []struct {
		name   string
		source string
		want   any
	}{
		{"numbers for bounds", `body.items[1:3]`, []any{"b", "c"}},
		{"field of the record for a bound", `body.items[body.offset:]`, []any{"c", "d"}},
		{"result of a function for a bound", `body.items[:len(key)]`, []any{"a", "b"}},
		// first is a function of the language: every one of them but now()
		// stays available.
		{"function of the language over the data for a bound", `body.items[first(body.offsets):]`, []any{"b", "c", "d"}},
		{"function with a typed result", `div(len(body.items), body.offset)`, 2.0},
		{"method of a time", `date(body.at).Hour()`, 9},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := Compile(tc.source, ScopeRecord, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			got, err := program.Eval(vars)
			if err != nil {
				t.Fatalf("Eval(%q): %v", tc.source, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Eval(%q) = %v (%T), want %v (%T)", tc.source, got, got, tc.want, tc.want)
			}
		})
	}
}
