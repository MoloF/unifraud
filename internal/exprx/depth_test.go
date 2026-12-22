package exprx

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// A problem is found wherever it stands in an expression: under a predicate,
// in a variable, after a pipe, in a branch of a condition, behind ?? and ?.,
// in an index, in a map and in a list, among the arguments of a function and
// of a method. Every row has its problem under a call whose result has a
// known type, where a second pass of the type check would not look.
func TestCompile_errorAtAnyDepth(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
		reason string
		column int
	}{
		// Predicates.
		{"body of a predicate", ScopeRecord, `filter(body.items, limit > 1)`, "unknown name limit", 20},
		{"next to the element of a predicate", ScopeRecord, `filter(body.items, # > limit)`, "unknown name limit", 24},
		{"function inside a predicate", ScopeRecord, `map(body.items, div(#, limit))`, "unknown name limit", 24},
		{"variable inside a predicate", ScopeRecord, `all(body.items, {let n = limit; # > n})`, "unknown name limit", 26},
		{"body of reduce", ScopeRecord, `reduce(body.items, #acc + score, 0)`, "unknown name score", 27},
		{"first value of reduce", ScopeRecord, `reduce(body.items, #acc + #, now())`, "unknown name now", 30},
		{"order of sortBy", ScopeRecord, `sortBy(body.items, #.n, order)`, "unknown name order", 25},
		{"bound of a slice inside a predicate", ScopeRecord, `count(body.items, #.items[limit:] != nil)`, "unknown name limit", 27},
		{"predicate of sum", ScopeRecord, `sum(body.items, div(#, limit))`, "unknown name limit", 24},
		{"predicate of groupBy", ScopeRecord, `groupBy(body.items, sqrt(limit))`, "unknown name limit", 26},
		{"unknown function inside a predicate", ScopeRecord, `filter(body.items, total(#) > 1)`, "unknown name total", 20},
		{"unknown function in the bound of a slice", ScopeRecord, `body.items[total(body.offsets):]`, "unknown name total", 12},
		{"record inside a predicate of a feature", ScopeEvent, `filter(e.items, sqrt(body.n) > 1)`, "unknown name body", 22},
		{"type() inside a predicate of a feature", ScopeEvent, `map(e.items, div(#, type()))`, "string is not callable", 21},
		{"index of the element where a predicate has none", ScopeRecord, `filter(body.items, len(#.tags[#index:]) > 0)`, "unknown pointer #index", 31},

		// Variables.
		{"value of a variable", ScopeRecord, `let n = div(limit, 2); n > 1`, "unknown name limit", 13},
		{"after a variable", ScopeRecord, `let n = 1; div(n, limit) > 1`, "unknown name limit", 19},
		{"variable that is not declared", ScopeRecord, `body.items[:n]`, "unknown name n", 13},
		{"record in a variable of a rule", ScopeRule, `let n = sqrt(body.n); n > 1`, "unknown name body", 14},

		// Pipes.
		{"before a pipe", ScopeRecord, `limit | sqrt()`, "unknown name limit", 1},
		{"argument after a pipe", ScopeRecord, `body.amount | div(limit)`, "unknown name limit", 19},
		{"predicate after a pipe", ScopeRecord, `body.items | filter(# > limit) | len()`, "unknown name limit", 25},

		// Conditions, ?? and ?.
		{"first branch of a condition", ScopeRecord, `sqrt(key == "a" ? limit : 1)`, "unknown name limit", 19},
		{"second branch of a condition", ScopeRecord, `sqrt(key == "a" ? 1 : limit)`, "unknown name limit", 23},
		{"condition itself", ScopeRecord, `sqrt(limit ? 1 : 2)`, "unknown name limit", 6},
		{"right side of ??", ScopeRecord, `div(body.a ?? limit, 2)`, "unknown name limit", 15},
		{"left side of ??", ScopeRecord, `div(limit ?? 1, 2)`, "unknown name limit", 5},
		{"before ?.", ScopeRecord, `sqrt(limit?.n)`, "unknown name limit", 6},
		{"index after ?.", ScopeRecord, `sqrt(body?.[limit])`, "unknown name limit", 13},
		{"bound of a slice after ?.", ScopeRecord, `body.items?.[limit:]`, "unknown name limit", 14},
		{"bound of a slice in a chain with ?.", ScopeRecord, `body?.items[limit:]`, "unknown name limit", 13},
		{"event in a branch of a derived feature", ScopeDerived, `sqrt(f.orders_1h > 1 ? e.n : 1)`, "unknown name e", 24},
		{"now() in a branch of a rule", ScopeRule, `score > 0.5 ? div(now().Unix(), 60) > 1 : false`, "unknown name now", 19},

		// An index, a map, a list.
		{"index", ScopeRecord, `sqrt(body.items[limit])`, "unknown name limit", 17},
		{"value of a map", ScopeRecord, `log1p({a: limit}.a)`, "unknown name limit", 11},
		{"key of a map", ScopeRecord, `{(limit): 1}`, "unknown name limit", 3},
		{"element of a list", ScopeRecord, `log1p([limit][0])`, "unknown name limit", 8},
		{"function that is not called in a list", ScopeRecord, `sqrt(len([1, len]))`, "len is a function, not a variable", 14},

		// Arguments.
		{"argument of a method", ScopeRecord, `date(body.at).Format(layout)`, "unknown name layout", 22},
		{"argument of a function inside a method", ScopeRecord, `date(body.at).Add(duration(limit)).Hour()`, "unknown name limit", 28},
		{"argument of a method before another method", ScopeRecord, `date(body.at).In(timezone(zone)).Hour() > 1`, "unknown name zone", 27},
		{"second argument of a builtin", ScopeRecord, `date(body.at, layout).Hour()`, "unknown name layout", 15},

		// Features.
		{"unknown feature in the bound of a slice", ScopeRule, `e.items[f.nope:]`, "unknown feature nope", 9},
		{"unknown feature under a function", ScopeDerived, `sqrt(f.nope)`, "unknown feature nope", 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, features)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error = %v, want *CompileError", tc.source, err)
			}
			if !strings.Contains(compileErr.Reason, tc.reason) {
				t.Errorf("Compile(%q) reason = %q, want it to contain %q", tc.source, compileErr.Reason, tc.reason)
			}
			if compileErr.Line != 1 || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d", tc.source, compileErr.Line, compileErr.Column, tc.column)
			}
		})
	}
}

// A bound of a slice is a number. Where the type of a bound is known and is
// not one, the expression does not compile, under a field of the data as
// well: the slice would fail on every record and every event.
func TestCompile_boundOfSliceThatIsNotNumber(t *testing.T) {
	cases := []struct {
		name   string
		scope  Scope
		source string
		reason string
		column int
	}{
		{"string for the lower bound", ScopeRecord, `body.items[topic:]`, "non-integer slice index string", 12},
		{"string for the upper bound", ScopeRecord, `body.items[:key]`, "non-integer slice index string", 13},
		{"boolean", ScopeRecord, `body.items[true:]`, "non-integer slice index bool", 12},
		{"string in a feature", ScopeEvent, `len(e.items[route:]) > 0`, "non-integer slice index string", 13},
		{"string in a variable", ScopeRecord, `let n = "a"; body.items[:n]`, "non-integer slice index string", 26},
		{"slice of a string for a bound", ScopeRecord, `body.items[key[1:2]:]`, "non-integer slice index string", 15},
		{"types that do not fit inside a bound", ScopeRecord, `body.items[topic + 1:]`, "mismatched types string and int", 18},
		// Where the type of the sliced value is known, expr-lang itself asks
		// for an integer.
		{"string for a bound of a string", ScopeRecord, `key[topic:]`, "non-integer slice index string", 5},
		{"fraction for a bound of a string", ScopeRecord, `key[ts:]`, "non-integer slice index float64", 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, nil)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error = %v, want *CompileError", tc.source, err)
			}
			if !strings.Contains(compileErr.Reason, tc.reason) {
				t.Errorf("Compile(%q) reason = %q, want it to contain %q", tc.source, compileErr.Reason, tc.reason)
			}
			if compileErr.Line != 1 || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d", tc.source, compileErr.Line, compileErr.Column, tc.column)
			}
		})
	}
}

// A value whose type is not known cannot be called: the data holds no
// functions, and expr-lang would not look at the arguments of such a call.
// The error stands at the name the call is written with.
func TestCompile_callOfValueOfUnknownType(t *testing.T) {
	cases := []struct {
		name   string
		scope  Scope
		source string
		called string
		column int
	}{
		{"field of a record", ScopeRecord, `body.format(1)`, "format", 6},
		{"field of a record, types that do not fit among the arguments", ScopeRecord, `body.format(topic + 1)`, "format", 6},
		{"attribute of an event", ScopeEvent, `e.format("a") == "b"`, "format", 3},
		{"header", ScopeRecord, `headers.get("x-event-id")`, "get", 9},
		{"variable of the scope", ScopeRecord, `item(1)`, "item", 1},
		{"variable of the expression", ScopeRecord, `let g = body.fn; g(1)`, "g", 18},
		{"field of the element of a predicate", ScopeRecord, `map(body.items, #.fn(1))`, "fn", 19},
		{"call inside the arguments of such a call", ScopeRecord, `body.a.b(num(1)).c(limit)`, "b", 8},
		{"method of the result of a function without a type", ScopeRecord, `coalesce(date(body.a), date(body.b)).Hour()`, "Hour", 38},
		{"under a function", ScopeRule, `div(e.total(), 2) > 1`, "total", 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, nil)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error = %v, want *CompileError", tc.source, err)
			}
			if want := "cannot call " + tc.called + ": "; !strings.HasPrefix(compileErr.Reason, want) {
				t.Errorf("Compile(%q) reason = %q, want it to start with %q", tc.source, compileErr.Reason, want)
			}
			if compileErr.Line != 1 || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d", tc.source, compileErr.Line, compileErr.Column, tc.column)
			}
		})
	}
}

// The slices and the calls an expression may hold give what they gave before
// the checks around them: the bounds of a slice are checked as variables in
// front of it, and the tree is put back for the program.
func TestProgram_Eval_slices(t *testing.T) {
	body, err := DecodeJSON([]byte(`{"items": ["a", "b", "c", "d"], "offset": 2, "rows": [[1, 2, 3]], "name": "abcdef", "at": "2026-03-03T09:15:00Z"}`))
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	vars := RecordVars{Body: body, Key: "ab", Ts: 1.5}
	cases := []struct {
		name   string
		source string
		want   any
	}{
		{"number with a fraction for a bound", `body.items[ts:]`, []any{"b", "c", "d"}},
		{"result of div for a bound", `body.items[div(len(body.items), 2):]`, []any{"c", "d"}},
		{"negative bound", `body.items[:-1]`, []any{"a", "b", "c"}},
		{"both bounds from the data", `body.items[body.offset - 1:body.offset + 1]`, []any{"b", "c"}},
		{"variable for a bound", `let n = len(key); body.items[:n]`, []any{"a", "b"}},
		// first is a function of the language, as len is.
		{"function of the language for a bound", `body.items[first(body.rows[0]):]`, []any{"b", "c", "d"}},
		{"slice of a slice", `body.items[1:3][1:]`, []any{"c"}},
		{"slice inside a bound", `body.items[body.rows[0][1:][0]:]`, []any{"c", "d"}},
		{"slice of a string", `body.name[1:3] + "x"`, "bcx"},
		{"slice of a variable of a known type", `key[1:]`, "b"},
		{"slice inside a predicate", `map(body.rows, #[len(key):])`, []any{[]any{int64(3)}}},
		{"index of the element for a bound", `map(body.items, len(body.items[#index:]))`, []any{4, 3, 2, 1}},
		{"slice in the collection of a predicate", `filter(body.items, # in body.items[body.offset:])`, []any{"c", "d"}},
		{"slice after ?.", `body.items?.[1:2]`, []any{"b"}},
		{"slice of a missing field after ?.", `body.nope?.[1:2]`, nil},
		{"slice of a value behind ??", `(body.nope ?? body.items)[3:]`, []any{"d"}},
		{"slice in a branch of a condition", `key == "ab" ? body.items[:1] : body.items[1:]`, []any{"a"}},
		{"method of a time after a slice", `date(body.at).Hour() + len(body.items[1:])`, 12},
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
				t.Errorf("Eval(%q) = %#v (%T), want %#v (%T)", tc.source, got, got, tc.want, tc.want)
			}
		})
	}
}
