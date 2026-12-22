package exprx

import (
	"errors"
	"testing"
)

// A name that is not a variable of the scope does not compile, and the name
// of a function that is not called is such a name: expr-lang takes it for a
// variable, and the read then fails on every record and every event. In a
// route and in a derived feature the name type is of this kind: the variable
// type belongs to an event.
func TestCompile_functionNameAsValue(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
		// column is where the name stands.
		column int
	}{
		{"type in a route", ScopeRecord, `type`, 1},
		{"type as an argument in a route", ScopeRecord, `coalesce(type, "orders.created")`, 10},
		{"type next to a condition in a route", ScopeRecord, `body.kind == "created" && type != nil`, 27},
		{"type in a derived feature", ScopeDerived, `coalesce(type, f.orders_1h)`, 10},
		{"builtin as a value", ScopeEvent, `coalesce(len, 1)`, 10},
		{"builtin in the place of a predicate", ScopeRecord, `map(body.items, upper)`, 17},
		{"function of the config as a value", ScopeRule, `num != nil`, 1},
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
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d, the place of the name", tc.source, compileErr.Line, compileErr.Column, tc.column)
			}
		})
	}
}

// The same names in their own places compile: a function that is called, and
// a field of the data that is named like a function.
func TestCompile_functionNameInItsPlace(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
	}{
		{"type() in a route", ScopeRecord, `type(body.amount) == "float"`},
		{"type() in a derived feature", ScopeDerived, `type(f.orders_1h) == "float"`},
		{"type as the variable of an event", ScopeEvent, `type == "orders.created"`},
		{"builtins that are called", ScopeRecord, `len(map(body.items, upper(#))) > 0`},
		{"functions of the config that are called", ScopeRecord, `num(body.amount) > 0 && str(body.user_id) != ""`},
		{"field of a record named like a function", ScopeRecord, `body.type == "created" && body.len > 0`},
		{"attribute named like a function", ScopeEvent, `e.type == "a" && e.num > 0`},
		{"key of a map named like a function", ScopeRule, `{type: 1, len: 2}.type == 1`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Compile(tc.source, tc.scope, features); err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
		})
	}
}
