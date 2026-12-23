package exprx

import (
	"math"
	"reflect"
	"testing"
)

// call describes one call of a function of the config: the arguments, and
// either the result or the fact of an error.
type call struct {
	name  string
	args  []any
	want  any
	fails bool
}

func checkCalls(t *testing.T, function func(...any) (any, error), calls []call) {
	t.Helper()
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			got, err := function(tc.args...)
			if tc.fails {
				if err == nil {
					t.Fatalf("result = %#v, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("result = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestNum(t *testing.T) {
	checkCalls(t, num, []call{
		{name: "integer as it is", args: []any{int64(7)}, want: int64(7)},
		{name: "float as it is", args: []any{1.5}, want: 1.5},
		{name: "nil", args: []any{nil}, want: nil},
		{name: "decimal string", args: []any{"129.90"}, want: 129.9},
		{name: "spaces around", args: []any{" 129.90 "}, want: 129.9},
		{name: "exponent", args: []any{"1e3"}, want: 1000.0},
		{name: "negative exponent", args: []any{"25E-1"}, want: 2.5},
		{name: "negative whole", args: []any{"-3"}, want: int64(-3)},
		{name: "plus sign", args: []any{"+3"}, want: int64(3)},
		{name: "whole number keeps every digit", args: []any{"9007199254740993"}, want: int64(9007199254740993)},
		{name: "whole number outside int64", args: []any{"92233720368547758070"}, want: 92233720368547758070.0},
		{name: "comma", args: []any{"1,5"}, fails: true},
		{name: "inf", args: []any{"inf"}, fails: true},
		{name: "nan", args: []any{"nan"}, fails: true},
		{name: "hexadecimal", args: []any{"0x10"}, fails: true},
		{name: "underscore", args: []any{"1_000"}, fails: true},
		{name: "word", args: []any{"abc"}, fails: true},
		{name: "empty string", args: []any{""}, fails: true},
		{name: "point without digits after", args: []any{"1."}, fails: true},
		{name: "point without digits before", args: []any{".5"}, fails: true},
		{name: "exponent without digits", args: []any{"1e"}, fails: true},
		{name: "number out of range", args: []any{"1e999"}, fails: true},
		{name: "space inside", args: []any{"1 000"}, fails: true},
		{name: "boolean", args: []any{true}, fails: true},
		{name: "list", args: []any{[]any{1}}, fails: true},
	})
}

func TestStr(t *testing.T) {
	checkCalls(t, str, []call{
		{name: "string as it is", args: []any{"a1"}, want: "a1"},
		{name: "empty string", args: []any{""}, want: ""},
		{name: "nil", args: []any{nil}, want: nil},
		{name: "integer", args: []any{int64(1042)}, want: "1042"},
		{name: "int", args: []any{-5}, want: "-5"},
		{name: "large integer", args: []any{int64(9007199254740993)}, want: "9007199254740993"},
		{name: "float", args: []any{129.9}, want: "129.9"},
		{name: "whole float has no fraction", args: []any{1042.0}, want: "1042"},
		{name: "large float has no exponent", args: []any{1e21}, want: "1000000000000000000000"},
		{name: "small float has no exponent", args: []any{0.0000001}, want: "0.0000001"},
		{name: "true", args: []any{true}, want: "true"},
		{name: "false", args: []any{false}, want: "false"},
		{name: "list", args: []any{[]any{1}}, fails: true},
		{name: "object", args: []any{map[string]any{"a": 1}}, fails: true},
	})
}

func TestUnix(t *testing.T) {
	checkCalls(t, unix, []call{
		{name: "rfc 3339", args: []any{"2026-03-03T09:15:00Z"}, want: 1772529300.0},
		{name: "fraction of a second", args: []any{"2026-03-03 09:15:00.250"}, want: 1772529300.25},
		{name: "milliseconds", args: []any{int64(1772529300250)}, want: 1772529300.25},
		{name: "seconds as string", args: []any{"1772529300"}, want: 1772529300.0},
		{name: "nil", args: []any{nil}, want: nil},
		{name: "not a time", args: []any{"yesterday"}, fails: true},
		{name: "boolean", args: []any{true}, fails: true},
	})
}

func TestCoalesce(t *testing.T) {
	checkCalls(t, coalesce, []call{
		{name: "first value", args: []any{"a", "b"}, want: "a"},
		{name: "nil is skipped", args: []any{nil, "b"}, want: "b"},
		{name: "empty string is skipped", args: []any{"", nil, "c"}, want: "c"},
		{name: "zero is a value", args: []any{nil, 0, 5}, want: 0},
		{name: "false is a value", args: []any{nil, false, true}, want: false},
		{name: "nothing left", args: []any{nil, ""}, want: nil},
		{name: "no arguments", args: nil, want: nil},
	})
}

func TestHash(t *testing.T) {
	checkCalls(t, hash, []call{
		{name: "string", args: []any{"203.0.113.7"}, want: "fec52565aa0cf18f"},
		// A number hashes as its string form, so 1042 and "1042" link.
		{name: "integer", args: []any{int64(1042)}, want: mustHash(t, "1042")},
		{name: "float", args: []any{129.9}, want: mustHash(t, "129.9")},
		{name: "nil", args: []any{nil}, want: nil},
		{name: "empty string", args: []any{""}, want: nil},
		{name: "list", args: []any{[]any{1}}, fails: true},
	})
}

func mustHash(t *testing.T, text string) string {
	t.Helper()
	got, err := hash(text)
	if err != nil {
		t.Fatalf("hash(%q): %v", text, err)
	}
	digest, ok := got.(string)
	if !ok || len(digest) != 16 {
		t.Fatalf("hash(%q) = %#v, want 16 hexadecimal digits", text, got)
	}
	return digest
}

func TestDiv(t *testing.T) {
	checkCalls(t, div, []call{
		{name: "floats", args: []any{300.0, 8.0}, want: 37.5},
		{name: "integers divide as numbers", args: []any{7, 2}, want: 3.5},
		{name: "integer and float", args: []any{int64(3), 1.5}, want: 2.0},
		{name: "zero divisor", args: []any{300.0, 0}, want: 0.0},
		{name: "zero float divisor", args: []any{300.0, 0.0}, want: 0.0},
		{name: "zero by zero", args: []any{0, 0}, want: 0.0},
		{name: "string", args: []any{"300", 8}, fails: true},
		{name: "nil dividend", args: []any{nil, 8}, fails: true},
		{name: "nil divisor", args: []any{8, nil}, fails: true},
	})
}

func TestLog1p(t *testing.T) {
	checkCalls(t, log1p, []call{
		{name: "zero", args: []any{0}, want: 0.0},
		{name: "positive", args: []any{math.E - 1}, want: 1.0},
		{name: "negative keeps the sign", args: []any{-(math.E - 1)}, want: -1.0},
		{name: "integer", args: []any{int64(0)}, want: 0.0},
		{name: "string", args: []any{"1"}, fails: true},
		{name: "nil", args: []any{nil}, fails: true},
	})
}

func TestSqrt(t *testing.T) {
	checkCalls(t, sqrt, []call{
		{name: "integer", args: []any{16}, want: 4.0},
		{name: "float", args: []any{2.25}, want: 1.5},
		{name: "zero", args: []any{0.0}, want: 0.0},
		{name: "string", args: []any{"16"}, fails: true},
		{name: "nil", args: []any{nil}, fails: true},
	})
}

func TestSqrt_negative(t *testing.T) {
	got, err := sqrt(-1.0)
	if err != nil {
		t.Fatalf("sqrt(-1): %v", err)
	}
	if f, ok := got.(float64); !ok || !math.IsNaN(f) {
		t.Errorf("sqrt(-1) = %#v, want NaN", got)
	}
}

// The arguments of a function are checked when the expression is compiled:
// their number is known in advance.
func TestCompile_argumentCount(t *testing.T) {
	for _, source := range []string{`num()`, `num(1, 2)`, `div(1)`, `sqrt()`, `hash(1, 2)`} {
		if _, err := Compile(source, ScopeRecord, nil); err == nil {
			t.Errorf("Compile(%q) compiled, want an error", source)
		}
	}
}

// ScalarText gives the text str() gives.
func TestScalarText(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  string
		ok    bool
	}{
		{"string", "a", "a", true},
		{"empty string", "", "", true},
		{"whole number", int64(1042), "1042", true},
		{"whole float", 1042.0, "1042", true},
		{"fraction", 129.9, "129.9", true},
		{"boolean", true, "true", true},
		{"nil", nil, "", false},
		{"list", []any{1}, "", false},
		{"object", map[string]any{}, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := ScalarText(tc.value); got != tc.want || ok != tc.ok {
				t.Errorf("ScalarText = %q, %v; want %q, %v", got, ok, tc.want, tc.ok)
			}
		})
	}
}
