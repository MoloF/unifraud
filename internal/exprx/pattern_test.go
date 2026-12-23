package exprx

import (
	"errors"
	"fmt"
	"regexp/syntax"
	"strings"
	"testing"
)

// The patterns a config holds: anchors, classes, lists of words, repeats of
// a character or a class up to the largest count regexp takes, repeats of
// short groups. None of them comes near the limit.
func TestCompile_pattern(t *testing.T) {
	words := make([]string, 300)
	for i := range words {
		words[i] = fmt.Sprintf("word%03d", i)
	}
	cases := []struct {
		name    string
		pattern string
	}{
		{"anchors and classes", `^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$`},
		{"date", `^\d{4}-\d{2}-\d{2}$`},
		{"64 hexadecimal digits", `^[a-f0-9]{64}$`},
		{"class repeated from 1 to 30 times", `^[A-Z]{2}[0-9]{2}[A-Z0-9]{1,30}$`},
		{"group repeated a few times", `^(\d{1,3}\.){3}\d{1,3}$`},
		{"any character up to 253 times", `^.{1,253}$`},
		{"group of words repeated up to 50 times", `^(new|paid|sent){1,50}$`},
		{"repeat inside a repeat", `^([a-z]{2,8}-){1,20}[a-z]+$`},
		{"character repeated 1000 times", `^x{1000}$`},
		{"class repeated from 0 to 1000 times, the largest single repeat", `^[a-z0-9_-]{0,1000}$`},
		{"repeat without an upper bound", `^(ab){400,}$`},
		{"list of 300 words, no repeats", `^(` + strings.Join(words, "|") + `)$`},
		{"star and plus of a long group", `^(` + strings.Join(words, "|") + `)*x+$`},
		{"letters of any script", `^\p{L}{1,100}$`},
		{"case does not matter", `(?i)^order-[a-z]{8}$`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := `key matches "` + strings.ReplaceAll(tc.pattern, `\`, `\\`) + `"`
			if _, err := Compile(source, ScopeRecord, nil); err != nil {
				t.Fatalf("Compile(%q): %v", source, err)
			}
		})
	}
}

// A repeat {n} compiles to n copies of what it repeats, so a short pattern
// can stand for a program of megabytes. A constant pattern whose repeats
// compile to more than maxPatternRepeats instructions does not compile,
// wherever it stands; the error names the place of its matches and the size.
func TestCompile_patternTooLarge(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
		// size is what the repeats of the pattern compile to.
		size   int
		column int
	}{
		{"group repeated 1000 times", ScopeRecord, `key matches "(aA|bA|cA){1000}"`, 10000, 5},
		{"one over the limit", ScopeRecord, `key matches "x{0,1000}y{1}"`, 2001, 5},
		{"repeat inside a repeat", ScopeRecord, `key matches "((a{10}){10}){10}b{1000}"`, 2220, 5},
		{"many long repeats in one pattern", ScopeRecord, `key matches "a{1000}b{1000}c{1000}"`, 3000, 5},
		{"repeat of optional parts", ScopeRecord, `key matches "(a?){1000}"`, 4000, 5},
		{"in a feature", ScopeEvent, `type matches "(aA|bA|cA){1000}"`, 10000, 6},
		{"in a derived feature", ScopeDerived, `f.orders_1h > 1 && string(f.orders_1h) matches "(1|2){1000}"`, 3000, 40},
		{"in a rule", ScopeRule, `score > 0.5 && e.name matches "(aA|bA|cA){1000}"`, 10000, 23},
		{"on the second line", ScopeRecord, "key != \"\" &&\n  key matches \"(aA|bA|cA){1000}\"", 10000, 7},
		{"under a function", ScopeRecord, `sqrt(key matches "(a|b){1000}" ? 1 : 2)`, 3000, 10},
		{"in a predicate", ScopeRecord, `filter(body.items, # matches "(a|b){1000}")`, 3000, 22},
		{"in the bound of a slice", ScopeRecord, `body.items[key matches "(a|b){1000}" ? 1 : 2:]`, 3000, 16},
		{"in a branch that is never taken", ScopeRecord, `false && key matches "(a|b){1000}"`, 3000, 14},
		{"second pattern of the expression", ScopeRecord, `key matches "a{10}" && topic matches "(a|b){1000}"`, 3000, 30},
		// The optimizer joins the pieces into one constant, and the
		// compiler would compile it.
		{"written in pieces", ScopeRecord, `key matches "(a|b)" + "{1000}"`, 3000, 5},
		{"written in three pieces", ScopeRecord, `key matches "(a|" + "b)" + "{1000}"`, 3000, 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, features)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error = %v, want *CompileError", tc.source, err)
			}
			want := fmt.Sprintf("pattern too large: its repeats {n} expand to %d instructions, the limit is %d", tc.size, maxPatternRepeats)
			if compileErr.Reason != want {
				t.Errorf("Compile(%q) reason = %q, want %q", tc.source, compileErr.Reason, want)
			}
			line := 1 + strings.Count(tc.source, "\n")
			if compileErr.Line != line || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want %d:%d, the place of matches", tc.source, compileErr.Line, compileErr.Column, line, tc.column)
			}
		})
	}
}

// The limit is kept to the instruction, and a pattern at the limit works.
func TestCompile_patternAtTheLimit(t *testing.T) {
	if maxPatternRepeats != 2000 {
		t.Fatalf("the test is written for a limit of 2000, the limit is %d", maxPatternRepeats)
	}
	program, err := Compile(`key matches "^x{0,1000}$"`, ScopeRecord, nil)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	for key, want := range map[string]bool{
		"":                        true,
		strings.Repeat("x", 1000): true,
		strings.Repeat("x", 1001): false,
		"xy":                      false,
	} {
		got, err := program.EvalBool(RecordVars{Key: key})
		if err != nil {
			t.Fatalf("EvalBool with a key of %d characters: %v", len(key), err)
		}
		if got != want {
			t.Errorf("EvalBool with a key of %d characters = %v, want %v", len(key), got, want)
		}
	}
	if _, err := Compile(`key matches "^x{0,1000}y{1}$"`, ScopeRecord, nil); err == nil {
		t.Error("a pattern one instruction over the limit compiled, want an error")
	}
}

// A pattern that is not a regular expression does not compile, and the error
// takes one line with a place, also when the pattern becomes a constant only
// in the optimizer. A pattern that is computed from the data is not a
// constant: it is compiled when the expression is evaluated.
func TestCompile_patternThatIsNotOne(t *testing.T) {
	cases := []struct {
		name   string
		source string
		reason string
		column int
	}{
		{"constant", `key matches "("`, "error parsing regexp: missing closing ): `(`", 5},
		{"written in pieces", `key matches "(" + ""`, "error parsing regexp: missing closing ): `(`", 5},
		{"with a percent sign", `key matches "(%d"`, "error parsing regexp: missing closing ): `(%d`", 5},
		{"count over the largest regexp takes", `key matches "x{1001}"`, "error parsing regexp: invalid repeat count: `{1001}`", 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, ScopeRecord, nil)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error = %v, want *CompileError", tc.source, err)
			}
			if compileErr.Reason != tc.reason {
				t.Errorf("Compile(%q) reason = %q, want %q", tc.source, compileErr.Reason, tc.reason)
			}
			if compileErr.Line != 1 || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d", tc.source, compileErr.Line, compileErr.Column, tc.column)
			}
		})
	}

	for _, source := range []string{`key matches topic`, `key matches body.pattern`, `key matches "x{" + str(body.count) + "}"`} {
		if _, err := Compile(source, ScopeRecord, nil); err != nil {
			t.Errorf("Compile(%q): %v, want a computed pattern to compile", source, err)
		}
	}
}

// The size of a repeat follows the program regexp compiles it to.
func TestRepeatSize(t *testing.T) {
	cases := []struct {
		pattern string
		want    int64
	}{
		{`abc`, 0},
		{`(abc|def)*x+y?`, 0},
		{`x{3}`, 3},
		{`x{2,5}`, 8},
		{`x{0,1000}`, 2000},
		{`x{3,}`, 4},
		{`x{0,}`, 3},
		{`[a-z]{64}`, 64},
		{`(ab){10}`, 40},
		// Single characters to choose from are one class.
		{`(a|b|c){10}`, 30},
		{`(ab|cd|ef){10}`, 100},
		{`((a{10}){10}){10}`, 1220},
		{`a{10}b{20}`, 30},
		{`^(a{10}|b{20})$`, 30},
	}
	for _, tc := range cases {
		t.Run(tc.pattern, func(t *testing.T) {
			parsed, err := syntax.Parse(tc.pattern, syntax.Perl)
			if err != nil {
				t.Fatalf("syntax.Parse: %v", err)
			}
			if got := repeatSize(parsed); got != tc.want {
				t.Errorf("repeatSize = %d, want %d", got, tc.want)
			}
		})
	}
}

// A constant pattern of 10000 bytes compiles, and a longer one is turned down
// before anything reads it, also when the optimizer joins it out of pieces.
func TestCompile_patternTooLong(t *testing.T) {
	text := func(length int) string { return strings.Repeat("x", length) }
	cases := []struct {
		name   string
		source string
		reason string
	}{
		{"at the limit", `key matches "` + text(10_000) + `"`, ""},
		{"over the limit", `key matches "` + text(10_001) + `"`, "pattern too long: it has 10001 bytes, the limit is 10000"},
		{"over the limit in pieces", `key matches "` + text(6000) + `" + "` + text(6000) + `"`, "pattern too long: it has 12000 bytes, the limit is 10000"},
		{"classes", `key matches "` + strings.Repeat(`\\pL`, 5000) + `"`, "pattern too long: it has 15000 bytes, the limit is 10000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, ScopeRecord, nil)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				return
			}
			var compileErr *CompileError
			if !errors.As(err, &compileErr) || compileErr.Reason != tc.reason {
				t.Fatalf("Compile: %v, want %q", err, tc.reason)
			}
		})
	}
}
