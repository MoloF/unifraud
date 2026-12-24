package exprx

import (
	"errors"
	"fmt"
	"regexp/syntax"
	"slices"
	"strconv"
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
		{"letters of any script", `^\p{L}+$`},
		{"letters of any script up to 100 times, no anchor", `\p{L}{1,100}`},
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

// joinPatterns writes an expression that matches the key against every
// pattern, and returns it with the place of the last matches in it.
func joinPatterns(patterns ...string) (source string, lastColumn int) {
	parts := make([]string, len(patterns))
	for i, pattern := range patterns {
		parts[i] = `key matches ` + pattern
	}
	source = strings.Join(parts, " || ")
	return source, strings.LastIndex(source, "matches") + 1
}

// The constant patterns of one expression have a limit together: with the
// patterns below the expression is exactly at it and compiles, and one more
// pattern, the smallest there is, does not. The error names the size, the
// limit and the matches that went over.
func TestCompile_patternsTogether(t *testing.T) {
	if maxPatternsSize != 10_000 {
		t.Fatalf("the test is written for a limit of 10000, the limit is %d", maxPatternsSize)
	}
	repeat := func(pattern string, count int) []string {
		patterns := make([]string, count)
		for i := range patterns {
			patterns[i] = pattern
		}
		return patterns
	}
	letter := patternSize(parsePattern(t, `\pL`))
	if letter < 600 {
		t.Fatalf(`the size of \pL is %d, want more than 600`, letter)
	}
	// As many classes as fit, and a literal for what they leave.
	letters := append(repeat(`"\\pL"`, int(10_000/letter)), `"`+strings.Repeat("x", int(10_000%letter))+`"`)

	cases := []struct {
		name string
		// patterns are at the limit together, each as it is written in the
		// expression.
		patterns []string
		// next is the pattern that goes over it, and size what all of them
		// take with it.
		next string
		size int
	}{
		{"repeats", repeat(`"x{0,1000}"`, 5), `"y"`, 10_001},
		{"repeats and a large one", repeat(`"x{0,1000}"`, 5), `"^x{0,1000}$"`, 12_002},
		{"classes without repeats", letters, `"y"`, 10_001},
		{"lists of words", repeat(`"`+strings.Repeat("x", 1000)+`"`, 10), `"y"`, 10_001},
		{"pieces that the optimizer joins", repeat(`"x{0," + "1000}"`, 5), `"y" + "z"`, 10_002},
		{"constants and pieces", append(repeat(`"x{0,1000}"`, 4), `"x{0," + "1000}"`), `"y" + "z"`, 10_002},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source, _ := joinPatterns(tc.patterns...)
			if _, err := Compile(source, ScopeRecord, nil); err != nil {
				t.Fatalf("Compile at the limit: %v", err)
			}
			source, column := joinPatterns(append(slices.Clone(tc.patterns), tc.next)...)
			_, err := Compile(source, ScopeRecord, nil)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile over the limit: error = %v, want *CompileError", err)
			}
			for _, part := range []string{"patterns too large", strconv.Itoa(tc.size), strconv.Itoa(maxPatternsSize)} {
				if !strings.Contains(compileErr.Reason, part) {
					t.Errorf("reason = %q, want it to contain %q", compileErr.Reason, part)
				}
			}
			if compileErr.Line != 1 || compileErr.Column != column {
				t.Errorf("place = %d:%d, want 1:%d, the matches that goes over the limit", compileErr.Line, compileErr.Column, column)
			}
		})
	}
}

// The patterns count together wherever they stand, and a computed pattern
// does not count.
func TestCompile_patternsTogetherAtAnyPlace(t *testing.T) {
	const pattern = `"^x{0,1000}$"`
	four := `key matches ` + pattern + ` && topic matches ` + pattern +
		` && any(body.items, # matches ` + pattern + `) && (body.kind matches ` + pattern + ` ? 1 : 2) == 1`
	cases := []struct {
		name   string
		source string
		fails  bool
	}{
		{"four patterns", four, false},
		{"four patterns and computed ones", four + ` && key matches topic && key matches body.pattern`, false},
		{"five patterns", four + ` && body.name matches ` + pattern, true},
		{"the fifth in a branch that is never taken", four + ` && (false && key matches ` + pattern + `)`, true},
		{"the fifth in the bound of a slice", four + ` && len(body.items[key matches ` + pattern + ` ? 1 : 2:]) > 0`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, ScopeRecord, nil)
			if !tc.fails {
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "patterns too large") {
				t.Errorf("Compile: %v, want an error about the patterns together", err)
			}
		})
	}
}

func parsePattern(t *testing.T, pattern string) *syntax.Regexp {
	t.Helper()
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		t.Fatalf("syntax.Parse(%q): %v", pattern, err)
	}
	return parsed
}

// The size of a pattern is the instructions of its program and the ranges of
// its classes.
func TestPatternSize(t *testing.T) {
	cases := []struct {
		pattern string
		want    int64
	}{
		{`abc`, 3},
		{`^x{0,1000}$`, 2002},
		{`[a-z0-9]`, 3},
		{`[a-z][0-9]`, 4},
		// The ranges of a class inside a repeat count once without an anchor.
		{`[a-z0-9]{10}`, 12},
		{`([a-z]{2}-){3}`, 16},
		{`[a-z0-9]*`, 5},
		{`.`, 1},
	}
	for _, tc := range cases {
		t.Run(tc.pattern, func(t *testing.T) {
			if got := patternSize(parsePattern(t, tc.pattern)); got != tc.want {
				t.Errorf("patternSize = %d, want %d", got, tc.want)
			}
		})
	}
}

// Every copy of a class inside a repeat of an anchored pattern counts its
// ranges, and nothing else about the size depends on the anchor.
func TestPatternSize_anchored(t *testing.T) {
	letters := classRanges(parsePattern(t, `\pL`), false)
	if letters < 600 {
		t.Fatalf(`\pL has %d ranges, want more than 600`, letters)
	}
	cases := []struct {
		pattern string
		// size is the number of instructions, and copies how many times the
		// ranges of \pL are counted.
		size   int64
		copies int64
	}{
		// What stands for an anchor.
		{`^\pL{20}$`, 22, 20},
		{`\A\pL{20}$`, 22, 20},
		{`(^\pL{20}$)`, 24, 20},
		{`((?i:^)\pL{20}$)`, 24, 20},
		{`(^)\pL{20}$`, 24, 20},
		{`(?:^)*\pL{20}`, 23, 20},
		{`(?:^)+\pL{20}`, 22, 20},
		{`(?:^)?\pL{20}`, 22, 20},
		{`(?:^){2}\pL{20}`, 22, 20},
		{`(?:^a|^b)\pL{20}`, 25, 20},
		{`^\pL{20}|^a`, 24, 20},

		// How many copies a repeat makes.
		{`^\pL`, 2, 1},
		{`^\pL+$`, 4, 1},
		{`^\pL*$`, 5, 1},
		{`^\pL{2,5}$`, 10, 5},
		{`^\pL{3,}$`, 6, 3},
		{`^\pL{0,}$`, 5, 1},
		{`^(\pL{3}-){4}$`, 26, 12},

		// What does not.
		{`\pL{20}`, 20, 1},
		{`\pL{20}$`, 21, 1},
		{`(^|\s)\pL{20}`, 25, 1},
		{`(?m)^\pL{20}$`, 22, 1},
		{`(?m:^)\pL{20}$`, 22, 1},
		{`a^\pL{20}$`, 23, 1},
		{`a?^\pL{20}$`, 24, 1},
	}
	for _, tc := range cases {
		t.Run(tc.pattern, func(t *testing.T) {
			want := tc.size + tc.copies*letters
			if strings.Contains(tc.pattern, `\s`) {
				// [\t\n\f\r ] is three ranges.
				want += 3
			}
			if got := patternSize(parsePattern(t, tc.pattern)); got != want {
				t.Errorf("patternSize = %d, want %d", got, want)
			}
		})
	}
	// Without a class the anchor changes nothing.
	if got := patternSize(parsePattern(t, `^x{0,1000}$`)); got != 2002 {
		t.Errorf("patternSize of ^x{0,1000}$ = %d, want 2002", got)
	}
}

// The ranges of an anchored pattern count towards the limit of an expression.
func TestCompile_anchoredClasses(t *testing.T) {
	six := make([]string, 6)
	for i := range six {
		six[i] = `"^\\pL{990}$"`
	}
	// The first pattern goes over the limit by itself.
	source, _ := joinPatterns(six...)
	_, err := Compile(source, ScopeRecord, nil)
	var compileErr *CompileError
	if !errors.As(err, &compileErr) {
		t.Fatalf("Compile of six patterns: error = %v, want *CompileError", err)
	}
	size := patternSize(parsePattern(t, `^\pL{990}$`))
	for _, part := range []string{"patterns too large", strconv.FormatInt(size, 10), strconv.Itoa(maxPatternsSize)} {
		if !strings.Contains(compileErr.Reason, part) {
			t.Errorf("reason = %q, want it to contain %q", compileErr.Reason, part)
		}
	}
	if compileErr.Line != 1 || compileErr.Column != 5 {
		t.Errorf("place = %d:%d, want 1:5, the first matches", compileErr.Line, compileErr.Column)
	}

	cases := []struct {
		source string
		fails  bool
	}{
		{`key matches "\\pL{20}"`, false},
		{`key matches "(^|\\s)\\pL{20}"`, false},
		{`key matches "^\\pL+$" && len(key) <= 20`, false},
		{`key matches "^\\pL{20}$"`, true},
		{`key matches "^\\p{L}{1,100}$"`, true},
	}
	for _, tc := range cases {
		_, err := Compile(tc.source, ScopeRecord, nil)
		if tc.fails != (err != nil) || tc.fails && !strings.Contains(err.Error(), "patterns too large") {
			t.Errorf("Compile(%s): %v, want an error about the size: %v", tc.source, err, tc.fails)
		}
	}
}

// A list of words takes no more than its text, so the longest list one
// pattern may hold fits in an expression.
func TestPatternSize_listOfWords(t *testing.T) {
	words := make([]string, 900)
	for i := range words {
		words[i] = fmt.Sprintf("word-%03d", i*i%1000)
	}
	for _, pattern := range []string{
		strings.Join(words, "|"),
		`^(` + strings.Join(words, "|") + `)$`,
		`^(?:` + strings.Join(words[:3], "|") + `)$`,
	} {
		if got := patternSize(parsePattern(t, pattern)); got > int64(len(pattern)) {
			t.Errorf("the size of a list of words of %d bytes is %d, want no more than its length", len(pattern), got)
		}
	}
}
