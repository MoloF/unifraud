package exprx

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A method of a time or of a time zone that is not called does not compile,
// wherever it stands. string would give the address of the function in the
// memory of the process: an ID made of it changes after every start.
func TestCompile_methodAsValue(t *testing.T) {
	cases := []struct {
		name   string
		source string
		// method is the method the error names, where it stands first in the
		// expression.
		method string
	}{
		{"alone", `date(body.at).Unix`, "Unix"},
		{"in string", `string(date(body.at).Unix)`, "Unix"},
		{"in string through a pipe", `date(body.at).Unix | string()`, "Unix"},
		{"another method in string", `string(date(body.at).Location)`, "Location"},
		{"in brackets", `string(date(body.at)["Unix"])`, `"Unix"`},
		{"in an array", `string([date(body.at).Unix])`, "Unix"},
		{"in a map", `string({a: date(body.at).Unix})`, "Unix"},
		{"in let", `let f = date(body.at).Unix; string(f)`, "Unix"},
		{"in let that is called", `let f = date(body.at).Unix; f()`, "Unix"},
		{"after ?.", `string(date(body.at)?.Unix)`, "Unix"},
		{"after ?. and another method", `string(date(body.at)?.UTC().Unix)`, "Unix"},
		{"argument of a function of the config", `coalesce(date(body.at).Unix, 1)`, "Unix"},
		{"argument of a function of the language", `type(date(body.at).Unix)`, "Unix"},
		{"under the argument of a method", `date(body.at).Format(string(date(body.at).Unix))`, "Unix"},
		{"in a comparison", `date(body.at).Unix == nil`, "Unix"},
		{"in ??", `string(date(body.at).Unix ?? 1)`, "Unix"},
		{"in a branch", `string(body.a ? date(body.at).Unix : 1)`, "Unix"},
		{"in a branch that is never taken", `false && date(body.at).Unix == nil`, "Unix"},
		{"in a predicate", `string(map([1], date(body.at).Unix))`, "Unix"},
		{"of the element of a predicate", `string(map([date(body.at)], #.Unix))`, "Unix"},
		{"in the bound of a slice", `body.items[date(body.at).Day:]`, "Day"},
		{"of a time that let names", `let d = date(body.at); string(d.Unix)`, "Unix"},
		{"of a time zone", `string(timezone("UTC").String)`, "String"},
		{"of a duration", `string((date(body.at) - date(body.at)).Hours)`, "Hours"},
		{"of a month", `string(date(body.at).Month().String)`, "String"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, ScopeRecord, nil)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error = %v, want *CompileError", tc.source, err)
			}
			if name := strings.Trim(tc.method, `"`); !strings.Contains(compileErr.Reason, name+" is a method") {
				t.Errorf("Compile(%q) reason = %q, want it to name %s", tc.source, compileErr.Reason, name)
			}
			if want := 1 + strings.Index(tc.source, tc.method); compileErr.Line != 1 || compileErr.Column != want {
				t.Errorf("Compile(%q) place = %d:%d, want 1:%d, the place of the method", tc.source, compileErr.Line, compileErr.Column, want)
			}
		})
	}
}

// The type of some values is known only when they are evaluated. A method that
// is not called is then a value no string is made of.
func TestProgram_Eval_methodOfValueOfUnknownType(t *testing.T) {
	vars := RecordVars{
		Body: map[string]any{"at": "2026-03-03T09:15:00Z", "name": "Unix"},
		// An element of the array of foreach may be a method.
		Item: time.Time{}.Unix,
	}
	for _, source := range []string{
		`string(coalesce(date(body.at)).Unix)`,
		`string(coalesce(date(body.at))?.Unix)`,
		`string(coalesce(date(body.at))[body.name])`,
		`string(get(coalesce(date(body.at)), "Unix"))`,
		`string((body.none ?? date(body.at)).Unix)`,
		`string((body.none == nil ? date(body.at) : 1).Unix)`,
		`string([1, date(body.at)][1].Unix)`,
		`string({a: 1, b: date(body.at)}.b.Unix)`,
		`string(map([1, date(body.at)][1:], .Unix))`,
		`string([coalesce(date(body.at)).Unix])`,
		`string({a: [1, coalesce(date(body.at)).Unix]})`,
		`string(groupBy([coalesce(date(body.at)).Unix], 1))`,
		`let d = coalesce(date(body.at)); string(d.Unix)`,
		`string(coalesce(date(body.at)).Local)`,
		`string(coalesce(timezone("UTC")).String)`,
		`string(item)`,
		`hash(string(item))`,
	} {
		t.Run(source, func(t *testing.T) {
			program, err := Compile(source, ScopeRecord, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", source, err)
			}
			got, err := program.Eval(vars)
			if err == nil {
				t.Fatalf("Eval(%q) = %v, want an error", source, got)
			}
			if !strings.Contains(err.Error(), "string: ") || !strings.Contains(err.Error(), "a method that is not called") {
				t.Errorf("Eval(%q) error = %q, want one of string about a method", source, err)
			}
		})
	}
}

// What is close to the reads above and is not one: a method that is called,
// and a field of the data with the name of a method.
func TestProgram_Eval_methodInItsPlace(t *testing.T) {
	body, err := DecodeJSON([]byte(`{"at": "2026-03-03T09:15:00Z", "Unix": 5, "name": "Unix", "none": null, "items": [{"Unix": 1}, {"Unix": 2}]}`))
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	vars := RecordVars{Body: body, Headers: map[string]any{"Unix": "9"}}
	cases := []struct {
		source string
		want   any
	}{
		{`date(body.at).Unix()`, int64(1772529300)},
		{`date(body.at)?.Unix()`, int64(1772529300)},
		{`map([date(body.at)], #.Day())`, []any{3}},

		{`body.Unix`, int64(5)},
		{`string(body.Unix)`, "5"},
		{`string(body[body.name])`, "5"},
		{`string(get(body, "Unix"))`, "5"},
		{`string(headers.Unix)`, "9"},
		{`string(body.none?.Unix)`, "<nil>"},
		{`string(map(body.items, .Unix))`, "[1 2]"},
	}
	for _, tc := range cases {
		t.Run(tc.source, func(t *testing.T) {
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

// The same value has the same string at every start and at every call. The
// string of a time zone is its name: expr-lang alone prints the tables of the
// zone, the part of them that is in force now and an address in the memory of
// the process. A map with a time, a time zone or NaN for a key has no string:
// fmt sorts the keys, and it leaves equal ones in the random order of the map
// and compares the zones by their addresses.
func TestProgram_Eval_stringOfTimeZone(t *testing.T) {
	const berlin = `timezone("Europe/Berlin")`
	vars := RecordVars{Body: map[string]any{"at": "2026-03-03T09:15:00Z", "list": []any{1, "a", nil, map[string]any{"b": true}}, "items": []any{
		map[string]any{"x": -1.0, "at": "2026-03-03T09:15:00+03:30"},
		map[string]any{"x": -2.0, "at": "2026-03-03T09:15:00+03:30"},
		map[string]any{"x": 4.0, "at": "2026-03-03T05:45:00Z"},
	}}}
	cases := []struct {
		source string
		// want is empty where the evaluation fails.
		want string
	}{
		{`string(` + berlin + `)`, "Europe/Berlin"},
		{berlin + ` | string()`, "Europe/Berlin"},
		{`string(date(body.at).In(` + berlin + `).Location())`, "Europe/Berlin"},
		{`string(date(body.at).Location())`, "UTC"},
		{`string(coalesce(` + berlin + `))`, "Europe/Berlin"},
		{`string(body.zone ?? ` + berlin + `)`, "Europe/Berlin"},
		{`string(first([` + berlin + `]))`, "Europe/Berlin"},
		{`string([` + berlin + `])`, "[Europe/Berlin]"},
		{`string({a: ` + berlin + `})`, "map[a:Europe/Berlin]"},
		{`string([body.zone ?? ` + berlin + `])`, ""},
		{`string({a: [1, body.zone ?? ` + berlin + `]})`, ""},
		{`string([reduce([1], #acc, ` + berlin + `)])`, ""},

		{`string(groupBy(body.items, sqrt(.x)))`, ""},
		{`hash(string(groupBy(body.items, sqrt(.x))))`, ""},
		{`string(groupBy(body.items, date(.at)))`, ""},
		{`string(groupBy(body.items, date(.at).In(` + berlin + `)))`, ""},
		{`string(groupBy(body.items, ` + berlin + `))`, ""},
		{`string(fromPairs(map(body.items, [sqrt(.x), .x])))`, ""},
		{`string(merge(groupBy(body.items, sqrt(.x)), {a: 1}))`, ""},
		{`string([groupBy(body.items, sqrt(.x))])`, ""},
		{`string({a: [groupBy(body.items, date(.at))]})`, ""},
		{`string(groupBy([groupBy(body.items, sqrt(.x))], 1))`, ""},

		{`string(groupBy([2, 1, nil, 2], #))`, "map[<nil>:[<nil>] 1:[1] 2:[2 2]]"},
		{`string(groupBy([4.0, 2.25], sqrt(#)))`, "map[1.5:[2.25] 2:[4]]"},
		{`string(groupBy(["b", "a"], #))`, "map[a:[a] b:[b]]"},
		{`string(groupBy(map(body.items, .at), date(#).UTC().Format("15:04")))`, "map[05:45:[2026-03-03T09:15:00+03:30 2026-03-03T09:15:00+03:30 2026-03-03T05:45:00Z]]"},
		{`string(date(body.at).In(` + berlin + `))`, "2026-03-03 10:15:00 +0100 CET"},
		{`string(date(body.at) - date(body.at))`, "0s"},
		{`string(body.list)`, "[1 a <nil> map[b:true]]"},
		{`string(groupBy([1, 2], # > 1))`, "map[false:[1] true:[2]]"},
		{`string(nil)`, "<nil>"},
		{`string(1.5)`, "1.5"},
	}
	for _, tc := range cases {
		t.Run(tc.source, func(t *testing.T) {
			program, err := Compile(tc.source, ScopeRecord, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			got, err := program.Eval(vars)
			if tc.want == "" {
				if err == nil || !strings.Contains(err.Error(), "string: the value is or holds what has no string form") {
					t.Fatalf("Eval(%q) = %v, %v; want an error of string", tc.source, got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Eval(%q): %v", tc.source, err)
			}
			if got != tc.want {
				t.Errorf("Eval(%q) = %q, want %q", tc.source, got, tc.want)
			}
		})
	}
}
