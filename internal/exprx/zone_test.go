package exprx

import (
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// What depends on the server or on chance does not compile in any scope: the
// time zone of the server and the order of the keys of a map. The error names
// what is off and the place where its name stands.
func TestCompile_serverZoneAndKeyOrder(t *testing.T) {
	features := []string{"orders_1h"}
	// A place is a scope with a string and a map its expressions have.
	places := []struct {
		name  string
		scope Scope
		text  string
		keyed string
	}{
		{"record", ScopeRecord, `body.at`, `body.payload`},
		{"event", ScopeEvent, `e.at`, `e.payload`},
		{"derived", ScopeDerived, `string(f.orders_1h)`, `{a: f.orders_1h}`},
		{"rule", ScopeRule, `e.at`, `links`},
	}
	// {text} and {keyed} stand for the string and the map of a scope. The
	// place of the error is where the first off name stands.
	cases := []struct {
		name   string
		source string
		off    string
	}{
		{"zone in timezone", `timezone("Local")`, `"Local"`},
		{"zone in timezone of a time", `date({text}).In(timezone("Local")).Hour()`, `"Local"`},
		{"zone in timezone through a pipe", `"Local" | timezone()`, `"Local"`},
		{"zone in timezone past the functions", `::timezone("Local")`, `"Local"`},
		{"zone in date", `date({text}, "2006-01-02", "Local")`, `"Local"`},
		{"zone in date under a method", `date({text}, "2006-01-02", "Local").Unix() > 0`, `"Local"`},
		{"method", `date({text}).Local()`, `Local`},
		{"method before another one", `date({text}).Local().Hour() > 1`, `Local`},
		{"method through ?.", `date({text})?.Local()`, `Local`},
		{"method through let", `let d = date({text}); d.Local().Hour()`, `Local`},
		{"method that let names", `let g = date({text}).Local; g()`, `Local`},
		{"method in a predicate", `map([date({text})], #.Local())`, `Local`},
		{"method in a branch that is never taken", `false && date({text}).Local().Hour() > 1`, `Local`},
		{"keys", `keys({keyed})`, `keys`},
		{"keys inside sort", `sort(keys({keyed}))`, `keys`},
		{"keys inside len", `len(keys({keyed})) > 1`, `keys`},
		{"keys through a pipe", `{keyed} | keys()`, `keys`},
		{"keys past the functions", `::keys({keyed})`, `keys`},
		{"values", `values({keyed})`, `values`},
		{"values inside sort", `sort(values({keyed}))`, `values`},
		{"values inside len", `len(values({keyed}))`, `values`},
		{"toPairs", `toPairs({keyed})`, `toPairs`},
		{"toPairs inside sort", `sort(toPairs({keyed}))`, `toPairs`},
		{"toPairs inside len", `len(toPairs({keyed}))`, `toPairs`},
	}
	for _, place := range places {
		for _, tc := range cases {
			t.Run(place.name+"/"+tc.name, func(t *testing.T) {
				source := strings.NewReplacer("{text}", place.text, "{keyed}", place.keyed).Replace(tc.source)
				_, err := Compile(source, place.scope, features)
				var compileErr *CompileError
				if !errors.As(err, &compileErr) {
					t.Fatalf("Compile(%q) error = %v, want *CompileError", source, err)
				}
				if !strings.Contains(compileErr.Reason, strings.Trim(tc.off, `"`)) {
					t.Errorf("Compile(%q) reason = %q, want it to name %s", source, compileErr.Reason, tc.off)
				}
				if want := 1 + strings.Index(source, tc.off); compileErr.Line != 1 || compileErr.Column != want {
					t.Errorf("Compile(%q) place = %d:%d, want 1:%d, the place of %s", source, compileErr.Line, compileErr.Column, want, tc.off)
				}
			})
		}
	}
}

// The name of the zone is found also when the optimizer joins it out of
// pieces, and the file that holds the zone of the server in the database of
// zones of some systems is the same zone.
func TestCompile_serverZoneInAnotherForm(t *testing.T) {
	for _, source := range []string{
		`timezone("Lo" + "cal")`,
		`date(body.at, "2006-01-02", "Lo" + "cal")`,
		`timezone("localtime")`,
		`timezone("./localtime")`,
		`timezone("system/localtime")`,
		`date(body.at, "2006-01-02", "system/localtime")`,
	} {
		if _, err := Compile(source, ScopeRecord, nil); err == nil {
			t.Errorf("Compile(%q) compiled, want an error", source)
		}
	}
}

// The name Local is off only where it stands for the zone: the data may have
// a field of that name and hold such a string.
func TestProgram_Eval_localInData(t *testing.T) {
	vars := RecordVars{Body: map[string]any{"Local": int64(5), "kind": "Local"}}
	for source, want := range map[string]any{
		`body.Local`:                             5,
		`body["Local"]`:                          5,
		`{"Local": 7}.Local`:                     7,
		`body.kind == "Local"`:                   true,
		`let zone = body; zone?.Local`:           5,
		`coalesce(body.missing, "Local")`:        "Local",
		`len(filter([body], .Local == 5)) == 1`:  true,
		`date("2026-03-03").Format("Local") `:    "Local",
		`date("2026-03-03", "2006-01-02").Day()`: 3,
	} {
		program, err := Compile(source, ScopeRecord, nil)
		if err != nil {
			t.Errorf("Compile(%q): %v", source, err)
			continue
		}
		got, err := program.Eval(vars)
		if err != nil {
			t.Errorf("Eval(%q): %v", source, err)
			continue
		}
		if !sameValue(got, want) {
			t.Errorf("Eval(%q) = %#v, want %#v", source, got, want)
		}
	}
}

// A name of a zone that comes from the data is looked at when the expression
// is evaluated: the zone of the server is an error there, and the error does
// not quote the data. A zone with a name works.
func TestProgram_Eval_zoneOfData(t *testing.T) {
	cases := []struct {
		name   string
		source string
		zone   any
		// want is the text of the result; empty means a runtime error.
		want string
	}{
		{"timezone with a named zone", `date(body.at).In(timezone(body.tz)).Format("2006-01-02 15:04 MST")`, "Europe/Berlin", "2026-03-03 01:00 CET"},
		{"timezone with UTC", `date(body.at).In(timezone(body.tz)).Format("2006-01-02 15:04 MST")`, "UTC", "2026-03-03 00:00 UTC"},
		{"timezone with the zone of the server", `timezone(body.tz)`, "Local", ""},
		{"timezone with the file of the zone of the server", `timezone(body.tz)`, "localtime", ""},
		// Constants, but not where the compilation looks for the name.
		{"zone of the server that let names", `let z = "Local"; timezone(z)`, "Local", ""},
		{"zone of the server in a branch", `timezone(body.at != nil ? "Local" : "UTC")`, "Local", ""},
		{"zone of the server in an array", `timezone(["Local"][0])`, "Local", ""},
		{"timezone with a name no zone has", `timezone(body.tz)`, "Nowhere/Town", ""},
		{"timezone with a number", `timezone(body.tz)`, int64(3), ""},
		{"date with a named zone", `date(body.at, "2006-01-02", body.tz).Format("2006-01-02 15:04 Z07:00")`, "Europe/Berlin", "2026-03-03 00:00 +01:00"},
		{"date with the zone of the server", `date(body.at, "2006-01-02", body.tz)`, "Local", ""},
		{"date with the file of the zone of the server", `date(body.at, "2006-01-02", body.tz)`, "localtime", ""},
		{"date with a name no zone has", `date(body.at, "2006-01-02", body.tz)`, "Nowhere/Town", ""},
		{"date with no zone in the record", `date(body.at, "2006-01-02", body.tz)`, nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := Compile(tc.source, ScopeRecord, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			got, err := program.Eval(RecordVars{Body: map[string]any{"at": "2026-03-03", "tz": tc.zone}})
			if tc.want == "" {
				if err == nil {
					t.Fatalf("Eval(%q) = %v, want a runtime error", tc.source, got)
				}
				if zone, ok := tc.zone.(string); ok && strings.Contains(err.Error(), zone) {
					t.Errorf("the error quotes the data: %q", err.Error())
				}
				return
			}
			if err != nil {
				t.Fatalf("Eval(%q): %v", tc.source, err)
			}
			if got != tc.want {
				t.Errorf("Eval(%q) = %v, want %q", tc.source, got, tc.want)
			}
		})
	}
}

// The same expression gives the same result whatever time zone the process
// runs in. The strings below hold what the date of expr-lang reads through
// that zone: an abbreviation and an offset the zone uses too.
func TestProgram_Eval_sameInEveryServerZone(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })

	cases := []struct {
		source string
		want   any
	}{
		{`date("Tue, 03 Mar 2026 09:15:00 MSK").Unix()`, 1772529300},
		{`date("2026-03-20T09:00:00+01:00").AddDate(0, 1, 0).Unix()`, 1776672000},
		{`string(date("2026-03-03T09:15:00+03:00"))`, "2026-03-03 09:15:00 +0300 +0300"},
		{`date("2026-03-03 09:15:00").Unix()`, 1772529300},
		{`date("03.03.2026 09:15", "02.01.2006 15:04").Unix()`, 1772529300},
		{`date("2026-03-03 09:15 MSK", "2006-01-02 15:04 MST").Unix()`, 1772529300},
		{`date("2026-03-03 09:15 +0100", "2006-01-02 15:04 -0700").AddDate(0, 1, 0).Unix()`, 1775204100},
		{`date("2026-03-03 09:15:00", "2006-01-02 15:04:05", "Europe/Berlin").Unix()`, 1772525700},
	}
	for _, zone := range []string{"UTC", "Europe/Moscow", "Europe/Berlin"} {
		location, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatalf("LoadLocation(%q): %v", zone, err)
		}
		time.Local = location
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s/%s", zone, tc.source), func(t *testing.T) {
				program, err := Compile(tc.source, ScopeRecord, nil)
				if err != nil {
					t.Fatalf("Compile(%q): %v", tc.source, err)
				}
				got, err := program.Eval(RecordVars{})
				if err != nil {
					t.Fatalf("Eval(%q): %v", tc.source, err)
				}
				if !sameValue(got, tc.want) {
					t.Errorf("Eval(%q) = %v, want %v", tc.source, got, tc.want)
				}
			})
		}
	}
}

// date reads the forms the date of expr-lang reads, and its errors do not
// quote the value.
func TestDate(t *testing.T) {
	utc := func(year int, month time.Month, day, hour, minute, second int) time.Time {
		return time.Date(year, month, day, hour, minute, second, 0, time.UTC)
	}
	cases := []struct {
		name string
		args []any
		// want is the moment of the result; zero means an error.
		want time.Time
	}{
		{"day", []any{"2026-03-03"}, utc(2026, 3, 3, 0, 0, 0)},
		{"day and time of day", []any{"2026-03-03 09:15:00"}, utc(2026, 3, 3, 9, 15, 0)},
		{"RFC 3339", []any{"2026-03-03T09:15:00+03:00"}, utc(2026, 3, 3, 6, 15, 0)},
		{"RFC 822", []any{"03 Mar 26 09:15 UTC"}, utc(2026, 3, 3, 9, 15, 0)},
		{"RFC 850", []any{"Tuesday, 03-Mar-26 09:15:00 UTC"}, utc(2026, 3, 3, 9, 15, 0)},
		{"RFC 1123", []any{"Tue, 03 Mar 2026 09:15:00 UTC"}, utc(2026, 3, 3, 9, 15, 0)},
		{"layout", []any{"03.03.2026", "02.01.2006"}, utc(2026, 3, 3, 0, 0, 0)},
		{"layout and zone", []any{"03.03.2026", "02.01.2006", "Europe/Berlin"}, utc(2026, 3, 2, 23, 0, 0)},
		{"text", []any{"secret-value"}, time.Time{}},
		{"text that does not fit the layout", []any{"secret-value", "2006-01-02"}, time.Time{}},
		{"number", []any{int64(5)}, time.Time{}},
		{"nil", []any{nil}, time.Time{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := date(tc.args...)
			if tc.want.IsZero() {
				if err == nil {
					t.Fatalf("date = %v, want an error", got)
				}
				if strings.Contains(err.Error(), "secret-value") {
					t.Errorf("the error quotes the value: %q", err.Error())
				}
				return
			}
			if err != nil {
				t.Fatalf("date: %v", err)
			}
			if moment, ok := got.(time.Time); !ok || !moment.Equal(tc.want) {
				t.Errorf("date = %v, want %v", got, tc.want)
			}
		})
	}
}

// The database of time zones is built into every binary that evaluates
// expressions.
func TestPackage_carriesTimeZones(t *testing.T) {
	output, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	if !slices.Contains(strings.Fields(string(output)), "time/tzdata") {
		t.Error("the package does not depend on time/tzdata")
	}
}
