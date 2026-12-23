package feature

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

func closeTo(got, want float64) bool {
	return math.Abs(got-want) <= 1e-9*max(1, math.Abs(want))
}

// typed gives an event another type.
func typed(ev event.Event, name string) event.Event {
	ev.Type = name
	return ev
}

// Every aggregation on a sequence of events: the value after each of them.
func TestRun_aggregations(t *testing.T) {
	amounts := []event.Event{at(0, amount(int64(2))), at(10*time.Minute, amount(int64(4))), at(20*time.Minute, amount(9.0))}
	shops := []event.Event{at(0, amount("a")), at(time.Minute, amount("b")), at(20*time.Minute, amount("a")), at(21*time.Minute, amount("a"))}
	uneven := []event.Event{at(0, nil), at(10*time.Second, nil), at(40*time.Second, nil)}
	cases := []struct {
		name    string
		feature string
		events  []event.Event
		want    []float64
	}{
		{"count", "agg: count, window: 1h", amounts, []float64{1, 2, 3}},
		{"sum", "agg: sum, value: e.amount, window: 1h", amounts, []float64{2, 6, 15}},
		{"avg", "agg: avg, value: e.amount, window: 1h", amounts, []float64{2, 3, 5}},
		{"min", "agg: min, value: 0 - e.amount, window: 1h", amounts, []float64{-2, -4, -9}},
		{"min of growing values", "agg: min, value: e.amount, window: 1h", amounts, []float64{2, 2, 2}},
		{"max", "agg: max, value: e.amount, window: 1h", amounts, []float64{2, 4, 9}},
		{"max of values below zero", "agg: max, value: 0 - e.amount, window: 1h", amounts, []float64{-2, -2, -2}},
		{"stddev", "agg: stddev, value: e.amount, window: 1h", amounts, []float64{0, 1, math.Sqrt(101.0/3 - 25)}},
		{"distinct", "agg: distinct, value: e.amount, window: 1h", shops, []float64{1, 2, 2, 2}},
		{"entropy", "agg: entropy, value: e.amount, window: 1h", shops, []float64{0, 1, -(2.0/3*math.Log2(2.0/3) + 1.0/3*math.Log2(1.0/3)), 2 - 0.75*math.Log2(3)}},
		{"interval_mean", "agg: interval_mean, window: 1h", uneven, []float64{0, 10, 20}},
		{"interval_cv", "agg: interval_cv, window: 1h", uneven, []float64{1, 1, 0.5}},
		{"interval_cv of one moment", "agg: interval_cv, window: 1h", []event.Event{at(0, nil), at(0, nil), at(0, nil)}, []float64{1, 1, 0}},
		{"last", "agg: last, value: e.amount", amounts, []float64{2, 4, 9}},
		{"last of one moment", "agg: last, value: e.amount", []event.Event{at(0, amount(5.0)), at(0, amount(3.0))}, []float64{5, 3}},
		{"last out of order", "agg: last, value: e.amount", []event.Event{at(time.Hour, amount(5.0)), at(0, amount(3.0))}, []float64{5, 5}},
		{"value", "agg: value, value: e.amount", amounts, []float64{2, 4, 9}},
		{"since_last", "agg: since_last", []event.Event{at(0, nil), at(1500*time.Millisecond, nil), at(time.Minute, nil)}, []float64{0, 1.5, 58.5}},
		{"since_last out of order", "agg: since_last", []event.Event{at(time.Minute, nil), at(0, nil), at(2*time.Minute, nil)}, []float64{0, 0, 60}},
		{"age", "agg: age", []event.Event{at(time.Minute, nil), at(2*time.Minute, nil), at(0, nil)}, []float64{0, 60, 120}},
		{"window of all time", "agg: count, window: all", []event.Event{at(0, nil), at(10000*time.Hour, nil), at(0, nil)}, []float64{1, 2, 3}},
		{"negative intervals of a transform", "agg: sum, value: 0 - e.amount, window: 1h, transform: log1p", amounts[:1], []float64{-math.Log(3)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newCounter(t, "      - {name: tested, "+tc.feature+"}\n")
			for i, ev := range tc.events {
				if got := c.apply(ev)[0]; !closeTo(got, tc.want[i]) {
					t.Errorf("after event %d the value is %v, want %v", i, got, tc.want[i])
				}
			}
			if counts := c.run.Counts()[0]; counts != (Counts{}) {
				t.Errorf("counters = %+v, want none", counts)
			}
		})
	}
}

// every is one feature of each aggregation.
var every = []struct{ agg, keys string }{
	{"count", "window: 1h"},
	{"sum", "value: e.amount, window: 1h"},
	{"avg", "value: e.amount, window: 1h"},
	{"min", "value: e.amount, window: 1h"},
	{"max", "value: e.amount, window: 1h"},
	{"stddev", "value: e.amount, window: 1h"},
	{"distinct", "value: e.amount, window: 1h"},
	{"entropy", "value: e.amount, window: 1h"},
	{"interval_mean", "window: 1h"},
	{"interval_cv", "window: 1h"},
	{"last", "value: e.amount"},
	{"value", "value: e.amount"},
	{"since_last", ""},
	{"age", ""},
}

// everyFeature writes the features of every, each with more keys.
func everyFeature(more string) string {
	var lines strings.Builder
	for _, feature := range every {
		keys := []string{"name: f_" + feature.agg, "agg: " + feature.agg}
		for _, key := range []string{feature.keys, more} {
			if key != "" {
				keys = append(keys, key)
			}
		}
		fmt.Fprintf(&lines, "      - {%s}\n", strings.Join(keys, ", "))
	}
	return lines.String()
}

func TestRun_noData(t *testing.T) {
	defaults := newCounter(t, everyFeature("on: [orders.paid], transform: log1p"))
	given := newCounter(t, everyFeature("on: [orders.paid], transform: log1p, default: 7"))
	for i, feature := range every {
		want := 0.0
		if feature.agg == "interval_cv" {
			want = 1
		}
		if got := defaults.apply(at(0, amount(1.0)))[i]; got != want {
			t.Errorf("%s without data = %v, want %v", feature.agg, got, want)
		}
		// The transform would give 2.08.
		if got := given.apply(at(0, amount(1.0)))[i]; got != 7 {
			t.Errorf("%s without data and with default 7 = %v, want 7", feature.agg, got)
		}
	}
}

// A window that has gone past the events of its feature gives the default
// again, whether an event of another type or a read moves the time.
func TestRun_windowDecays(t *testing.T) {
	c := newCounter(t, "      - {name: created_1h, agg: count, on: [orders.created], window: 1h, default: -1}\n"+
		"      - {name: idle, agg: since_last, on: [orders.created]}\n")
	c.apply(at(0, nil))
	c.apply(at(30*time.Minute, nil))
	steps := []struct {
		after time.Duration
		count float64
	}{
		{59 * time.Minute, 2},
		{time.Hour, 1},
		{89 * time.Minute, 1},
		{90 * time.Minute, -1},
	}
	for _, step := range steps {
		// A read does not change the states, so it goes before the event.
		if got := c.run.Read(c.states, start.Add(step.after)); got[0] != step.count || got[1] != (step.after-30*time.Minute).Seconds() {
			t.Errorf("read after %s = %v, want %v and %v", step.after, got, step.count, (step.after - 30*time.Minute).Seconds())
		}
		if got := c.apply(typed(at(step.after, nil), "orders.paid")); got[0] != step.count {
			t.Errorf("event after %s: count = %v, want %v", step.after, got[0], step.count)
		}
	}
	if left := c.states[0].Buckets; len(left) != 0 {
		t.Errorf("%d buckets are left behind the window, want none: %+v", len(left), left)
	}
}

func TestRun_lateEvent(t *testing.T) {
	c := newCounter(t, `      - {name: count_10m, agg: count, window: 10m}
      - {name: count_24h, agg: count, window: 24h}
      - {name: rhythm_10m, agg: interval_mean, window: 10m}
      - {name: idle, agg: since_last}
`)
	c.apply(at(2*time.Hour, nil))
	before := c.states[2].Time
	got := c.apply(at(time.Hour, nil))
	if want := []float64{1, 2, 0, 0}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("vector = %v, want %v", got, want)
	}
	for i, want := range []int{1, 0, 1, 0} {
		if late := c.run.Counts()[i].Late; late != want {
			t.Errorf("late events of feature %d = %d, want %d", i, late, want)
		}
	}
	if !c.states[2].Time.Equal(before) {
		t.Errorf("the late event moved the remembered time from %s to %s", before, c.states[2].Time)
	}

	// Out of order, but in the window: the event goes to its own bucket.
	got = c.apply(at(2*time.Hour-5*time.Minute, nil))
	if got[0] != 2 || got[1] != 3 {
		t.Errorf("counts after an event in the window = %v, %v; want 2, 3", got[0], got[1])
	}
	if buckets := c.states[0].Buckets; len(buckets) != 2 || buckets[1].Index-buckets[0].Index != 10 {
		t.Errorf("buckets = %+v, want two with 10 widths between them", buckets)
	}

	// The border: the window of 20 buckets of 30 s covers 9.5 minutes back
	// from the start of the current one.
	c = newCounter(t, "      - {name: count_10m, agg: count, window: 10m}\n")
	c.apply(at(2*time.Hour, nil))
	if got := c.apply(at(2*time.Hour-570*time.Second, nil)); got[0] != 2 {
		t.Errorf("the oldest bucket of the window: count = %v, want 2", got[0])
	}
	if got := c.apply(at(2*time.Hour-571*time.Second, nil)); got[0] != 2 || c.run.Counts()[0].Late != 1 {
		t.Errorf("the bucket before it: count = %v, late = %d; want 2, 1", got[0], c.run.Counts()[0].Late)
	}
}

// A late event may still be newer than the last event the feature took: it
// leaves no trace there either.
func TestRun_lateEventAfterTheLastSelected(t *testing.T) {
	c := newCounter(t, "      - {name: rhythm, agg: interval_mean, on: [orders.paid], window: 10m}\n"+
		"      - {name: paid, agg: count, on: [orders.paid], window: 10m}\n")
	c.apply(typed(at(0, nil), "orders.paid"))
	c.apply(at(2*time.Hour, nil))
	c.apply(typed(at(time.Hour, nil), "orders.paid"))
	if counts := c.run.Counts(); counts[0].Late != 1 || counts[1].Late != 1 {
		t.Errorf("counters = %+v, want one late event in both", counts)
	}
	for i, state := range c.states {
		if len(state.Buckets) != 0 {
			t.Errorf("the late event left buckets in feature %d: %+v", i, state.Buckets)
		}
	}
	if got := c.apply(typed(at(2*time.Hour+time.Minute, nil), "orders.paid")); got[0] != 7260 || got[1] != 1 {
		t.Errorf("vector = %v, want an interval of 7260 from the first event and a count of 1", got)
	}
}

func TestRun_selection(t *testing.T) {
	cases := []struct {
		name     string
		keys     string
		ev       event.Event
		selected bool
		errors   int
	}{
		{"no on", "", at(0, nil), true, 0},
		{"exact type", "on: [orders.created]", at(0, nil), true, 0},
		{"another type", "on: [orders.paid]", at(0, nil), false, 0},
		{"one of the patterns", `on: [orders.paid, "orders.*"]`, at(0, nil), true, 0},
		{"when is true", "when: e.amount > 1", at(0, amount(2.0)), true, 0},
		{"when is false", "when: e.amount > 1", at(0, amount(1.0)), false, 0},
		{"when is nil", "when: e.paid", at(0, nil), false, 0},
		{"when is not a boolean", "when: e.amount", at(0, amount(1.0)), false, 1},
		{"when fails", "when: e.amount > 1", at(0, amount("x")), false, 1},
		{"when fails on another type", "on: [orders.paid], when: e.amount > 1", at(0, amount("x")), false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			keys := "name: orders, agg: count, window: 1h"
			if tc.keys != "" {
				keys += ", " + tc.keys
			}
			c := newCounter(t, "      - {"+keys+"}\n")
			if got := c.apply(tc.ev)[0] == 1; got != tc.selected {
				t.Errorf("selected = %t, want %t", got, tc.selected)
			}
			if got := c.run.Counts()[0]; got != (Counts{ConditionErrors: tc.errors}) {
				t.Errorf("counters = %+v, want %d errors of the condition", got, tc.errors)
			}
		})
	}
}

func TestMatchType(t *testing.T) {
	cases := []struct {
		pattern, text string
		want          bool
	}{
		{"orders.created", "orders.created", true},
		{"orders.created", "orders.create", false},
		{"orders", "orders.created", false},
		{"orders.*", "orders.", true},
		{"orders.*", "orders", false},
		{"*", "", true},
		{"", "", true},
		{"", "a", false},
		{"*.created", "orders.created", true},
		{"*.created", "orders.created.late", false},
		{"o*s.*d", "orders.created", true},
		{"a*b*c", "a1b2b3c", true},
		{"a*b*c", "a1c2b", false},
		{"**", "a", true},
		{"a*ab", "aab", true},
		{"orders.c?eated", "orders.created", false},
	}
	for _, tc := range cases {
		if got := matchType(tc.pattern, tc.text); got != tc.want {
			t.Errorf("matchType(%q, %q) = %t, want %t", tc.pattern, tc.text, got, tc.want)
		}
	}
}

// A value that does not fit is skipped by its own feature and counted; the
// others take the event.
func TestRun_valueThatDoesNotFit(t *testing.T) {
	c := newCounter(t, everyFeature(""))
	cases := []struct {
		name  string
		attrs map[string]any
		// numeric and scalar tell whether the value fits the numeric
		// aggregations and the sets.
		numeric, scalar bool
	}{
		{"number", amount(int64(3)), true, true},
		{"string", amount("3"), false, true},
		{"boolean", amount(true), false, true},
		{"nil", amount(nil), false, false},
		{"missing", nil, false, false},
		{"list", amount([]any{1.0}), false, false},
		{"object", amount(map[string]any{}), false, false},
		{"not a number", amount(math.NaN()), false, false},
		{"infinity", amount(math.Inf(1)), false, false},
	}
	for i, tc := range cases {
		c.apply(at(time.Duration(i)*time.Second, tc.attrs))
		for j, feature := range every {
			fits := tc.numeric
			switch {
			case !strings.Contains(feature.keys, "value:"):
				fits = true
			case feature.agg == "distinct" || feature.agg == "entropy":
				fits = tc.scalar
			}
			want := Counts{Skipped: 1}
			if fits {
				want = Counts{}
			}
			if got := c.run.Counts()[j]; got != want {
				t.Errorf("%s in %s: counters = %+v, want %+v", tc.name, feature.agg, got, want)
			}
		}
	}
	got := c.run.Read(c.states, c.last)
	// count took every event, sum the one number, distinct 3, "3" and true:
	// 3 and "3" have one string form.
	if got[0] != float64(len(cases)) || got[1] != 3 || got[6] != 2 {
		t.Errorf("count, sum, distinct = %v, %v, %v; want %d, 3, 2", got[0], got[1], got[6], len(cases))
	}

	failing := newCounter(t, "      - {name: broken, agg: sum, value: e.amount * 2, window: 1h}\n")
	if got := failing.apply(at(0, amount("x"))); got[0] != 0 || failing.run.Counts()[0].Skipped != 1 {
		t.Errorf("value that fails: %v, %+v; want 0 and one skip", got, failing.run.Counts()[0])
	}
}

func TestRun_fullSet(t *testing.T) {
	c := newCounter(t, "      - {name: shops, agg: distinct, value: e.amount, window: 1h}\n"+
		"      - {name: mix, agg: entropy, value: e.amount, window: 1h}\n")
	overflow := func() int { return c.run.Counts()[0].Overflows + c.run.Counts()[1].Overflows }
	for i := range MaxValues {
		if got := c.apply(at(0, amount(int64(i))))[0]; got != float64(i+1) || overflow() != 0 {
			t.Fatalf("after %d values distinct = %v, overflows = %d", i+1, got, overflow())
		}
	}
	got := c.apply(at(0, amount("new")))
	if got[0] != MaxValues || !closeTo(got[1], math.Log2(MaxValues)) || overflow() != 2 {
		t.Errorf("value 129: %v, overflows = %d; want 128, 7 and 2", got, overflow())
	}
	// A value of the set is still counted: one of the 128 now has a share of
	// 2 of 129.
	got = c.apply(at(0, amount(int64(5))))
	want := -(2.0/129*math.Log2(2.0/129) + 127.0/129*math.Log2(1.0/129))
	if got[0] != MaxValues || !closeTo(got[1], want) || overflow() != 0 {
		t.Errorf("a value of the set: %v, overflows = %d; want 128, %v and 0", got, overflow(), want)
	}
	// Another bucket has a set of its own.
	if got = c.apply(at(10*time.Minute, amount("new"))); got[0] != MaxValues+1 || overflow() != 0 {
		t.Errorf("the next bucket: distinct = %v, overflows = %d; want 129, 0", got[0], overflow())
	}
}

func TestRun_derived(t *testing.T) {
	c := newCounter(t, `      - {name: sum_1h, agg: sum, value: e.amount, window: 1h, transform: log1p}
      - {name: missing, agg: count, on: [orders.paid], window: 1h, default: 4}
      - {name: both, expr: "f.sum_1h + f.missing"}
      - {name: logged, expr: "f.missing", transform: log1p}
      - {name: text, expr: '"x"', default: 5, transform: log1p}
      - {name: fails, expr: "[1, 2][int(f.missing)]", default: 6}
      - {name: root, expr: "sqrt(0 - f.missing)", default: 9}
      - {name: infinite, expr: "f.missing / 0"}
      - {name: below, expr: "f.root + f.infinite + 1"}
`)
	got := c.apply(at(0, amount(3.0)))
	want := []float64{math.Log(4), 4, math.Log(4) + 4, math.Log(5), 5, 6, 0, 0, 1}
	for i := range want {
		if !closeTo(got[i], want[i]) {
			t.Errorf("feature %s = %v, want %v", c.set.Schema().Features[i].Name, got[i], want[i])
		}
	}
	for i, counts := range c.run.Counts() {
		replaced := 0
		if i == 6 || i == 7 {
			replaced = 1
		}
		if counts != (Counts{Replaced: replaced}) {
			t.Errorf("counters of feature %s = %+v, want %d replaced", c.set.Schema().Features[i].Name, counts, replaced)
		}
	}
}

func TestRun_sumOverflows(t *testing.T) {
	c := newCounter(t, "      - {name: total, agg: sum, value: e.amount, window: 1h}\n      - {name: next, expr: f.total + 1}\n")
	c.apply(at(0, amount(math.MaxFloat64)))
	if got := c.apply(at(0, amount(math.MaxFloat64))); got[0] != 0 || got[1] != 1 || c.run.Counts()[0].Replaced != 1 {
		t.Errorf("vector = %v, counters = %+v; want 0, 1 and one replaced", got, c.run.Counts()[0])
	}
}

func TestCompile_error(t *testing.T) {
	good := loadPipeline(t, withFeatures("      - {name: total, agg: sum, value: e.amount, window: 1h}\n"))
	for name, spoil := range map[string]func(){
		"unknown aggregation": func() { good.Features[0].Agg = "median" },
		"broken value":        func() { good.Features[0].Value = "e.amount +" },
		"broken when":         func() { good.Features[0].When = "e.amount +" },
		"no window":           func() { good.Features[0].Window.Length = 0 },
		"derived reads itself": func() {
			good.Features[0].Agg, good.Features[0].Expr = "", "f.total"
		},
	} {
		saved := good.Features[0]
		spoil()
		if _, err := Compile(good); err == nil || !strings.Contains(err.Error(), "total") {
			t.Errorf("%s: err = %v, want one that names the feature", name, err)
		}
		good.Features[0] = saved
	}
}

// The clock of the server must not reach the features and the states: a
// replay of the history would give other numbers.
func TestSources_noClock(t *testing.T) {
	seen := 0
	for _, directory := range []string{".", "../state"} {
		files, err := filepath.Glob(filepath.Join(directory, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			text, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			seen++
			for _, clock := range []string{"time.Now", "time.Since", "time.Until"} {
				if strings.Contains(string(text), clock) {
					t.Errorf("%s uses %s", file, clock)
				}
			}
		}
	}
	if seen < 8 {
		t.Errorf("the search saw %d files, the two packages have more", seen)
	}
}
