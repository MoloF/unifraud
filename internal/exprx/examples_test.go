package exprx

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// The record and the event below are the ones of the "Examples" section of
// the spec of expressions, and the two tables repeat its tables row by row.

const exampleBody = `{
  "type": "order_created",
  "timestamp": "2026-03-03T09:15:00Z",
  "payload": {
    "userId": 1042,
    "amount": "129.90",
    "currency": "EUR",
    "ip": "203.0.113.7",
    "coupon": null,
    "items": [{"sku": "a1", "qty": 2}, {"sku": "b9", "qty": 1}]
  }
}`

func exampleRecord() event.Record {
	return event.Record{
		Source:    "shop",
		Topic:     "shop.orders",
		Partition: 3,
		Offset:    1207,
		Headers:   map[string]string{"x-event-id": "evt-7f3a"},
		Value:     []byte(exampleBody),
		Time:      time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC),
	}
}

func exampleRecordVars(t *testing.T) RecordVars {
	t.Helper()
	record := exampleRecord()
	body, err := DecodeJSON(record.Value)
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	return VarsOfRecord(record, body, nil)
}

func exampleRuleVars() RuleVars {
	ev := event.Event{
		ID:     "evt-7f3a",
		Time:   time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC),
		Type:   "order.created",
		Entity: event.Entity{Type: "user", ID: "1042"},
		Attrs:  map[string]any{"amount": 129.9, "currency": "EUR"},
		Route:  "order-created",
	}
	return RuleVars{
		EventVars: VarsOfEvent(ev),
		F:         map[string]float64{"orders_1h": 6, "orders_24h": 8, "order_sum_24h": 300},
		Score:     0.42,
	}
}

// How a row of a table of the spec ends.
const (
	gives        = iota // a result
	failsCompile        // a compile error
	failsRuntime        // a runtime error
)

func TestProgram_Eval_recordExamples(t *testing.T) {
	vars := exampleRecordVars(t)
	if vars.Ts != 1772529300 {
		t.Fatalf("ts = %v, want 1772529300", vars.Ts)
	}
	cases := []struct {
		source string
		ends   int
		want   any
	}{
		{`body.type == "order_created"`, gives, true},
		{`body.payload.userId`, gives, 1042},
		{`str(body.payload.userId)`, gives, "1042"},
		{`body.payload.amount > 100`, failsRuntime, nil},
		{`num(body.payload.amount) > 100`, gives, true},
		{`body.payload.coupon ?? "none"`, gives, "none"},
		{`body.payload.promo?.code`, gives, nil},
		{`body.payload.promo.code`, failsRuntime, nil},
		{`coalesce(body.payload.coupon, headers["x-campaign"], "organic")`, gives, "organic"},
		{`headers["x-event-id"]`, gives, "evt-7f3a"},
		{`hash(body.payload.ip)`, gives, "fec52565aa0cf18f"},
		{`unix(body.timestamp)`, gives, 1772529300},
		{`len(body.payload.items)`, gives, 2},
		{`body.payload.items[0].sku`, gives, "a1"},
		{`let n = len(body.payload.items); n > 1 && n < 10`, gives, true},
		{`date(body.timestamp).In(timezone("Europe/Berlin")).Hour()`, gives, 10},
		{`date(body.timestamp).Local().Hour()`, failsCompile, nil},
		{`keys(body.payload)`, failsCompile, nil},
		{`now()`, failsCompile, nil},
	}
	for _, tc := range cases {
		t.Run(tc.source, func(t *testing.T) {
			checkExample(t, tc.source, ScopeRecord, nil, vars, tc.ends, tc.want)
		})
	}
}

func TestProgram_Eval_eventAndRuleExamples(t *testing.T) {
	ruleVars := exampleRuleVars()
	if ruleVars.Hour != 9 || ruleVars.Weekday != 2 {
		t.Fatalf("hour = %d, weekday = %d, want 9 and 2: Tuesday, 09:15 UTC", ruleVars.Hour, ruleVars.Weekday)
	}
	features := []string{"orders_1h", "orders_24h", "order_sum_24h"}
	cases := []struct {
		source string
		// inEvent tells that the row reads neither features nor the score,
		// so it holds in the scope of an event as well.
		inEvent bool
		ends    int
		want    any
	}{
		{`type == "order.created" && e.amount > 100`, true, gives, true},
		{`e.currency in ["EUR", "USD"]`, true, gives, true},
		{`hour >= 9 && hour < 18`, true, gives, true},
		{`weekday in [0, 6]`, true, gives, false},
		{`e.discount > 0`, true, failsRuntime, nil},
		{`(e.discount ?? 0) > 0`, true, gives, false},
		{`div(f.order_sum_24h, f.orders_24h)`, false, gives, 37.5},
		{`div(f.order_sum_24h, 0)`, false, gives, 0},
		{`f.orders_1h >= 5 && score > 0.9`, false, gives, false},
		{`f.orders_7d > 20`, false, failsCompile, nil},
		{`sqrt(16)`, true, gives, 4},
		{`log1p(0)`, true, gives, 0},
	}
	for _, tc := range cases {
		t.Run(tc.source, func(t *testing.T) {
			checkExample(t, tc.source, ScopeRule, features, ruleVars, tc.ends, tc.want)
			if tc.inEvent {
				checkExample(t, tc.source, ScopeEvent, nil, ruleVars.EventVars, tc.ends, tc.want)
			}
		})
	}
}

func checkExample(t *testing.T, source string, scope Scope, features []string, vars any, ends int, want any) {
	t.Helper()
	program, err := Compile(source, scope, features)
	if ends == failsCompile {
		var compileErr *CompileError
		if !errors.As(err, &compileErr) {
			t.Fatalf("Compile(%q) error = %v, want *CompileError", source, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("Compile(%q): %v", source, err)
	}
	got, err := program.Eval(vars)
	if ends == failsRuntime {
		if err == nil {
			t.Fatalf("Eval(%q) = %#v, want a runtime error", source, got)
		}
		if strings.Contains(err.Error(), "\n") {
			t.Errorf("Eval(%q) error takes more than one line: %q", source, err.Error())
		}
		return
	}
	if err != nil {
		t.Fatalf("Eval(%q): %v", source, err)
	}
	if !sameValue(got, want) {
		t.Errorf("Eval(%q) = %#v, want %#v", source, got, want)
	}
}

// sameValue compares a result with an expected value. Numbers are compared by
// value: the tables of the spec do not tell an integer from a float.
func sameValue(got any, want any) bool {
	gotNumber, gotIsNumber := ToFloat(got)
	wantNumber, wantIsNumber := ToFloat(want)
	if gotIsNumber || wantIsNumber {
		return gotIsNumber && wantIsNumber && gotNumber == wantNumber
	}
	return reflect.DeepEqual(got, want)
}

func TestProgram_Eval_largeInteger(t *testing.T) {
	body, err := DecodeJSON([]byte(`{"id": 9007199254740993}`))
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	vars := RecordVars{Body: body}
	cases := []struct {
		source string
		want   any
	}{
		{`body.id`, int64(9007199254740993)},
		{`str(body.id)`, "9007199254740993"},
		{`body.id == 9007199254740993`, true},
		{`body.id == 9007199254740992`, false},
		{`num("9007199254740993") == body.id`, true},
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
				t.Errorf("Eval(%q) = %#v, want %#v", tc.source, got, tc.want)
			}
		})
	}
}

func TestProgram_EvalBool(t *testing.T) {
	vars := exampleRecordVars(t)
	cases := []struct {
		name   string
		source string
		want   bool
		fails  bool
	}{
		{"true", `body.type == "order_created"`, true, false},
		{"false", `body.type == "order_deleted"`, false, false},
		{"nil is false", `body.payload.coupon`, false, false},
		{"missing field is false", `body.payload.promo?.code`, false, false},
		{"number is an error", `body.payload.userId`, false, true},
		{"string is an error", `body.payload.currency`, false, true},
		{"list is an error", `body.payload.items`, false, true},
		{"method that is not called is an error", `coalesce(date("2026-03-03")).IsZero`, false, true},
		{"runtime error stays an error", `body.payload.promo.code == "x"`, false, true},
		{"comparison with nil", `nil == "x"`, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := Compile(tc.source, ScopeRecord, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			got, err := program.EvalBool(vars)
			if tc.fails {
				if err == nil {
					t.Fatalf("EvalBool(%q) = %v, want a runtime error", tc.source, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("EvalBool(%q): %v", tc.source, err)
			}
			if got != tc.want {
				t.Errorf("EvalBool(%q) = %v, want %v", tc.source, got, tc.want)
			}
		})
	}
}

func TestProgram_Eval_missingKeyIsNil(t *testing.T) {
	record := exampleRecordVars(t)
	rule := exampleRuleVars()
	cases := []struct {
		name   string
		source string
		scope  Scope
		vars   any
	}{
		{"field of the body", `body.payload.nope`, ScopeRecord, record},
		{"header", `headers["x-nope"]`, ScopeRecord, record},
		{"item outside foreach", `item`, ScopeRecord, record},
		{"attribute", `e.nope`, ScopeEvent, rule.EventVars},
		{"link", `links.device`, ScopeEvent, rule.EventVars},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := Compile(tc.source, tc.scope, nil)
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			got, err := program.Eval(tc.vars)
			if err != nil {
				t.Fatalf("Eval(%q): %v", tc.source, err)
			}
			if got != nil {
				t.Errorf("Eval(%q) = %#v, want nil", tc.source, got)
			}
		})
	}
}

func TestProgram_Eval_variables(t *testing.T) {
	record := event.Record{
		Topic:   "orders",
		Key:     "user-7",
		Headers: map[string]string{"x-id": "a1"},
		Time:    time.Date(2026, 3, 3, 9, 15, 0, 250_000_000, time.UTC),
	}
	recordVars := VarsOfRecord(record, map[string]any{"n": int64(2)}, "second")
	ev := event.Event{
		Time:   time.Date(2026, 3, 1, 23, 59, 59, 500_000_000, time.FixedZone("east", 3*60*60)),
		Type:   "orders.created",
		Entity: event.Entity{Type: "user", ID: "7"},
		Attrs:  map[string]any{"amount": 5.5},
		Links:  map[string]string{"device": "d-1"},
		Route:  "orders",
	}
	eventVars := VarsOfEvent(ev)
	cases := []struct {
		source string
		scope  Scope
		vars   any
		want   any
	}{
		{`topic`, ScopeRecord, recordVars, "orders"},
		{`key`, ScopeRecord, recordVars, "user-7"},
		{`headers["x-id"]`, ScopeRecord, recordVars, "a1"},
		{`ts`, ScopeRecord, recordVars, 1772529300.25},
		{`item`, ScopeRecord, recordVars, "second"},
		{`body.n`, ScopeRecord, &recordVars, 2},
		{`type`, ScopeEvent, eventVars, "orders.created"},
		{`entity`, ScopeEvent, eventVars, "7"},
		{`entity_type`, ScopeEvent, eventVars, "user"},
		{`e.amount`, ScopeEvent, eventVars, 5.5},
		{`links.device`, ScopeEvent, eventVars, "d-1"},
		{`route`, ScopeEvent, eventVars, "orders"},
		// 23:59:59.5 at +03:00 on Sunday, March 1 is 20:59:59.5 UTC.
		{`t`, ScopeEvent, eventVars, 1772398799.5},
		{`hour`, ScopeEvent, eventVars, 20},
		{`weekday`, ScopeEvent, &eventVars, 0},
		{`f.a + f.b`, ScopeDerived, DerivedVars{F: map[string]float64{"a": 1, "b": 2}}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.source, func(t *testing.T) {
			program, err := Compile(tc.source, tc.scope, []string{"a", "b"})
			if err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
			got, err := program.Eval(tc.vars)
			if err != nil {
				t.Fatalf("Eval(%q): %v", tc.source, err)
			}
			if !sameValue(got, tc.want) {
				t.Errorf("Eval(%q) = %#v, want %#v", tc.source, got, tc.want)
			}
		})
	}
}

func TestProgram_Eval_variablesOfAnotherScope(t *testing.T) {
	program, err := Compile(`e.amount > 1`, ScopeEvent, nil)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	for _, vars := range []any{RecordVars{}, RuleVars{}, DerivedVars{}, nil, map[string]any{"e": 1}} {
		if _, err := program.Eval(vars); err == nil {
			t.Errorf("Eval with %T evaluated, want an error", vars)
		}
	}
}
