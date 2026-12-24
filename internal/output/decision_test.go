package output

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

var at = time.Date(2026, 3, 14, 9, 26, 53, 120_000_000, time.UTC)

func full() Decision {
	d := Decision{
		Kind:      KindDecision,
		Pipeline:  "user-orders",
		Entity:    Entity{Type: "user", ID: "u-42"},
		Key:       "u-42",
		Time:      Time{at},
		EventID:   "orders/3/881204",
		EventType: "orders.created",
		Score:     0.9993,
		Level:     event.LevelFlag,
		RawLevel:  event.LevelAct,
		Mode:      event.ModeAdvisory,
		Action:    "review",
		Rules:     []string{"many-orders", "large"},
		Reasons: []Reason{
			{Kind: ReasonRule, Name: "many-orders", Text: "10 < orders & more", Weight: 0.5},
			{Kind: ReasonRule, Name: "large", Text: "large", Weight: 0.5},
		},
		Features:     map[string]float64{"orders_1h": 12, "amount_24h": 1250.5, "ratio": math.NaN(), "idle": math.Inf(1)},
		RulesVersion: 7,
		SchemaHash:   "5f1d7a84db00d2fce00b31a7fc73224f0c9d3b1f6c9f0d0c4fb1e7b1a4b0c9d2",
		CaseID:       "c-000184",
		Route:        "orders-created",
	}
	d.ID = DecisionID(&d)
	return d
}

// smallest has only what every decision has.
func smallest() Decision {
	d := Decision{
		Kind:       KindDecision,
		Pipeline:   "user-orders",
		Entity:     Entity{Type: "user", ID: "u-42"},
		Key:        "u-42",
		Time:       Time{at},
		Level:      event.LevelNone,
		RawLevel:   event.LevelNone,
		Mode:       event.ModeShadow,
		SchemaHash: strings.Repeat("0", 64),
	}
	d.ID = DecisionID(&d)
	return d
}

// The message is compared with a file byte by byte: the order of the fields,
// the names, the empty lists that stay and the empty strings that do not.
func TestDecision_golden(t *testing.T) {
	for file, d := range map[string]Decision{"decision.json": full(), "decision_none.json": smallest()} {
		want, err := os.ReadFile("testdata/" + file)
		if err != nil {
			t.Fatal(err)
		}
		got, err := d.Append([]byte("before "))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "before "+string(want) {
			t.Errorf("%s: the message is\n%s\nwant\n%s", file, got, want)
		}
		// The form does not depend on the route.
		d.Route = "other"
		if again, err := d.Append(nil); err != nil || string(again) != string(want) {
			t.Errorf("%s: the message with another route is\n%s, error %v", file, again, err)
		}
	}
}

// TestDecision_idWithoutEvent has the decision on an entity that is silent: no
// event and no route gave it, so the spec has an empty source for its ID.
func TestDecision_idWithoutEvent(t *testing.T) {
	d := smallest()
	// The first 16 bytes of SHA-256 of "decision", "user-orders", "u-42" and an
	// empty string through the byte 0.
	if got, want := DecisionID(&d), "019cebab87c0-8187fda98503d404ff3a12515a6cee96"; got != want {
		t.Errorf("ID = %s, want %s", got, want)
	}
}

func TestDecision_id(t *testing.T) {
	// The vector of the spec.
	vector := Decision{Pipeline: "payments", Key: "a-10482", Time: Time{at}, Route: "withdrawal-requested", EventID: "payments.withdrawal/3/881204"}
	if want := "019cebab87c0-71542ad64863b1a070bac175e844134d"; DecisionID(&vector) != want {
		t.Errorf("ID = %s, want %s", DecisionID(&vector), want)
	}

	base := full()
	seen := map[string]string{DecisionID(&base): "the first one"}
	for name, change := range map[string]func(d *Decision){
		"pipeline": func(d *Decision) { d.Pipeline = "other" },
		"key":      func(d *Decision) { d.Key = "other" },
		"route":    func(d *Decision) { d.Route = "other" },
		"event":    func(d *Decision) { d.EventID = "other" },
		"time":     func(d *Decision) { d.Time.Time = d.Time.Add(time.Millisecond) },
	} {
		d := full()
		change(&d)
		id := DecisionID(&d)
		if len(id) != 45 {
			t.Errorf("the ID %q has %d characters, want 45", id, len(id))
		}
		if other, taken := seen[id]; taken {
			t.Errorf("a decision with another %s has the ID of %s", name, other)
		}
		seen[id] = name
	}
	// What the decision says does not change its ID.
	d := full()
	d.Score, d.Level, d.Mode, d.Rules, d.RulesVersion = 0, event.LevelNone, event.ModeShadow, nil, 0
	if DecisionID(&d) != DecisionID(&base) {
		t.Error("the ID depends on more than the time, the pipeline, the key, the route and the event")
	}
}

func TestDecision_idOrder(t *testing.T) {
	before := ""
	for _, moment := range []time.Time{time.Unix(0, 0), time.UnixMilli(1), at, at.Add(time.Millisecond), time.Date(5138, 1, 1, 0, 0, 0, 0, time.UTC)} {
		d := full()
		d.Time.Time = moment
		id := DecisionID(&d)
		if id <= before {
			t.Errorf("the ID %s of %v does not stand after %s", id, moment, before)
		}
		before = id
	}
	// Before 1970 the time is zeros, and the event still tells the IDs apart.
	d := full()
	d.Time.Time = time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC)
	other := d
	other.EventID = "other"
	if !strings.HasPrefix(DecisionID(&d), "000000000000-") || DecisionID(&d) == DecisionID(&other) {
		t.Errorf("the IDs of a time before 1970 are %s and %s", DecisionID(&d), DecisionID(&other))
	}
}

// Any time an event may have goes to JSON and back.
func TestTime_anyYear(t *testing.T) {
	first, last := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC)
	for _, moment := range []time.Time{first, {}, at, last} {
		if err := event.CheckYear(moment); err != nil {
			t.Fatalf("%v is no time of an event: %v", moment, err)
		}
		d := smallest()
		d.Time.Time = moment
		line, err := d.Append(nil)
		if err != nil {
			t.Fatalf("the decision of %v: %v", moment, err)
		}
		var back Decision
		if err := json.Unmarshal(line, &back); err != nil || !back.Time.Equal(moment) {
			t.Errorf("the time %v comes back as %v, error %v", moment, back.Time, err)
		}
	}
	zone := Time{at.In(time.FixedZone("", 3*3600))}
	if text, err := zone.MarshalJSON(); err != nil || string(text) != `"2026-03-14T09:26:53.120Z"` {
		t.Errorf("a time of another zone is %s, error %v", text, err)
	}
}
