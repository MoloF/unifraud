package engine

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/store"
)

// oneConfig is a config of one route and one pipeline. The rules and the
// policy are the lines of the test.
func oneConfig(rules, policy string) string {
	if rules != "" {
		rules = "    rules:\n" + rules
	}
	return `sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - name: orders
    topics: [t]
    event:
      id: =body.id
      time: =body.at
      type: orders.created
      entity: {type: user, id: =body.user}
      attrs: {amount: =body.amount}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    features:
      - {name: orders_1h, agg: count, window: 1h}
` + rules + `    policy: ` + policy + "\n"
}

// orderBody is a record for the route of oneConfig, an hour after the previous
// one, so that the feature is 1 on each.
func orderBody(number int, amount string) string {
	return fmt.Sprintf(`{"id": "o%d", "at": "2026-03-14T%02d:26:53.120Z", "user": "u1", "amount": %s}`, number, number, amount)
}

// lowPolicy has thresholds a test tells apart by eye.
const lowPolicy = `{mode: active, flag_at: 0.99, act_at: 0.999, action: review}`

func TestDecide(t *testing.T) {
	reason := func(name, text string, weight float64) output.Reason {
		return output.Reason{Kind: "rule", Name: name, Text: text, Weight: weight}
	}
	tests := []struct {
		name  string
		rules string
		want  output.Decision
		// failed are the rules whose errors are counted.
		failed []string
	}{
		{
			name: "no rules",
			want: output.Decision{Score: 0, RawLevel: "none", Level: "none"},
		},
		{
			name:  "no rule fires",
			rules: "      - {name: a, when: e.amount > 100}\n",
			want:  output.Decision{Score: 0, RawLevel: "none", Level: "none"},
		},
		{
			name:  "a rule of flag without a score",
			rules: "      - {name: a, when: e.amount > 5}\n",
			want: output.Decision{
				Score: 0.99, RawLevel: "flag", Level: "flag", Action: "review",
				Rules: []string{"a"}, Reasons: []output.Reason{reason("a", "a", 1)},
			},
		},
		{
			name:  "a rule of act without a score",
			rules: "      - {name: a, when: e.amount > 5, level: act, reason: a big order}\n",
			want: output.Decision{
				Score: 1, RawLevel: "act", Level: "act", Action: "review",
				Rules: []string{"a"}, Reasons: []output.Reason{reason("a", "a big order", 1)},
			},
		},
		{
			name: "the greatest score holds",
			rules: "      - {name: a, when: e.amount > 5, score: 0.2}\n" +
				"      - {name: b, when: e.amount > 5, score: 0.7}\n" +
				"      - {name: c, when: e.amount > 5, score: 0.1}\n",
			want: output.Decision{
				Score: 0.7, RawLevel: "flag", Level: "flag", Action: "review",
				Rules:   []string{"a", "b", "c"},
				Reasons: []output.Reason{reason("a", "a", 1./3), reason("b", "b", 1./3), reason("c", "c", 1./3)},
			},
		},
		{
			name:  "a score of a rule of flag passes act_at",
			rules: "      - {name: a, when: e.amount > 5, score: 0.999}\n",
			want: output.Decision{
				Score: 0.999, RawLevel: "act", Level: "act", Action: "review",
				Rules: []string{"a"}, Reasons: []output.Reason{reason("a", "a", 1)},
			},
		},
		{
			name: "the action of the highest level",
			rules: "      - {name: a, when: e.amount > 5, action: first}\n" +
				"      - {name: b, when: e.amount > 5, level: act, action: second}\n" +
				"      - {name: c, when: e.amount > 5, level: act, action: third}\n",
			want: output.Decision{
				Score: 1, RawLevel: "act", Level: "act", Action: "second",
				Rules:   []string{"a", "b", "c"},
				Reasons: []output.Reason{reason("a", "a", 1./3), reason("b", "b", 1./3), reason("c", "c", 1./3)},
			},
		},
		{
			name: "the highest level names no action",
			rules: "      - {name: a, when: e.amount > 5, level: act}\n" +
				"      - {name: b, when: e.amount > 5, action: second}\n",
			want: output.Decision{
				Score: 1, RawLevel: "act", Level: "act", Action: "second",
				Rules:   []string{"a", "b"},
				Reasons: []output.Reason{reason("a", "a", 0.5), reason("b", "b", 0.5)},
			},
		},
		{
			name: "a condition does not evaluate",
			rules: "      - {name: a, when: e.amount.deep > 5}\n" +
				"      - {name: b, when: f.orders_1h == 1}\n" +
				"      - {name: c, when: e.none}\n",
			want: output.Decision{
				Score: 0.99, RawLevel: "flag", Level: "flag", Action: "review",
				Rules: []string{"b"}, Reasons: []output.Reason{reason("b", "b", 1)},
			},
			failed: []string{"a"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memory := newMemory(t, store.Budget{})
			e := newEngine(t, loadConfig(t, oneConfig(tt.rules, lowPolicy)), memory, nil)
			p := e.setup.pipelines[0]
			log := newRecordLog("main", "t", orderBody(9, "10"))
			mapped := e.setup.routes.Map(log.records[0])
			// The decision is wanted, so that it is there on every level.
			j := &job{pipeline: p, event: mapped.Items[0].Event, key: "u1", wanted: true}
			if err := j.run(context.Background(), &scratch{features: make(map[string]float64)}); err != nil {
				t.Fatalf("run: %v", err)
			}
			id, message, err := newMessages().encode(j)
			if err != nil {
				t.Fatalf("encode the decision: %v", err)
			}
			var got output.Decision
			if err := store.DecodeJSON(message, &got); err != nil {
				t.Fatalf("decode the decision: %v", err)
			}
			want := tt.want
			want.Kind, want.Pipeline, want.Key, want.Mode = "decision", "user-orders", "u1", "active"
			want.Entity = output.Entity{Type: "user", ID: "u1"}
			want.Time, want.EventID, want.EventType = output.Time{Time: start}, "o9", "orders.created"
			want.Features = map[string]float64{"orders_1h": 1}
			want.SchemaHash, want.Models = p.schemaHash, []output.Model{}
			// The route is in the ID and not in the message.
			want.Route = "orders"
			want.ID, want.Route = output.DecisionID(&want), ""
			if id != want.ID {
				t.Errorf("the message lies under the ID %s, want %s", id, want.ID)
			}
			if want.Rules == nil {
				want.Rules, want.Reasons = []string{}, []output.Reason{}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("decision\n%+v, want\n%+v", got, want)
			}
			sum := 0.0
			for _, r := range got.Reasons {
				sum += r.Weight
			}
			if len(got.Reasons) > 0 && math.Abs(sum-1) > 1e-9 {
				t.Errorf("the weights give %v, want 1", sum)
			}
			if !reflect.DeepEqual(j.failedRules, tt.failed) {
				t.Errorf("failed rules %q, want %q", j.failedRules, tt.failed)
			}
		})
	}
}

// TestDecide_written looks at what stays of decisions in the storage and in the
// counters: one that says nothing is only counted, in the hour of its event.
func TestDecide_written(t *testing.T) {
	memory := newMemory(t, store.Budget{})
	rules := "      - {name: big, when: e.amount > 5}\n" +
		"      - {name: broken, when: e.amount.deep > 5}\n"
	e := newEngine(t, loadConfig(t, oneConfig(rules, lowPolicy)), memory, nil)
	log := newRecordLog("main", "t", orderBody(9, "1"), orderBody(10, "10"), orderBody(10, "10"))
	if err := feedAll(e, memory, log, 1); err != nil {
		t.Fatal(err)
	}
	stored := scan(t, memory, store.KeyPrefix(store.PrefixDecision))
	if len(stored) != 1 {
		t.Fatalf("%d decisions are stored, want the one that flags: %v", len(stored), stored)
	}
	for key, value := range stored {
		id := strings.TrimPrefix(key, "d/user-orders/")
		d, found, err := ReadDecision(context.Background(), memory, "user-orders", id)
		if err != nil || !found || d.EventID != "o10" || d.ID != id {
			t.Errorf("decision %+v, found %t, error %v", d, found, err)
		}
		if strings.Contains(value, `"v":`) {
			t.Errorf("the message has a version: %s", value)
		}
		index := scan(t, memory, store.KeyPrefix(store.PrefixDecisionIndex))
		if want := map[string]string{"de/user-orders/u1/" + id: ""}; !reflect.DeepEqual(index, want) {
			t.Errorf("index %v, want %v", index, want)
		}
	}
	hours := scan(t, memory, store.KeyPrefix(store.PrefixHours))
	want := map[string]string{
		"n/user-orders/2026031409": `{"v":1,"events":1,"none":1,"flag":0,"act":0,"raw_flag":0,"raw_act":0}`,
		"n/user-orders/2026031410": `{"v":1,"events":1,"none":0,"flag":1,"act":0,"raw_flag":1,"raw_act":0}`,
	}
	if !reflect.DeepEqual(hours, want) {
		t.Errorf("hours %v, want %v", hours, want)
	}
	counts := e.Counts().Pipelines["user-orders"]
	if want := map[string]uint64{"big": 0, "broken": 2}; !reflect.DeepEqual(counts.RuleErrors, want) {
		t.Errorf("errors of rules %v, want %v", counts.RuleErrors, want)
	}
	if want := map[event.Level]uint64{"none": 1, "flag": 1, "act": 0}; !reflect.DeepEqual(counts.Decisions, want) || counts.Duplicates != 1 {
		t.Errorf("decisions %v, %d duplicates; want %v and 1", counts.Decisions, counts.Duplicates, want)
	}
}

// TestEngine_twoRoutesOneRecord has two routes that take the ID and the time of
// the event from the record: one record gives two events of an entity with one
// ID, and each gets a decision of its own.
func TestEngine_twoRoutesOneRecord(t *testing.T) {
	memory := newMemory(t, store.Budget{})
	e := newEngine(t, loadConfig(t, `sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - {name: orders, topics: [t], event: {type: orders.created, entity: {type: user, id: =body.user}}}
  - {name: visits, topics: [t], event: {type: users.seen, entity: {type: user, id: =body.user}}}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    rules:
      - {name: always, when: "true"}
`), memory, nil)
	if err := feedAll(e, memory, newRecordLog("main", "t", `{"user": "u1"}`), 10); err != nil {
		t.Fatal(err)
	}
	types := make(map[string]string)
	for key := range scan(t, memory, store.KeyPrefix(store.PrefixDecision)) {
		d, found, err := ReadDecision(context.Background(), memory, "user-orders", strings.TrimPrefix(key, "d/user-orders/"))
		if err != nil || !found || d.Level != event.LevelFlag || d.EventID != "t/0/0" {
			t.Errorf("decision %+v, found %t, error %v", d, found, err)
		}
		types[d.EventType] = d.ID
	}
	if len(types) != 2 || types["orders.created"] == types["users.seen"] {
		t.Errorf("IDs of decisions by the type of the event: %v, want two different", types)
	}
}

func TestReadDecision_brokenValue(t *testing.T) {
	good := `{"id":"1","kind":"decision","pipeline":"p","entity":{"type":"user","id":"u1"},"key":"u1","time":"2026-03-14T09:26:53.120Z","score":1,"level":"flag","raw_level":"flag","mode":"active","rules":["a"],"reasons":[],"models":[],"features":{},"rules_version":0,"schema_hash":"h"}`
	tests := []struct {
		name, value, want string
	}{
		{"unknown field", strings.Replace(good, `"kind"`, `"sort"`, 1), "unknown field"},
		{"unknown field of the entity", strings.Replace(good, `"type":"user"`, `"type":"user","age":7`, 1), "unknown field"},
		{"name in another case", strings.Replace(good, `"key"`, `"Key"`, 1), "unknown field"},
		{"name of the entity in another case", strings.Replace(good, `"type":"user"`, `"Type":"user"`, 1), "unknown field"},
		{"null", strings.Replace(good, `["a"]`, `null`, 1), "null"},
		{"null of a feature", strings.Replace(good, `"features":{}`, `"features":{"a":null}`, 1), "null"},
		{"cut off", good[:len(good)-1], "cut off"},
		{"empty", "", "not an object"},
		{"something after it", good + "{}", "something after"},
		{"wrong type", strings.Replace(good, `"score":1`, `"score":"u1"`, 1), "wrong type"},
		{"wrong time", strings.Replace(good, "2026-03-14T09", "u1", 1), "wrong type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memory := newMemory(t, store.Budget{})
			writes := store.NewBatch()
			writes.Put(decisionKey("p", "1"), []byte(tt.value))
			if err := memory.Apply(context.Background(), writes); err != nil {
				t.Fatal(err)
			}
			_, found, err := ReadDecision(context.Background(), memory, "p", "1")
			if err == nil || !strings.Contains(err.Error(), "d/p/1") || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "u1") {
				t.Errorf("found %t, error %v; want one with the key and %q and without the value", found, err, tt.want)
			}
		})
	}
	if _, found, err := ReadDecision(context.Background(), newMemory(t, store.Budget{}), "p", "1"); found || err != nil {
		t.Errorf("a decision that is not there: found %t, error %v", found, err)
	}
}
