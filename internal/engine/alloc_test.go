package engine

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// The limits of allocations of a decision with the rules of loadedConfig: one
// that only the counters see, and one that is stored with its message.
const (
	quietAllocs  = 12
	storedAllocs = 50
)

// loadedConfig is a pipeline of a usual size: ten features and four rules. The
// first rule fires on orders of 100 and more.
const loadedConfig = `sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - name: orders
    topics: [t]
    event:
      type: orders.created
      entity: {type: user, id: =body.user}
      attrs: {amount: =body.amount, shop: =body.shop, channel: =body.channel}
      links: {device: =body.device}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    on: ["orders.*"]
    when: e.channel != "internal"
    features:
      - {name: orders_10m, agg: count, window: 10m}
      - {name: orders_1h, agg: count, window: 1h}
      - {name: orders_24h, agg: count, window: 24h}
      - {name: amount_1h, agg: sum, value: e.amount, window: 1h}
      - {name: amount_24h, agg: sum, value: e.amount, window: 24h, transform: log1p}
      - {name: amount_max_24h, agg: max, value: e.amount, window: 24h}
      - {name: shops_24h, agg: distinct, value: e.shop, window: 24h}
      - {name: rhythm_1h, agg: interval_cv, window: 1h}
      - {name: idle, agg: since_last}
      - {name: share_1h, expr: "div(f.amount_1h, f.orders_1h)"}
    rules:
      - {name: big-order, when: e.amount >= 100, reason: an order of 100 or more}
      - {name: many-orders, when: f.orders_10m >= 500, action: hold}
      - {name: night, when: hour < 6 && f.amount_1h > 1000000 && e.channel == "web", level: act}
      - {name: many-shops, when: f.shops_24h > 50, score: 0.995}
`

// loadedRecords are records for loadedConfig of many users; every fiftieth
// fires a rule. The offsets and the times are set by the caller.
func loadedRecords(count int) []event.Record {
	records := make([]event.Record, count)
	for i := range records {
		amount := i % 90
		if i%50 == 0 {
			amount = 150
		}
		body := fmt.Sprintf(`{"user": "u-%d", "amount": %d.5, "shop": "shop-%d", "channel": "web", "device": "d-%d"}`, i*7919%10000, amount, i%20, i%3000)
		records[i] = event.Record{Source: "main", Topic: "t", Value: []byte(body)}
	}
	return records
}

func TestScratchDecide_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	e := newEngine(t, loadConfig(t, loadedConfig), newMemory(t, store.Budget{}), nil)
	p := e.setup.pipelines[0]
	buffers, encoder := &scratch{features: make(map[string]float64)}, newMessages()
	vector := make([]float64, len(p.features))
	for _, tt := range []struct {
		name   string
		amount float64
		limit  float64
	}{
		{"counted", 50, quietAllocs},
		{"stored", 150, storedAllocs},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ev := &event.Event{
				ID: "e1", Time: start, Type: "orders.created", Entity: event.Entity{Type: "user", ID: "u1"},
				Attrs: map[string]any{"amount": tt.amount, "shop": "north", "channel": "web"}, Links: map[string]string{"device": "d1"}, Route: "orders",
			}
			got := testing.AllocsPerRun(1000, func() {
				j := job{pipeline: p, event: ev, key: "u1"}
				buffers.decide(&j, vector)
				if stored := j.hasMessage(); stored != (tt.name == "stored") {
					t.Fatalf("the decision has its message: %t", stored)
				}
				if j.hasMessage() {
					if _, _, err := encoder.encode(&j); err != nil {
						t.Fatal(err)
					}
				}
			})
			t.Logf("%v allocations", got)
			if got > tt.limit {
				t.Errorf("a decision takes %v allocations, the limit is %v", got, tt.limit)
			}
		})
	}
}

// loadedModels train the pipeline of loadedConfig with the settings a config has by
// default and return its champion and its registry as they lie in the storage.
func loadedModels(t testing.TB) map[string]string {
	t.Helper()
	cfg := loadConfig(t, loadedConfig)
	memory := newMemory(t, store.Budget{})
	records := newRecordLog("main", "t")
	records.records = loadedRecords(3 * cfg.Engine.MaxBatch)
	for i := range records.records {
		records.records[i].Offset = int64(i)
		records.records[i].Time = start.Add(time.Duration(i) * time.Second)
	}
	r := run(t, newEngine(t, cfg, memory, map[string]*recordLog{"main": records}))
	waitPosition(t, memory, records)
	if last := r.train(); last.Status != model.StatusDone {
		t.Fatalf("the pass ended with %+v", last)
	}
	r.stop()
	found := scan(t, memory, store.KeyPrefix(store.PrefixBundle))
	maps.Copy(found, scan(t, memory, store.KeyPrefix(store.PrefixRegistry)))
	return found
}

// TestScratchDecide_champion has a forest of the usual size score the events. The score
// and the copy of the vector cost no allocation of their own: a decision that only the
// counters see stays within the limit of one without models.
func TestScratchDecide_champion(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	e := newEngine(t, loadConfig(t, loadedConfig), withModels(t, newMemory(t, store.Budget{}), loadedModels(t)), nil)
	p := e.setup.pipelines[0]
	buffers, encoder := &scratch{features: make(map[string]float64)}, newMessages()
	vector := make([]float64, len(p.features))
	for _, tt := range []struct {
		name   string
		amount float64
		limit  float64
	}{
		{"counted", 50, quietAllocs},
		// A message has the champion and five features more, and a text for each.
		{"stored", 150, storedAllocs + 15},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ev := &event.Event{
				ID: "e1", Time: start, Type: "orders.created", Entity: event.Entity{Type: "user", ID: "u1"},
				Attrs: map[string]any{"amount": tt.amount, "shop": "north", "channel": "web"}, Links: map[string]string{"device": "d1"}, Route: "orders",
			}
			got := testing.AllocsPerRun(1000, func() {
				j := job{pipeline: p, event: ev, key: "u1"}
				buffers.score(t.Context(), &j, vector)
				buffers.decide(&j, vector)
				if j.champion() != 0 || j.hasMessage() != (tt.name == "stored") {
					t.Fatalf("the champion is at %d, the decision has its message: %t", j.champion(), j.hasMessage())
				}
				if j.hasMessage() {
					if _, _, err := encoder.encode(&j); err != nil {
						t.Fatal(err)
					}
				}
			})
			t.Logf("%v allocations", got)
			if got > tt.limit {
				t.Errorf("a decision takes %v allocations, the limit is %v", got, tt.limit)
			}
		})
	}
}

// BenchmarkLoop runs the whole course of a batch on a storage in memory, from
// the bodies of records to the acknowledgement: maps the records, applies the
// events, decides and writes. An iteration is a batch of engine.max_batch
// records by default; every record gives one event of one of 10000 users. The
// reservoir takes every decision while it fills, and about one of a hundred when
// it is full. The champion is what the engine trains by default.
func BenchmarkLoop(b *testing.B) {
	champion := loadedModels(b)
	for _, sample := range []struct{ name, section, counts string }{
		{"filling", "{train: {every: 0, reservoir: 1000000000}}", ""},
		{"full", "{train: {every: 0}}", `{"v":1,"schema_hash":%q,"reservoir":50000,"seen":5000000,"labeled":{}}`},
	} {
		for _, scored := range []struct {
			name   string
			models map[string]string
		}{{"rules", nil}, {"champion", champion}} {
			b.Run(sample.name+"/"+scored.name, func(b *testing.B) {
				cfg := loadConfig(b, strings.Replace(loadedConfig, "{train: {every: 0}}", sample.section, 1))
				memory := withModels(b, newMemory(b, store.Budget{}), scored.models)
				if sample.counts != "" {
					hash := described(newEngine(b, cfg, memory, nil)).SchemaHash
					putValues(b, memory, map[string]string{"vn/user-orders": fmt.Sprintf(sample.counts, hash)})
				}
				benchmarkLoop(b, cfg, newEngine(b, cfg, memory, nil))
			})
		}
	}
}

func benchmarkLoop(b *testing.B, cfg *config.Config, e *Engine) {
	records := loadedRecords(5 * cfg.Engine.MaxBatch)
	offset := int64(0)
	batch := func() []event.Record {
		next := make([]event.Record, cfg.Engine.MaxBatch)
		for i := range next {
			next[i] = records[offset%int64(len(records))]
			next[i].Offset = offset
			// 20000 events in a second of event time.
			next[i].Time = start.Add(time.Duration(offset) * 50 * time.Microsecond)
			offset++
		}
		return next
	}
	// Every user has a state before the measurement.
	for range 20 {
		if err := e.process(context.Background(), source.NewBatch("main", nil, batch())); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	events := 0
	for b.Loop() {
		next := batch()
		if err := e.process(context.Background(), source.NewBatch("main", nil, next)); err != nil {
			b.Fatal(err)
		}
		events += len(next)
	}
	b.ReportMetric(float64(events)/b.Elapsed().Seconds(), "events/s")
}
