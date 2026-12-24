package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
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

// BenchmarkLoop runs the whole course of a batch on a storage in memory, from
// the bodies of records to the acknowledgement: maps the records, applies the
// events, decides and writes. An iteration is a batch of engine.max_batch
// records by default; every record gives one event of one of 10000 users.
func BenchmarkLoop(b *testing.B) {
	cfg := loadConfig(b, loadedConfig)
	e := newEngine(b, cfg, newMemory(b, store.Budget{}), nil)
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
