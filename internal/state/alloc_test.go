package state

import (
	"context"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// applyAllocs is the limit of allocations of one event applied to a state in
// the cache, for the pipeline of hotFeatures.
const applyAllocs = 25

const hotFeatures = `      - {name: count_1h, agg: count, window: 1h}
      - {name: sum_24h, agg: sum, value: e.amount, window: 24h}
      - {name: stddev_1h, agg: stddev, value: e.amount, window: 1h}
      - {name: shops_24h, agg: distinct, value: e.shop, window: 24h}
      - {name: mix_1h, agg: entropy, value: e.shop, window: 1h}
      - {name: rhythm_1h, agg: interval_cv, on: ["orders.*"], window: 1h}
      - {name: last_amount, agg: last, value: e.amount, when: e.amount > 0}
      - {name: idle, agg: since_last}
      - {name: ratio, expr: "div(f.sum_24h, f.count_1h)"}
`

// hotShard returns a shard with one state whose windows and rings are full,
// and a function that applies one more event to it.
func hotShard(t testing.TB) func() {
	t.Helper()
	cache := NewCache(newPipeline(t, "", hotFeatures), newMemory(t), 1, 10)
	shard := cache.Shard(0)
	shops := []string{"north", "south", "east"}
	var events []event.Event
	for i := range 24 * 60 {
		events = append(events, order(i, time.Duration(i)*time.Minute, map[string]any{"amount": float64(i%7) + 0.5, "shop": shops[i%3]}))
	}
	next := 0
	apply := func() {
		// Past the end the events come again: the ring of repeats has
		// forgotten them, and their times move on by a day.
		ev := &events[next%len(events)]
		if next >= len(events) {
			ev.Time = ev.Time.Add(24 * time.Hour)
		}
		next++
		if got, err := shard.Apply(context.Background(), "u1", ev); err != nil || got.Repeated {
			t.Fatalf("event %d: repeated = %t, err = %v", next, got.Repeated, err)
		}
	}
	for range events {
		apply()
	}
	return apply
}

func TestShardApply_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	apply := hotShard(t)
	if got := testing.AllocsPerRun(1000, apply); got > applyAllocs {
		t.Errorf("an event makes %v allocations, the limit is %v", got, float64(applyAllocs))
	}
}

func BenchmarkShardApply(b *testing.B) {
	apply := hotShard(b)
	b.ReportAllocs()
	for b.Loop() {
		apply()
	}
}
