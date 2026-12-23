package feature

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

const propertySeed = 20261222

// foldedFeatures are the aggregations that add up from buckets.
const foldedFeatures = `      - {name: count, agg: count, window: 1h}
      - {name: sum, agg: sum, value: e.amount, window: 1h}
      - {name: avg, agg: avg, value: e.amount, window: 1h}
      - {name: min, agg: min, value: e.amount, window: 1h}
      - {name: max, agg: max, value: e.amount, window: 1h}
      - {name: stddev, agg: stddev, value: e.amount, window: 1h}
      - {name: distinct, agg: distinct, value: e.amount, window: 1h}
      - {name: entropy, agg: entropy, value: e.amount, window: 1h}
`

func randomEvents(random *rand.Rand, count int, within time.Duration) []event.Event {
	events := make([]event.Event, 0, count)
	for range count {
		ev := at(time.Duration(random.Int64N(int64(within))), amount(random.Int64N(100)-50))
		ev.Type = []string{"orders.created", "orders.paid"}[random.IntN(2)]
		events = append(events, ev)
	}
	return events
}

// The same events applied twice give the same vector after each of them,
// late events and gaps longer than a window among them.
func TestRun_replay(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 1))
	for round := range 20 {
		events := randomEvents(random, 200, 5*time.Hour)
		first, second := newCounter(t, everyFeature("")), newCounter(t, everyFeature(""))
		for i, ev := range events {
			// The vectors are compared by their bits.
			if a, b := first.apply(ev), second.apply(ev); !slices.Equal(a, b) {
				t.Fatalf("round %d, event %d: %v and %v", round, i, a, b)
			}
		}
	}
}

// The order in which the events of one window come does not change what adds
// up from the buckets.
func TestRun_orderInsideWindow(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 2))
	for round := range 50 {
		// The window of an hour has 12 buckets; 55 minutes after the border
		// of an hour all of them still cover it.
		events := randomEvents(random, 1+random.IntN(150), 55*time.Minute)
		c := newCounter(t, foldedFeatures)
		for _, ev := range events {
			c.apply(ev)
		}
		want := slices.Clone(c.run.Read(c.states, c.last))
		for range 5 {
			random.Shuffle(len(events), func(i, j int) { events[i], events[j] = events[j], events[i] })
			c := newCounter(t, foldedFeatures)
			for _, ev := range events {
				c.apply(ev)
				for i, counts := range c.run.Counts() {
					if counts != (Counts{}) {
						t.Fatalf("round %d: counters of feature %d = %+v, want none", round, i, counts)
					}
				}
			}
			if got := c.run.Read(c.states, c.last); !slices.Equal(got, want) {
				t.Fatalf("round %d: another order gives %v, want %v", round, got, want)
			}
		}
	}
}
