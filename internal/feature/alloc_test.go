package feature

import (
	"fmt"
	"testing"
	"time"
)

// readAllocs is the limit of allocations of a read of the vector of
// hotFeatures. derivedAllocs is what the derived feature hotDerived adds: the
// evaluation of expr-lang and the numbers it boxes.
const (
	readAllocs    = 0
	derivedAllocs = 6
)

const hotFeatures = `      - {name: count_1h, agg: count, window: 1h}
      - {name: sum_24h, agg: sum, value: e.amount, window: 24h}
      - {name: stddev_1h, agg: stddev, value: e.amount, window: 1h}
      - {name: shops_24h, agg: distinct, value: e.amount, window: 24h}
      - {name: mix_1h, agg: entropy, value: e.amount, window: 1h}
      - {name: rhythm_1h, agg: interval_cv, window: 1h}
      - {name: last_amount, agg: last, value: e.amount}
      - {name: idle, agg: since_last}
`

const hotDerived = "      - {name: ratio, expr: \"div(f.sum_24h, f.count_1h)\"}\n"

// warm fills every bucket of the windows.
func warm(t testing.TB, features string) *counter {
	c := newCounter(t, features)
	for i := range 24 * 60 {
		c.apply(at(time.Duration(i)*time.Minute, amount(int64(i%7))))
	}
	return c
}

func TestRunRead_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	for _, tc := range []struct {
		name     string
		features string
		limit    float64
	}{
		{"with a state", hotFeatures, readAllocs},
		{"and a derived one", hotFeatures + hotDerived, readAllocs + derivedAllocs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := warm(t, tc.features)
			got := testing.AllocsPerRun(1000, func() { c.run.Read(c.states, c.last) })
			if got > tc.limit {
				t.Errorf("a read of the vector makes %v allocations, the limit is %v", got, tc.limit)
			}
		})
	}
}

func BenchmarkRunRead(b *testing.B) {
	for i, features := range []string{hotFeatures, hotFeatures + hotDerived} {
		b.Run(fmt.Sprintf("derived=%d", i), func(b *testing.B) {
			c := warm(b, features)
			b.ReportAllocs()
			for b.Loop() {
				c.run.Read(c.states, c.last)
			}
		})
	}
}
