package feature

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// taken is an event a feature took, with what the model needs of it.
type taken struct {
	at     time.Time
	number float64
	text   string
}

// model counts an aggregation from the list of all the events, the way the
// spec words it. It shares no code with the features: no buckets are kept, and
// every value is counted anew.
type model struct {
	agg string
	// width and count are of the window in seconds; count is 0 for a window
	// of all time and for an aggregation without a window.
	width, count int64
	events       []taken
}

func (m *model) bucketOf(moment time.Time) int64 {
	return int64(math.Floor(float64(moment.Unix()) / float64(m.width)))
}

func (m *model) covers(moment, now time.Time) bool {
	return m.count == 0 || m.bucketOf(moment) > m.bucketOf(now)-m.count
}

// value returns the value at the moment now, or the default. took tells that
// the last of the events is the event of this moment.
func (m *model) value(now time.Time, took bool, defaultValue float64) float64 {
	switch m.agg {
	case "value":
		if took {
			return m.events[len(m.events)-1].number
		}
		return defaultValue
	case "since_last":
		before := m.events
		if took {
			before = before[:len(before)-1]
		}
		if len(before) == 0 {
			return defaultValue
		}
		latest := before[0].at
		for _, ev := range before {
			if ev.at.After(latest) {
				latest = ev.at
			}
		}
		return now.Sub(latest).Seconds()
	case "age", "last":
		if len(m.events) == 0 {
			return defaultValue
		}
		first, last := m.events[0], m.events[0]
		for _, ev := range m.events {
			if ev.at.Before(first.at) {
				first = ev
			}
			if !ev.at.Before(last.at) {
				last = ev
			}
		}
		if m.agg == "age" {
			return now.Sub(first.at).Seconds()
		}
		return last.number
	}

	// What is folded: the numbers of the events of the window, or the
	// intervals that ended in it.
	var numbers []float64
	categories := make(map[string]float64)
	var previous time.Time
	for i, ev := range m.events {
		number, counts := ev.number, true
		if strings.HasPrefix(m.agg, "interval_") {
			counts = i > 0 && !ev.at.Before(previous)
			number = ev.at.Sub(previous).Seconds()
			if i == 0 || counts {
				previous = ev.at
			}
		}
		if counts && m.covers(ev.at, now) {
			numbers = append(numbers, number)
			categories[ev.text]++
		}
	}
	n := float64(len(numbers))
	if n == 0 || m.agg == "interval_cv" && n < 2 {
		return defaultValue
	}
	sum, squares, lowest, highest := 0.0, 0.0, numbers[0], numbers[0]
	for _, number := range numbers {
		sum += number
		squares += number * number
		lowest, highest = math.Min(lowest, number), math.Max(highest, number)
	}
	deviation := math.Sqrt(math.Max(0, squares/n-sum/n*(sum/n)))
	switch m.agg {
	case "count":
		return n
	case "sum":
		return sum
	case "avg", "interval_mean":
		return sum / n
	case "min":
		return lowest
	case "max":
		return highest
	case "stddev":
		return deviation
	case "interval_cv":
		if sum == 0 {
			return 0
		}
		return deviation / (sum / n)
	case "distinct":
		return float64(len(categories))
	case "entropy":
		bits := 0.0
		for _, count := range categories {
			bits -= count / n * math.Log2(count/n)
		}
		return bits
	}
	panic("the model does not know " + m.agg)
}

// Every aggregation in several windows gives what the plain count over the
// list of the events gives: with late events, gaps longer than the windows,
// events of other types and values that do not fit.
func TestRun_againstModel(t *testing.T) {
	const seed = 20261223
	t.Logf("seed %d", seed)
	windows := []struct {
		keys         string
		width, count int64
	}{
		{"window: 10m", 30, 20},
		{"window: 1h", 300, 12},
		{"window: 6h, buckets: 4", 5400, 4},
		{"window: all", 0, 0},
	}
	const defaultValue = -7.0
	var lines strings.Builder
	var models []*model
	add := func(agg, keys string, width, count int64) {
		fmt.Fprintf(&lines, "      - {name: f%d, agg: %s, on: [orders.paid], default: %v%s}\n", len(models), agg, defaultValue, keys)
		models = append(models, &model{agg: agg, width: width, count: count})
	}
	for _, feature := range every {
		value := ""
		if strings.Contains(feature.keys, "value:") {
			value = ", value: e.amount"
		}
		if !strings.Contains(feature.keys, "window:") {
			add(feature.agg, value, 0, 0)
			continue
		}
		for _, window := range windows {
			add(feature.agg, value+", "+window.keys, window.width, window.count)
		}
	}
	set, err := Compile(loadPipeline(t, withFeatures(lines.String())))
	if err != nil {
		t.Fatal(err)
	}

	random := rand.New(rand.NewPCG(seed, 1))
	for round := range 10 {
		c := &counter{t: t, set: set, run: set.NewRun(), states: make([]State, len(set.States()))}
		for _, m := range models {
			m.events = nil
		}
		// Whole seconds and whole amounts: both sides count them exactly.
		clock := time.Duration(0)
		for step := range 250 {
			clock += time.Duration(random.IntN(300)) * time.Second
			if random.IntN(40) == 0 {
				clock += time.Duration(random.IntN(9)) * time.Hour
			}
			back := time.Duration(0)
			if random.IntN(3) == 0 {
				back = time.Duration(random.IntN(9000)) * time.Second
			}
			amountOf := int64(random.IntN(9) - 4)
			ev := typed(at(clock-back, amount(amountOf)), []string{"orders.paid", "orders.paid", "orders.created"}[random.IntN(3)])
			fits := random.IntN(10) > 0
			if !fits {
				ev.Attrs = nil
			}
			got := c.apply(ev)

			took := make([]bool, len(models))
			for i, m := range models {
				want := Counts{}
				needsValue := set.features[i].value != nil
				switch {
				case ev.Type != "orders.paid":
				case m.width > 0 && !m.covers(ev.Time, c.last):
					want.Late = 1
				case needsValue && !fits:
					want.Skipped = 1
				default:
					took[i] = true
					m.events = append(m.events, taken{at: ev.Time, number: float64(amountOf), text: fmt.Sprint(amountOf)})
				}
				if counts := c.run.Counts()[i]; counts != want {
					t.Fatalf("round %d, event %d, %s in %d x %d s: counters = %+v, want %+v", round, step, m.agg, m.count, m.width, counts, want)
				}
				if value := m.value(c.last, took[i], defaultValue); !closeTo(got[i], value) {
					t.Fatalf("round %d, event %d, %s in %d x %d s = %v, want %v", round, step, m.agg, m.count, m.width, got[i], value)
				}
			}
			// The same key read later, without an event.
			later := c.last.Add(time.Duration(random.IntN(8000)) * time.Second)
			got = c.run.Read(c.states, later)
			for i, m := range models {
				if value := m.value(later, false, defaultValue); !closeTo(got[i], value) {
					t.Fatalf("round %d, read after event %d, %s in %d x %d s = %v, want %v", round, step, m.agg, m.count, m.width, got[i], value)
				}
			}
		}
	}
}

// The event of a call is not kept after it: a feature reads its own moment,
// and a value that did not fit does not leave the one before it.
func TestRun_currentEventIsNotKept(t *testing.T) {
	c := newCounter(t, "      - {name: now, agg: value, value: e.amount, default: 9}\n")
	steps := []struct {
		ev   event.Event
		want float64
	}{
		{at(0, amount(3.0)), 3},
		{at(time.Second, nil), 9},
		{at(2*time.Second, amount(4.0)), 4},
	}
	for i, step := range steps {
		if got := c.apply(step.ev)[0]; got != step.want {
			t.Errorf("after event %d the value is %v, want %v", i, got, step.want)
		}
	}
	if got := c.run.Read(c.states, c.last)[0]; got != 9 {
		t.Errorf("a read without an event gives %v, want the default 9", got)
	}
}
