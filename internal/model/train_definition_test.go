package model

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
)

// The tests here count what a pass writes into a manifest anew, from the rows and the
// weights and by the definitions alone. They share no code with the pass, so a mistake
// of it does not hide in the expected number.

// sampleRow is a row as a test has made it.
type sampleRow struct {
	at    int64
	x     []float64
	is    class
	score float64
}

// treesValue are the weights of a bundle of either algorithm.
type treesValue struct {
	Sample int     `json:"sample"`
	Base   float64 `json:"base"`
	Trees  []struct {
		Feature     []int     `json:"feature"`
		Threshold   []float64 `json:"threshold"`
		Left, Right []int
		Size        []float64 `json:"size"`
		Value       []float64 `json:"value"`
	} `json:"trees"`
}

func (v *treesValue) raw(algo string, x []float64) float64 {
	pathOf := func(n float64) float64 {
		switch {
		case n <= 1:
			return 0
		case n == 2:
			return 1
		}
		return 2*(math.Log(n-1)+0.5772156649) - 2*(n-1)/n
	}
	total := 0.0
	for _, tree := range v.Trees {
		node, depth := 0, 0.0
		for ; tree.Feature[node] != -1; depth++ {
			if x[tree.Feature[node]] < tree.Threshold[node] {
				node = tree.Left[node]
			} else {
				node = tree.Right[node]
			}
		}
		if algo == config.AlgoIForest {
			total += depth + pathOf(tree.Size[node])
		} else {
			total += tree.Value[node]
		}
	}
	if algo == config.AlgoIForest {
		return math.Pow(2, -total/float64(len(v.Trees))/pathOf(float64(v.Sample)))
	}
	return 1 / (1 + math.Exp(-v.Base-total))
}

// orderStatistic is a quantile between two neighbours of a sorted list.
func orderStatistic(sorted []float64, q float64) float64 {
	place := q * float64(len(sorted)-1)
	low, high := sorted[int(math.Floor(place))], sorted[int(math.Ceil(place))]
	return low + (place-math.Floor(place))*(high-low)
}

func near(got, want float64) bool {
	return math.Abs(got-want) <= 1e-9*max(1, math.Abs(want))
}

func TestPass_byDefinition(t *testing.T) {
	const holdout, k = 0.23, 17
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		t.Run(algo, func(t *testing.T) {
			p := usual(t)
			p.Model.Algo = algo
			p.Model.Train.Holdout, p.Model.Train.TopK, p.Model.GBDT.Trees = holdout, k, 40
			b := newBench(t, p)
			random := newRandom(5)
			var rows []sampleRow
			// The numbers of the decisions and their times go in different orders, and many
			// decisions are of one moment.
			for i, d := range shuffled(1200) {
				d.Time = start.Add(time.Duration(d.Time.Sub(start)/time.Second/3) * time.Second)
				d.Key = fmt.Sprintf("u-%d", i)
				b.decide(d)
				rows = append(rows, sampleRow{at: d.Time.UnixMilli(), x: d.Vector})
			}
			for i := range 160 {
				value, key := i%2, fmt.Sprintf("marked-%03d", i)
				x := []float64{float64(random.IntN(20) + value*8), random.ExpFloat64() * 40 * float64(1+3*value)}
				at := start.Add(time.Duration(random.IntN(400_000)) * time.Millisecond)
				// The snapshot was made with the opposite of what the label says now.
				b.snapshot(key, at, 1-value, x, hashA)
				b.truth(key, value)
				rows = append(rows, sampleRow{at: at.UnixMilli(), x: x, is: []class{negative, positive}[value]})
			}
			last := b.train()
			b.checkTrained(last, StatusDone, "")
			m := b.manifestOf(last.Version)
			var file struct {
				Model treesValue `json:"model"`
			}
			if err := json.Unmarshal([]byte(dump(t, b.store, bundleKey(p.Name, last.Version))[string(bundleKey(p.Name, last.Version))]), &file); err != nil {
				t.Fatal(err)
			}

			// A row is held out when fewer than the share of the rows are newer than it or of
			// its moment: a moment is not parted.
			var training, held []sampleRow
			for _, row := range rows {
				row.score = file.Model.raw(algo, row.x)
				notOlder := 0
				for _, other := range rows {
					if other.at >= row.at {
						notOlder++
					}
				}
				if notOlder <= int(math.Round(holdout*float64(len(rows)))) {
					held = append(held, row)
				} else {
					training = append(training, row)
				}
			}
			if len(held) < 200 || len(held) > 313 {
				t.Fatalf("%d rows of %d are held out; the test means about a fifth", len(held), len(rows))
			}

			calibrated := func(raw float64) float64 { return min(max(raw, 0), 1) }
			var usualRows []sampleRow
			for _, row := range training {
				if row.is == background {
					usualRows = append(usualRows, row)
				}
			}
			if algo == config.AlgoIForest {
				var scores []float64
				for _, row := range usualRows {
					scores = append(scores, row.score)
				}
				slices.Sort(scores)
				q := m.Calibration.Quantiles
				for i := range q {
					if want := orderStatistic(scores, float64(i)/float64(len(q)-1)); !near(q[i], want) {
						t.Fatalf("the quantile %d of the scores is %v, want %v", i, q[i], want)
					}
				}
				calibrated = func(raw float64) float64 {
					below := -1
					for below+1 < len(q) && q[below+1] <= raw {
						below++
					}
					switch below {
					case -1:
						return 0
					case len(q) - 1:
						return 1
					}
					return (float64(below) + (raw-q[below])/(q[below+1]-q[below])) / float64(len(q)-1)
				}
			}
			for i, name := range p.Features {
				var values []float64
				for _, row := range usualRows {
					values = append(values, row.x[i])
				}
				slices.Sort(values)
				stats := m.FeatureStats[name]
				for _, level := range []struct {
					q   float64
					got *float64
				}{{0.01, stats.P01}, {0.25, stats.P25}, {0.5, stats.P50}, {0.75, stats.P75}, {0.99, stats.P99}} {
					if want := orderStatistic(values, level.q); level.got == nil || !near(*level.got, want) {
						t.Errorf("the quantile %v of %s is %v, want %v", level.q, name, level.got, want)
					}
				}
			}

			// The metrics over all pairs and all thresholds. The order of the rows does not
			// matter here: no two rows with different labels have the same score.
			var pairs, won, flagged, positives float64
			for i := range held {
				held[i].score = calibrated(held[i].score)
				if held[i].score >= 0.99 {
					flagged++
				}
				if held[i].is == positive {
					positives++
				}
			}
			for _, a := range held {
				for _, other := range held {
					if a.is != positive || other.is == positive {
						continue
					}
					pairs++
					if a.score > other.score {
						won++
					} else if a.score == other.score {
						won += 0.5
					}
				}
			}
			area := 0.0
			for _, a := range held {
				if a.is != positive {
					continue
				}
				// Every positive row brings 1/positives of the recall at the threshold of its
				// own score.
				passed, hits := 0.0, 0.0
				for _, other := range held {
					if other.score >= a.score {
						passed++
						if other.is == positive {
							hits++
						}
					}
				}
				area += hits / passed / positives
			}
			slices.SortStableFunc(held, func(a, b sampleRow) int { return cmp.Compare(b.score, a.score) })
			top := 0.0
			for _, row := range held[:k] {
				if row.is == positive {
					top++
				}
			}
			got := m.Metrics
			if got.HoldoutRows != len(held) || float64(got.HoldoutPositives) != positives || got.K != k {
				t.Fatalf("the metrics are %+v, want %d rows held out with %v positive ones", got, len(held), positives)
			}
			for _, tt := range []struct {
				name string
				got  *float64
				want float64
			}{
				{"roc_auc", got.ROCAUC, won / pairs}, {"pr_auc", got.PRAUC, area}, {"precision_at_k", got.PrecisionAtK, top / k},
				{"flag_rate", got.FlagRate, flagged / float64(len(held))},
			} {
				if tt.got == nil || !near(*tt.got, tt.want) {
					t.Errorf("%s is %v, want %v", tt.name, tt.got, tt.want)
				}
			}
		})
	}
}

// TestPass_oddSamples has samples and settings at the edges: every pass ends with a status,
// and a version comes only of a sample that parts by time and tells its rows apart.
func TestPass_oddSamples(t *testing.T) {
	everySecond := func(i int) time.Time { return start.Add(time.Duration(i) * time.Second) }
	for _, tt := range []struct {
		name     string
		algo     string
		features int
		change   func(m *config.Model)
		at       func(i int) time.Time
		value    func(i int) float64
		status   string
		reason   string
	}{
		{"no features", config.AlgoIForest, 0, nil, everySecond, nil, StatusSkipped, "no features"},
		{"one feature", config.AlgoIForest, 1, nil, everySecond, nil, StatusDone, ""},
		{"one feature, gbdt", config.AlgoGBDT, 1, nil, everySecond, nil, StatusDone, ""},
		{"one moment", config.AlgoIForest, 2, nil, func(int) time.Time { return start }, nil, StatusSkipped, "do not part by time"},
		{"two moments", config.AlgoIForest, 2, nil, func(i int) time.Time { return start.Add(time.Duration(i/900) * time.Second) }, nil, StatusDone, ""},
		{"the last moment is too big", config.AlgoIForest, 2, nil, func(i int) time.Time { return start.Add(time.Duration(i/500) * time.Second) }, nil, StatusSkipped, "do not part by time"},
		{"before 1970", config.AlgoIForest, 2, nil, func(i int) time.Time { return time.Unix(-1000+int64(i), 0) }, nil, StatusDone, ""},
		{"almost nothing held out", config.AlgoIForest, 2, func(m *config.Model) { m.Train.Holdout = 1e-9 }, everySecond, nil, StatusSkipped, "do not part by time"},
		{"almost everything held out", config.AlgoIForest, 2, func(m *config.Model) { m.Train.Holdout = 0.98 }, everySecond, nil, StatusDone, ""},
		// Any forest parts two rows by one cut, and they get the same score.
		{"two rows left", config.AlgoIForest, 2, func(m *config.Model) { m.Train.Holdout = 0.998 }, everySecond, nil, StatusSkipped, "the same score"},
		{"one row is another", config.AlgoIForest, 1, nil, everySecond, func(i int) float64 { return float64(1 / (i + 1)) }, StatusDone, ""},
		{"ends of the range of numbers", config.AlgoIForest, 1, nil, everySecond, func(i int) float64 { return []float64{math.MaxFloat64, -math.MaxFloat64, 0}[i%3] }, StatusDone, ""},
		{"ends of the range of numbers, gbdt", config.AlgoGBDT, 1, nil, everySecond, func(i int) float64 { return []float64{math.MaxFloat64, -math.MaxFloat64, 0}[i%3] }, StatusDone, ""},
		{"no lambda", config.AlgoGBDT, 2, func(m *config.Model) { m.GBDT.Lambda, m.GBDT.MinLeaf = 0, 1 }, everySecond, nil, StatusDone, ""},
		// The logarithm of the odds is not a finite number then.
		{"the least weight", config.AlgoGBDT, 2, func(m *config.Model) { m.GBDT.MaxPosWeight = math.SmallestNonzeroFloat64 }, everySecond, nil, StatusFailed, "encode the weights"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := usual(t)
			p.Model.Algo, p.Features = tt.algo, p.Features[:tt.features]
			if tt.change != nil {
				tt.change(&p.Model)
			}
			b := newBench(t, p)
			vector := func(i int) []float64 {
				x := []float64{float64(i * 37 % 100), float64(i * 13 % 50)}[:tt.features]
				if tt.value != nil {
					x[0] = tt.value(i)
				}
				return x
			}
			decisions := stream(1000)
			for i := range decisions {
				decisions[i].Time, decisions[i].Vector = tt.at(i), vector(i)
			}
			b.decide(decisions...)
			if tt.algo == config.AlgoGBDT {
				b.labeled(100, 1, func(i int) time.Time { return tt.at(i * 10) }, func(i int) []float64 { return vector(i * 3) })
			}
			last := b.train()
			b.checkTrained(last, tt.status, tt.reason)
			if tt.status != StatusDone {
				b.checkMembers()
				return
			}
			b.checkMembers(last.Version + ":champion")
			for i := range 100 {
				if scored := b.models.Set().Members[0].Score(t.Context(), vector(i)); scored.Failure != "" || !(scored.Calibrated >= 0 && scored.Calibrated <= 1) {
					t.Fatalf("the vector %v gives %+v", vector(i), scored)
				}
			}
			for name, stats := range b.manifestOf(last.Version).FeatureStats {
				if !(*stats.P01 <= *stats.P50 && *stats.P50 <= *stats.P99) {
					t.Errorf("the usual range of %s is %v, %v, %v", name, *stats.P01, *stats.P50, *stats.P99)
				}
			}
		})
	}
}

// TestSplitByTime_anyTimes compares the border with its definition on lists of few moments:
// no moment is parted, no more than the share is held out, and one moment more would be
// over the share.
func TestSplitByTime_anyTimes(t *testing.T) {
	random := newRandom(21)
	for range 5000 {
		rows := make([]example, random.IntN(30))
		moments := 1 + random.IntN(12)
		for i := range rows {
			rows[i].at = int64(random.IntN(moments))
		}
		slices.SortFunc(rows, func(a, b example) int { return cmp.Compare(a.at, b.at) })
		share := random.Float64()
		most := int(math.Round(share * float64(len(rows))))
		older, heldOut := splitByTime(rows, share)
		var text strings.Builder
		for _, row := range rows {
			fmt.Fprintf(&text, "%d ", row.at)
		}
		switch {
		case len(older)+len(heldOut) != len(rows) || len(heldOut) > most:
			t.Fatalf("%v of %s: %d and %d rows, want %d held out at most", share, &text, len(older), len(heldOut), most)
		case len(older) > 0 && len(heldOut) > 0 && older[len(older)-1].at >= heldOut[0].at:
			t.Fatalf("%v of %s: the moment %d is parted", share, &text, heldOut[0].at)
		}
		if len(older) == 0 {
			continue
		}
		same := 0
		for _, row := range older {
			if row.at == older[len(older)-1].at {
				same++
			}
		}
		if len(heldOut)+same <= most {
			t.Fatalf("%v of %s: %d rows are held out, and %d more would go in", share, &text, len(heldOut), same)
		}
	}
}
