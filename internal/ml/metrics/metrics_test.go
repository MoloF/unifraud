package metrics

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

const tolerance = 1e-12

// same tells two numbers apart up to rounding; NaN stands for "not defined"
// and is equal to itself.
func same(got, want float64) bool {
	if math.IsNaN(want) {
		return math.IsNaN(got)
	}
	return math.Abs(got-want) <= tolerance
}

func TestRanking(t *testing.T) {
	nan := math.NaN()
	const yes, no = true, false
	for _, tt := range []struct {
		name     string
		scores   []float64
		positive []bool
		pr, roc  float64
	}{
		{"perfect", []float64{0.9, 0.8, 0.2, 0.1}, []bool{yes, yes, no, no}, 1, 1},
		{"reversed", []float64{0.1, 0.2, 0.8, 0.9}, []bool{yes, yes, no, no}, 0.5*1/3 + 0.5*2/4, 0},
		{"mixed", []float64{0.9, 0.8, 0.7, 0.6}, []bool{yes, no, yes, no}, 0.5*1 + 0.5*2/3, 0.75},
		{"one tie of all", []float64{0.5, 0.5, 0.5, 0.5}, []bool{no, yes, no, no}, 0.25, 0.5},
		{"tie of a positive and a negative", []float64{0.9, 0.5, 0.5, 0.1}, []bool{yes, no, yes, no}, 0.5*1 + 0.5*2/3, (2 + 1.5) / 4},
		{"no positives", []float64{0.3, 0.1}, []bool{no, no}, nan, nan},
		{"no negatives", []float64{0.3, 0.1}, []bool{yes, yes}, 1, nan},
		{"no rows", nil, nil, nan, nan},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := PRAUC(tt.scores, tt.positive); !same(got, tt.pr) {
				t.Errorf("PR-AUC is %v, want %v", got, tt.pr)
			}
			if got := ROCAUC(tt.scores, tt.positive); !same(got, tt.roc) {
				t.Errorf("ROC-AUC is %v, want %v", got, tt.roc)
			}
		})
	}
}

// The ranks give the same number as the definition over all pairs of rows.
func TestROCAUC_pairs(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 0))
	scores, positive := make([]float64, 300), make([]bool, 300)
	for i := range scores {
		// Few distinct scores make many ties.
		scores[i] = float64(rng.IntN(20))
		positive[i] = rng.IntN(4) == 0
	}
	won, pairs := 0.0, 0.0
	for i := range scores {
		for j := range scores {
			if !positive[i] || positive[j] {
				continue
			}
			pairs++
			switch {
			case scores[i] > scores[j]:
				won++
			case scores[i] == scores[j]:
				won += 0.5
			}
		}
	}
	if got := ROCAUC(scores, positive); !same(got, won/pairs) {
		t.Errorf("ROC-AUC is %v, the pairs give %v", got, won/pairs)
	}
}

func TestPrecisionAtK(t *testing.T) {
	scores := []float64{0.1, 0.9, 0.5, 0.5, 0.8}
	positive := []bool{true, true, true, false, false}
	for _, tt := range []struct {
		name string
		k    int
		want float64
	}{
		{"one", 1, 1},
		{"two", 2, 0.5},
		{"the earlier row of a tie", 3, 2.0 / 3},
		{"the whole tie", 4, 0.5},
		{"all rows", 5, 0.6},
		{"more than there are", 100, 0.6},
		{"none", 0, math.NaN()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := PrecisionAtK(scores, positive, tt.k); !same(got, tt.want) {
				t.Errorf("precision@%d is %v, want %v", tt.k, got, tt.want)
			}
		})
	}
	if got := PrecisionAtK(nil, nil, 5); !math.IsNaN(got) {
		t.Errorf("precision@5 of no rows is %v, want NaN", got)
	}
}

func TestAtThreshold(t *testing.T) {
	scores := []float64{0.99, 0.995, 0.5, 0.2, 0.1}
	for _, tt := range []struct {
		name              string
		positive          []bool
		threshold         float64
		precision, recall float64
	}{
		{"a score equal to the threshold passes", []bool{true, false, true, false, false}, 0.99, 0.5, 0.5},
		{"all pass", []bool{true, false, true, false, false}, 0, 0.4, 1},
		{"none passes", []bool{true, false, true, false, false}, 1, math.NaN(), 0},
		{"no positives", make([]bool, 5), 0.99, 0, math.NaN()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			precision, recall := AtThreshold(scores, tt.positive, tt.threshold)
			if !same(precision, tt.precision) || !same(recall, tt.recall) {
				t.Errorf("precision %v and recall %v, want %v and %v", precision, recall, tt.precision, tt.recall)
			}
		})
	}
}

func TestQuantile(t *testing.T) {
	for _, tt := range []struct {
		name   string
		sorted []float64
		q      float64
		want   float64
	}{
		{"minimum", []float64{1, 2, 4}, 0, 1},
		{"maximum", []float64{1, 2, 4}, 1, 4},
		{"on a value", []float64{1, 2, 4}, 0.5, 2},
		{"between values", []float64{1, 2, 4}, 0.75, 3},
		{"median of an even count", []float64{1, 2, 4, 10}, 0.5, 3},
		{"one value", []float64{7}, 0.3, 7},
		{"no values", nil, 0.5, math.NaN()},
		{"ends of the range of numbers", []float64{-math.MaxFloat64, math.MaxFloat64}, 0.5, 0},
		{"the largest number twice", []float64{math.MaxFloat64, math.MaxFloat64}, 0.3, math.MaxFloat64},
		{"the smallest number twice", []float64{math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64}, 0.3, math.SmallestNonzeroFloat64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := Quantile(tt.sorted, tt.q)
			if got != tt.want && !(math.IsNaN(got) && math.IsNaN(tt.want)) {
				t.Errorf("the quantile %v is %v, want %v", tt.q, got, tt.want)
			}
		})
	}
}

// A calibration curve is a row of quantiles, and one that decreases by a
// single unit of the last place is rejected as broken.
func TestQuantile_neverDecreases(t *testing.T) {
	rng := rand.New(rand.NewPCG(2, 0))
	for range 50 {
		sorted := make([]float64, 2+rng.IntN(700))
		start := rng.Float64()
		for i := range sorted {
			// Neighbours a few units of the last place apart are the
			// hardest for the rounding.
			sorted[i] = start + float64(rng.IntN(30))*0x1p-53
		}
		slices.Sort(sorted)
		const points = 1001
		last := sorted[0]
		for i := range points {
			got := Quantile(sorted, float64(i)/(points-1))
			if got < last {
				t.Fatalf("the quantile %d of %d values is %v after %v", i, len(sorted), got, last)
			}
			last = got
		}
		if last != sorted[len(sorted)-1] {
			t.Fatalf("the last quantile is %v, the maximum is %v", last, sorted[len(sorted)-1])
		}
	}
}

func TestTheilSen(t *testing.T) {
	const points = 60
	minutes := make([]float64, points)
	level, dip, growth := make([]float64, points), make([]float64, points), make([]float64, points)
	for i := range points {
		minutes[i] = float64(i) / 6
		level[i] = 400
		dip[i] = 400
		growth[i] = 400 + 2.5*minutes[i]
	}
	dip[points-3] -= 100
	growth[points-3] -= 100
	for _, tt := range []struct {
		name string
		x, y []float64
		want float64
	}{
		{"level", minutes, level, 0},
		{"level with one dip", minutes, dip, 0},
		{"growth with one dip", minutes, growth, 2.5},
		{"two points", []float64{1, 3}, []float64{10, 4}, -3},
		{"points of one moment are not a pair", []float64{1, 1, 2}, []float64{0, 4, 4}, 2},
		{"one point", []float64{1}, []float64{1}, math.NaN()},
		{"no two moments", []float64{1, 1}, []float64{1, 2}, math.NaN()},
		{"no points", nil, nil, math.NaN()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := TheilSen(tt.x, tt.y); math.Abs(got-tt.want) > 1e-9 || math.IsNaN(got) != math.IsNaN(tt.want) {
				t.Errorf("the slope is %v, want %v", got, tt.want)
			}
		})
	}
}
