package gbdt

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// run is a value that count rows have.
type run struct {
	value float64
	count int
}

func values(runs ...run) []float64 {
	var sorted []float64
	for _, r := range runs {
		sorted = append(sorted, slices.Repeat([]float64{r.value}, r.count)...)
	}
	return sorted
}

func ascending(from, step float64, count int) []float64 {
	sorted := make([]float64, count)
	for i := range sorted {
		sorted[i] = from + float64(i)*step
	}
	return sorted
}

func TestCutPoints(t *testing.T) {
	for _, tt := range []struct {
		name   string
		sorted []float64
		limit  int
		want   []float64
	}{
		{"one value", values(run{7, 5}), 4, nil},
		{"as many values as bins", values(run{1, 1}, run{2, 90}, run{3, 1}, run{4, 1}), 4, []float64{2, 3, 4}},
		{"quantiles", ascending(0, 1, 100), 4, []float64{25, 50, 75}},
		{"two bins", ascending(0, 1, 100), 2, []float64{50}},
		{"most rows have the lowest value", slices.Concat(values(run{0, 900}), ascending(1, 1, 100)), 4, []float64{1, 35, 68}},
		{"most rows have the highest value", slices.Concat(ascending(1, 1, 100), values(run{500, 900})), 4, []float64{500}},
		{"a common value among rare ones", slices.Concat(ascending(1, 1, 100), values(run{500, 900}), ascending(501, 1, 100)), 4, []float64{500, 501, 551}},
		{"zeros of both signs are one value", []float64{math.Copysign(0, -1), 0, 1}, 4, []float64{1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := cutPoints(tt.sorted, tt.limit); !slices.Equal(got, tt.want) {
				t.Errorf("the cuts are %v, want %v", got, tt.want)
			}
		})
	}
}

// Common and rare values in turn must not use the bins up halfway and leave
// the rest of the rows in one.
func TestCutPoints_evenShares(t *testing.T) {
	const pairs, common, limit = 100, 50, 64
	var runs []run
	for i := range pairs {
		runs = append(runs, run{float64(2 * i), 1}, run{float64(2*i + 1), common})
	}
	sorted := values(runs...)
	bounds := append(cutPoints(sorted, limit), math.Inf(1))
	from := 0
	for bin, bound := range bounds {
		to, _ := slices.BinarySearch(sorted, bound)
		if rows := to - from; rows > 3*len(sorted)/limit {
			t.Errorf("the bin %d of %d has %d rows of %d", bin, len(bounds), rows, len(sorted))
		}
		from = to
	}
}

// The search works with bins and the model with thresholds: both must send a
// row to the same side.
func TestNewColumns_matchThresholds(t *testing.T) {
	rng := rand.New(rand.NewPCG(2, 0))
	const count, limit = 2000, 16
	rows := make([][]float64, count)
	for i := range rows {
		rows[i] = []float64{rng.NormFloat64(), float64(rng.IntN(9)), math.Floor(rng.ExpFloat64() * 20), 5}
	}
	for feature, column := range newColumns(rows, limit) {
		if len(column.cuts) >= limit {
			t.Errorf("feature %d: %d cuts make more than %d bins", feature, len(column.cuts), limit)
		}
		for i, row := range rows {
			for bin, cut := range column.cuts {
				if (column.bins[i] <= uint32(bin)) != (row[feature] < cut) {
					t.Fatalf("feature %d: the value %v is in the bin %d, the cut %d is %v", feature, row[feature], column.bins[i], bin, cut)
				}
			}
		}
	}
}
