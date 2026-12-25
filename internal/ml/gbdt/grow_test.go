package gbdt

import (
	"math"
	"testing"
)

// The rows of a feature have the values 0, 1, 2 and so on, a bin each.
func TestGrowerBestSplit(t *testing.T) {
	for _, tt := range []struct {
		name       string
		grad, hess []float64
		lambda     float64
		// bin and gain are of the best cut, gain is 0 when there must be none.
		bin  uint32
		gain float64
	}{
		{"opposite halves", []float64{1, 1, -1, -1}, []float64{1, 1, 1, 1}, 0, 1, 2},
		{"lambda lowers the gain", []float64{1, 1, -1, -1}, []float64{1, 1, 1, 1}, 2, 1, 1},
		{"the first of equal gains", []float64{1, -2, 1}, []float64{1, 1, 1}, 0, 0, 0.75},
		{"rows that agree", []float64{1, 1, 1, 1}, []float64{1, 1, 1, 1}, 1, 0, 0},
		{"no lambda and a part without the second derivative", []float64{1, -1}, []float64{0, 1}, 0, 0, 0},
		{"no lambda and nothing left to learn", []float64{0, 0}, []float64{0, 0}, 0, 0, 0},
		{"no lambda and a gain past the range of numbers", []float64{1, -1}, []float64{math.SmallestNonzeroFloat64, 1}, 0, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			feature := column{}
			rows := make([]int32, len(tt.grad))
			for i := range rows {
				rows[i] = int32(i)
				feature.bins = append(feature.bins, uint32(i))
				if i > 0 {
					feature.cuts = append(feature.cuts, float64(i))
				}
			}
			g := &grower{
				params:    Params{MinLeaf: 1, Lambda: tt.lambda},
				columns:   []column{feature},
				grad:      tt.grad,
				hess:      tt.hess,
				histogram: make([]sums, len(rows)),
			}
			best := g.bestSplit(rows, []int32{0}, g.sum(rows))
			if best.bin != tt.bin || math.Abs(best.gain-tt.gain) > 1e-12 {
				t.Errorf("the best cut is after the bin %d with the gain %v, want %d and %v", best.bin, best.gain, tt.bin, tt.gain)
			}
		})
	}
}
