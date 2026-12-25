package metrics

import (
	"math"
	"slices"
)

// Quantile is the quantile of level q, from 0 to 1, of values sorted in
// ascending order: a linear interpolation between the two nearest ones. It
// never leaves the range of these two, so quantiles of growing levels never
// decrease. It is NaN without values.
func Quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	position := q * float64(len(sorted)-1)
	below := int(position)
	if below >= len(sorted)-1 {
		return sorted[len(sorted)-1]
	}
	low, high := sorted[below], sorted[below+1]
	// The halves keep the distance finite between values of any size.
	half := low/2 + (position-float64(below))*(high/2-low/2)
	return min(max(2*half, low), high)
}

// TheilSen is the slope of y over x: the median of the slopes of all pairs of
// points, so a few points out of line do not turn it. Element i of x and of y
// is point i. It is NaN when no two points differ in x.
func TheilSen(x, y []float64) float64 {
	var slopes []float64
	for i := range x {
		for j := i + 1; j < len(x); j++ {
			if x[i] != x[j] {
				slopes = append(slopes, (y[j]-y[i])/(x[j]-x[i]))
			}
		}
	}
	slices.Sort(slopes)
	return Quantile(slopes, 0.5)
}
