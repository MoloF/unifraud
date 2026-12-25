package engine

import (
	"cmp"
	"math"
	"slices"

	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/rule"
)

// maxFeatureReasons is how many features a decision names at most.
const maxFeatureReasons = 5

// unusual is a feature out of the range that was usual in the training of the champion.
type unusual struct {
	// place is the place in the vector.
	place int
	bound float64
	// deviation is the distance from the median in units of the usual one to the same
	// side. It is above 1, and infinite when there the feature did not vary at all.
	deviation float64
}

// reasonsOf explains a decision: the rules that fired, in the order of execution, and
// then the features that are the farthest out of their usual ranges.
func (m *messages) reasonsOf(j *job) []output.Reason {
	m.unusual = findUnusual(m.unusual[:0], j.vector, j.typical())
	return weigh(j.fired, j.pipeline.features, j.vector, m.unusual)
}

// weigh makes the reasons of a decision. Their weights give 1.
func weigh(fired []*rule.Rule, features []string, vector []float64, found []unusual) []output.Reason {
	reasons := make([]output.Reason, 0, len(fired)+len(found))
	for _, r := range fired {
		text := r.Reason
		if text == "" {
			text = r.Name
		}
		// Every rule is as strong as another, and as the strongest feature.
		reasons = append(reasons, output.Reason{Kind: output.ReasonRule, Name: r.Name, Text: text, Weight: 1})
	}
	for _, u := range found {
		name, value, bound := features[u.place], vector[u.place], u.bound
		text := name + " is above its typical range"
		if value < bound {
			text = name + " is below its typical range"
		}
		reasons = append(reasons, output.Reason{
			Kind: output.ReasonFeature, Name: name, Text: text, Value: &value, Bound: &bound, Weight: 1 - 1/u.deviation,
		})
	}
	sum := 0.0
	for i := range reasons {
		sum += reasons[i].Weight
	}
	for i := range reasons {
		reasons[i].Weight /= sum
	}
	return reasons
}

// findUnusual adds to found the features of a vector that are out of their usual ranges,
// the farthest one first; of equal ones the first in the schema goes first. typical is
// nil when nothing is known about the features.
func findUnusual(found []unusual, vector []float64, typical []model.Range) []unusual {
	for place, usual := range typical {
		x := vector[place]
		if math.IsInf(x, 0) {
			continue
		}
		switch {
		case x > usual.P99:
			found = append(found, unusual{place: place, bound: usual.P99, deviation: deviationOf(x, usual.P50, usual.P99)})
		case x < usual.P01:
			found = append(found, unusual{place: place, bound: usual.P01, deviation: deviationOf(x, usual.P50, usual.P01)})
		}
	}
	slices.SortStableFunc(found, func(a, b unusual) int { return cmp.Compare(b.deviation, a.deviation) })
	return found[:min(len(found), maxFeatureReasons)]
}

// deviationOf returns the distance from the median to x in units of the distance from the
// median to a bound that x is beyond.
func deviationOf(x, median, bound float64) float64 {
	// The halves keep the difference of two huge numbers finite.
	distance, usual := math.Abs(x/2-median/2), math.Abs(bound/2-median/2)
	if usual == 0 {
		return math.Inf(1)
	}
	// x is beyond the bound, and rounding must not say it is on it: a decision whose
	// only reason has no strength would have no weights.
	return max(distance/usual, math.Nextafter(1, 2))
}
