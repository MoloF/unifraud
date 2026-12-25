package metrics

import (
	"cmp"
	"math"
	"slices"
)

// PRAUC is the average precision: the sum of the precision at every threshold
// times the growth of the recall there. It is NaN without positive rows.
// Element i of scores and of positive belongs to row i, here and below.
func PRAUC(scores []float64, positive []bool) float64 {
	positives := count(positive)
	if positives == 0 {
		return math.NaN()
	}
	area, found := 0.0, 0
	order := byScore(scores)
	for from := 0; from < len(order); {
		to := endOfTie(scores, order, from)
		hits := hitsOf(positive, order[from:to])
		found += hits
		recallGrowth := float64(hits) / float64(positives)
		area += recallGrowth * float64(found) / float64(to)
		from = to
	}
	return area
}

// ROCAUC is the share of the pairs of a positive and a negative row in which
// the positive one has the higher score; a tie counts as half. It is NaN when
// the rows are all positive or all negative.
func ROCAUC(scores []float64, positive []bool) float64 {
	positives := count(positive)
	negatives := len(positive) - positives
	if positives == 0 || negatives == 0 {
		return math.NaN()
	}
	// Whole numbers of half pairs keep the sum exact.
	halves, found := 0, 0
	order := byScore(scores)
	for from := 0; from < len(order); {
		to := endOfTie(scores, order, from)
		hits := hitsOf(positive, order[from:to])
		misses := to - from - hits
		halves += misses * (2*found + hits)
		found += hits
		from = to
	}
	return float64(halves) / 2 / float64(positives) / float64(negatives)
}

// PrecisionAtK is the share of positive rows among the k rows with the highest
// scores. Of rows with equal scores the earlier ones are taken. It is NaN when
// there is nothing to take; k above the number of rows takes them all.
func PrecisionAtK(scores []float64, positive []bool, k int) float64 {
	k = min(k, len(scores))
	if k <= 0 {
		return math.NaN()
	}
	return float64(hitsOf(positive, byScore(scores)[:k])) / float64(k)
}

// AtThreshold is the precision and the recall of the rows whose score is not
// below the threshold. The precision is NaN when no row passed, the recall
// when there are no positive rows.
func AtThreshold(scores []float64, positive []bool, threshold float64) (precision, recall float64) {
	passed, hits := 0, 0
	for i, score := range scores {
		if score >= threshold {
			passed++
			if positive[i] {
				hits++
			}
		}
	}
	precision, recall = math.NaN(), math.NaN()
	if passed > 0 {
		precision = float64(hits) / float64(passed)
	}
	if positives := count(positive); positives > 0 {
		recall = float64(hits) / float64(positives)
	}
	return precision, recall
}

// byScore returns the rows from the highest score to the lowest.
func byScore(scores []float64) []int {
	order := make([]int, len(scores))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(scores[b], scores[a])
	})
	return order
}

// endOfTie returns where the run of scores equal to the one at from ends. The
// run always holds its first row, even when its score is NaN, which is not
// equal to itself.
func endOfTie(scores []float64, order []int, from int) int {
	to := from + 1
	for to < len(order) && scores[order[to]] == scores[order[from]] {
		to++
	}
	return to
}

func hitsOf(positive []bool, rows []int) int {
	hits := 0
	for _, row := range rows {
		if positive[row] {
			hits++
		}
	}
	return hits
}

func count(positive []bool) int {
	total := 0
	for _, is := range positive {
		if is {
			total++
		}
	}
	return total
}
