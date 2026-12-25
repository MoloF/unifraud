package gbdt

import "slices"

// column is one feature of the training rows in bins.
type column struct {
	// cuts are the values that may become thresholds, in ascending order:
	// cuts[i] is the lowest value of bin i+1. There is one bin more than cuts.
	cuts []float64
	// bins is the bin of every row.
	bins []uint32
}

// newColumns puts every feature of the rows into at most limit bins.
func newColumns(rows [][]float64, limit int) []column {
	columns := make([]column, len(rows[0]))
	sorted := make([]float64, len(rows))
	for feature := range columns {
		for i, row := range rows {
			sorted[i] = row[feature]
		}
		slices.Sort(sorted)
		cuts := cutPoints(sorted, limit)
		bins := make([]uint32, len(rows))
		for i, row := range rows {
			bin, equal := slices.BinarySearch(cuts, row[feature])
			if equal {
				bin++
			}
			bins[i] = uint32(bin)
		}
		columns[feature] = column{cuts: cuts, bins: bins}
	}
	return columns
}

// cutPoints returns the lowest values of all bins but the first. Up to limit
// distinct values get a bin each; more are parted by quantiles.
func cutPoints(sorted []float64, limit int) []float64 {
	var values []float64
	var counts []int
	for i, value := range sorted {
		if i == 0 || value != sorted[i-1] {
			values, counts = append(values, value), append(counts, 0)
		}
		counts[len(counts)-1]++
	}
	if len(values) <= limit {
		return values[1:]
	}
	// A bin ends when it has an equal share of the rows not yet in bins, and a
	// value that has such a share alone starts a bin of its own. Shares of all
	// the rows would not do: the zero of a rare event would take every
	// quantile, and the few rows that differ would never be told apart.
	var cuts []float64
	left, inBin := len(sorted), 0
	for i, value := range values {
		open := limit - len(cuts)
		if i > 0 && open > 1 && (inBin*open >= left || counts[i]*open >= left) {
			cuts = append(cuts, value)
			left -= inBin
			inBin = 0
		}
		inBin += counts[i]
	}
	return cuts
}
