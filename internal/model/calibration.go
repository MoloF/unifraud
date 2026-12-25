package model

import (
	"errors"
	"fmt"
	"math"
	"sort"
)

// The kinds of a calibration.
const (
	calibrationECDF     = "ecdf"
	calibrationIdentity = "identity"
)

// calibration brings a raw score to a number from 0 to 1, as the manifest of a
// bundle describes it.
type calibration struct {
	Kind string `json:"kind"`
	// Quantiles are, for the kind ecdf, the quantiles of the raw scores of the
	// training at equal steps, from the lowest score to the highest.
	Quantiles []float64 `json:"quantiles,omitempty"`
}

// check finds what does not let the calibration work.
func (c *calibration) check() error {
	switch c.Kind {
	case calibrationIdentity:
		return nil
	case calibrationECDF:
	default:
		return fmt.Errorf("the kind is neither %s nor %s", calibrationECDF, calibrationIdentity)
	}
	if len(c.Quantiles) < 2 {
		return fmt.Errorf("%d quantiles, want 2 or more", len(c.Quantiles))
	}
	for i, quantile := range c.Quantiles {
		if !finite(quantile) {
			return fmt.Errorf("quantile %d is not a finite number", i)
		}
		if i > 0 && quantile < c.Quantiles[i-1] {
			return fmt.Errorf("quantile %d is below the one before it", i)
		}
	}
	return nil
}

// errNotFinite is a raw score no calibration can use.
var errNotFinite = errors.New("the raw score is not a finite number")

// result is the raw score together with the calibrated one.
func (c *calibration) result(raw float64) (Result, error) {
	if !finite(raw) {
		return Result{}, errNotFinite
	}
	if c.Kind == calibrationIdentity {
		return Result{Raw: raw, Calibrated: min(max(raw, 0), 1)}, nil
	}
	return Result{Raw: raw, Calibrated: c.share(raw)}, nil
}

// share is the share of the scores of the training that are not above the given
// one, by a line between two quantiles.
func (c *calibration) share(raw float64) float64 {
	q := c.Quantiles
	last := len(q) - 1
	i := sort.Search(len(q), func(k int) bool { return q[k] > raw }) - 1
	switch {
	case i < 0:
		return 0
	case i == last:
		return 1
	}
	low, high := q[i], q[i+1]
	if math.IsInf(high-low, 0) {
		// The halves keep the distance finite between values of any size.
		low, high, raw = low/2, high/2, raw/2
	}
	return (float64(i) + (raw-low)/(high-low)) / float64(last)
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
