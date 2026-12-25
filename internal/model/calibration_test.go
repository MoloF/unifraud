package model

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestCalibrationResult(t *testing.T) {
	points := calibration{Kind: calibrationECDF, Quantiles: []float64{2, 4, 4, 8, 10}}
	identity := calibration{Kind: calibrationIdentity}
	for _, tt := range []struct {
		name        string
		calibration calibration
		raw, want   float64
	}{
		{"below the lowest", points, 1.999, 0},
		{"the lowest", points, 2, 0},
		{"between two points", points, 3, 0.125},
		{"the last of equal points", points, 4, 0.5},
		{"a quarter of a step", points, 5, 0.5625},
		{"just below the highest", points, 9, 0.875},
		{"the highest", points, 10, 1},
		{"above the highest", points, 1e300, 1},
		{"points of any size", calibration{Kind: calibrationECDF, Quantiles: []float64{-math.MaxFloat64, math.MaxFloat64}}, 0, 0.5},
		{"points next to each other", calibration{Kind: calibrationECDF, Quantiles: []float64{0, math.SmallestNonzeroFloat64}}, 0, 0},
		{"one value in all the points", calibration{Kind: calibrationECDF, Quantiles: []float64{3, 3, 3}}, 3, 1},
		{"a probability", identity, 0.37, 0.37},
		{"below zero", identity, -4.2, 0},
		{"above one", identity, 17, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.calibration.check(); err != nil {
				t.Fatalf("the calibration is refused: %v", err)
			}
			got, err := tt.calibration.result(tt.raw)
			if err != nil {
				t.Fatal(err)
			}
			if got.Raw != tt.raw || math.Abs(got.Calibrated-tt.want) > 1e-15 {
				t.Errorf("the result is %+v, want the calibrated %v", got, tt.want)
			}
		})
	}
	for _, raw := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		for _, calibration := range []calibration{points, identity} {
			if got, err := calibration.result(raw); !errors.Is(err, errNotFinite) {
				t.Errorf("%s of %v is %+v with the error %v, want an error", calibration.Kind, raw, got, err)
			}
		}
	}
}

func TestCalibrationResult_neverDecreases(t *testing.T) {
	random := rand.New(rand.NewPCG(2, 0))
	for range 200 {
		c := calibration{Kind: calibrationECDF}
		for range 2 + random.IntN(20) {
			c.Quantiles = append(c.Quantiles, math.Round(random.NormFloat64()*8)/4)
		}
		slices.Sort(c.Quantiles)
		last := 0.0
		for raw := -8.0; raw <= 8; raw += 0.03125 {
			got, err := c.result(raw)
			if err != nil {
				t.Fatal(err)
			}
			if got.Calibrated < last || got.Calibrated > 1 {
				t.Fatalf("points %v: %v gives %v after %v", c.Quantiles, raw, got.Calibrated, last)
			}
			last = got.Calibrated
		}
		if last != 1 {
			t.Fatalf("points %v: the highest score is %v, want 1", c.Quantiles, last)
		}
	}
}

func TestCalibrationCheck(t *testing.T) {
	for _, tt := range []struct {
		name string
		c    calibration
		want string
	}{
		{"unknown kind", calibration{Kind: "sigmoid"}, "neither ecdf nor identity"},
		{"no points", calibration{Kind: calibrationECDF}, "0 quantiles"},
		{"one point", calibration{Kind: calibrationECDF, Quantiles: []float64{1}}, "1 quantiles"},
		{"not a number", calibration{Kind: calibrationECDF, Quantiles: []float64{1, math.NaN()}}, "quantile 1 is not"},
		{"infinity", calibration{Kind: calibrationECDF, Quantiles: []float64{1, 2, math.Inf(1)}}, "quantile 2 is not"},
		{"decreasing", calibration{Kind: calibrationECDF, Quantiles: []float64{1, 3, 2}}, "quantile 2 is below"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.c.check(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the error is %v, want it to hold %q", err, tt.want)
			}
		})
	}
}
