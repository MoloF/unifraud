package model

import (
	"context"
	"errors"

	"github.com/MoloF/unifraud/internal/ml/gbdt"
	"github.com/MoloF/unifraud/internal/ml/iforest"
)

// Scorer is all the engine knows about a model. It does not change after it is
// built, so any number of goroutines may score at once.
type Scorer interface {
	// Score scores a vector in the order of the features of the model.
	Score(ctx context.Context, x []float64) (Result, error)
}

// Result is what a model says about a vector.
type Result struct {
	// Raw is on the model's own scale: the raw scores of two models are not
	// comparable.
	Raw float64
	// Calibrated is from 0 to 1; higher is more suspicious.
	Calibrated float64
}

// The kinds of a failure of a model to give a score, as the messages have them.
const (
	// FailureSchema means the model was made for other features.
	FailureSchema = "schema_mismatch"
	// FailureTimeout means an external model has not answered in time.
	FailureTimeout = "timeout"
	// failureError is any other failure.
	failureError = "error"
)

var (
	errLength  = errors.New("the vector has not as many values as the model has features")
	errTimeout = errors.New("no answer within the timeout")
)

// failureOf is the kind of an error of a Scorer.
func failureOf(err error) string {
	switch {
	case errors.Is(err, errLength):
		return FailureSchema
	case errors.Is(err, errTimeout):
		return FailureTimeout
	}
	return failureError
}

// forestScorer scores by an isolation forest in the process.
type forestScorer struct {
	forest      *iforest.Forest
	features    int
	calibration calibration
}

func (s *forestScorer) Score(_ context.Context, x []float64) (Result, error) {
	if len(x) != s.features {
		return Result{}, errLength
	}
	return s.calibration.result(s.forest.Score(x))
}

// gbdtScorer scores by gradient boosting in the process.
type gbdtScorer struct {
	model       *gbdt.Model
	features    int
	calibration calibration
}

func (s *gbdtScorer) Score(_ context.Context, x []float64) (Result, error) {
	if len(x) != s.features {
		return Result{}, errLength
	}
	return s.calibration.result(s.model.Score(x))
}
