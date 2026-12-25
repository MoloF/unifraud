package rule

import (
	"context"
	"fmt"

	"github.com/MoloF/unifraud/internal/exprx"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/store"
)

// BacktestResult is what a rule would have done on the sample of a pipeline.
type BacktestResult struct {
	// Rows is the number of rows the rule was tried on, and Matched of the ones it
	// fired on.
	Rows    int64 `json:"rows"`
	Matched int64 `json:"matched"`
	// Positives and Negatives are the rows whose entity has the label 1 or 0 now.
	// Nothing is known about the others.
	Positives        int64 `json:"positives"`
	Negatives        int64 `json:"negatives"`
	MatchedPositives int64 `json:"matched_positives"`
	MatchedNegatives int64 `json:"matched_negatives"`
	// Precision is the share of positive rows among the matched ones with a label,
	// Recall the share of matched rows among the positive ones. Each is nil when it
	// is a share of nothing.
	Precision *float64 `json:"precision,omitempty"`
	Recall    *float64 `json:"recall,omitempty"`
	// Skipped is the number of rows that were made with other features.
	Skipped int64 `json:"skipped"`
}

// Backtest tries the condition of a rule on the sample of a pipeline. It reads what is
// in the storage beside the loop and writes nothing. The sample has only the features,
// so a condition that reads anything else is refused, and the error names it. A row the
// condition does not evaluate on is not matched, as an event would not be.
func Backtest(ctx context.Context, s store.Store, p *model.Pipeline, when string) (*BacktestResult, error) {
	// What is no condition of a rule at all is told first, in the words of a rule.
	if _, err := exprx.Compile(when, exprx.ScopeRule, p.Features); err != nil {
		return nil, fmt.Errorf("when: %w", err)
	}
	condition, err := exprx.Compile(when, exprx.ScopeDerived, p.Features)
	if err != nil {
		return nil, fmt.Errorf("when: the sample has only the features: %w", err)
	}
	result := &BacktestResult{}
	vars := exprx.DerivedVars{F: make(map[string]float64, len(p.Features))}
	result.Skipped, err = model.ReadSamples(ctx, s, p, func(row *model.Row) error {
		for place, name := range p.Features {
			vars.F[name] = row.Vector[place]
		}
		matched, err := condition.EvalBool(&vars)
		result.add(row, err == nil && matched)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the sample of pipeline %s: %w", p.Name, err)
	}
	result.Precision = share(result.MatchedPositives, result.MatchedPositives+result.MatchedNegatives)
	result.Recall = share(result.MatchedPositives, result.Positives)
	return result, nil
}

func (r *BacktestResult) add(row *model.Row, matched bool) {
	r.Rows++
	if matched {
		r.Matched++
	}
	switch {
	case !row.Labeled:
		return
	case row.Positive:
		r.Positives++
		if matched {
			r.MatchedPositives++
		}
	default:
		r.Negatives++
		if matched {
			r.MatchedNegatives++
		}
	}
}

func share(part, whole int64) *float64 {
	if whole == 0 {
		return nil
	}
	value := float64(part) / float64(whole)
	return &value
}
