package model

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/ml/gbdt"
	"github.com/MoloF/unifraud/internal/ml/iforest"
	"github.com/MoloF/unifraud/internal/ml/metrics"
	"github.com/MoloF/unifraud/internal/store"
)

// Job is a pipeline as a pass of training takes it, once, when it begins.
type Job struct {
	Pipeline Pipeline
	// FlagAt is the threshold of the policy in force: the metrics tell how many rows
	// the model would flag by it.
	FlagAt float64
}

// Pass is how a pass of training ended.
type Pass struct {
	// Status is one of StatusDone, StatusSkipped and StatusFailed.
	Status string
	// Reason says why there is no bundle, for a pass that is not done.
	Reason string
	// Bundle is what a pass that is done has made. Nobody has checked it yet.
	Bundle []byte
}

// minNodeBytes is the least a node of a tree takes in a bundle: a digit and a comma in
// each of its five lists. It turns the limit of a bundle into a limit of the memory of
// a training.
const minNodeBytes = 10

// runPass trains on the sample of a pipeline as it is now. The only error is the one of
// the context: a pass that was interrupted has no end to tell about.
func runPass(ctx context.Context, options *Options, job *Job) (Pass, error) {
	t := &training{options: options, job: job, settings: &job.Pipeline.Model.Train}
	bundle, skipped, err := t.run(ctx)
	switch {
	case ctx.Err() != nil:
		return Pass{}, ctx.Err()
	case err != nil:
		return Pass{Status: StatusFailed, Reason: err.Error()}, nil
	case skipped != "":
		return Pass{Status: StatusSkipped, Reason: skipped}, nil
	}
	return Pass{Status: StatusDone, Bundle: bundle}, nil
}

// trains tells whether passes of training are made for a model.algo of the config.
func trains(algo string) bool {
	return algo != config.AlgoRemote && algo != config.AlgoNone
}

// class is what is known about a row of the training.
type class int

const (
	// background is a row of the reservoir: the usual stream, without the entities
	// that are known to be positive.
	background class = iota
	negative
	positive
)

// example is a row of the training.
type example struct {
	// at is the time in milliseconds of Unix.
	at     int64
	vector []float64
	class  class
}

// training is one pass.
type training struct {
	options  *Options
	job      *Job
	settings *config.Train
}

// trained is a model with what it was trained on.
type trained struct {
	algo string
	// weights and params are JSON of the bundle.
	weights, params []byte
	raw             func(x []float64) float64
	calibration     calibration
	// rows are what the model has learned from, and scores their raw scores.
	rows   []example
	scores []float64
	// importance is by the places of the vector, nil for an algorithm without one.
	importance []float64
}

// run makes the steps of a pass. skipped says why there is nothing to train on or
// nothing worth keeping.
func (t *training) run(ctx context.Context) (bundle []byte, skipped string, err error) {
	p := &t.job.Pipeline
	algo := p.Model.Algo
	if !trains(algo) {
		// The config has changed since the pass was put into the queue.
		return nil, "the pipeline is not trained: its model.algo is " + algo, nil
	}
	if len(p.Features) == 0 {
		return nil, "the pipeline has no features", nil
	}
	if limit := t.options.MaxBundle / 2; t.settings.CalibrationPoints > limit {
		// Every point takes two bytes at least.
		return nil, "", fmt.Errorf("model.train.calibration_points is %d: a bundle of %d bytes has no place for them",
			t.settings.CalibrationPoints, t.options.MaxBundle)
	}
	rows, err := gather(ctx, t.options.Store, p)
	if err != nil {
		return nil, "", err
	}
	if len(rows) < t.settings.MinSamples {
		return nil, fmt.Sprintf("not enough samples: %d of %d", len(rows), t.settings.MinSamples), nil
	}
	positives := countOf(rows, positive)
	switch {
	case algo == config.AlgoGBDT && positives < t.settings.MinPositives:
		return nil, fmt.Sprintf("not enough positive samples: %d of %d", positives, t.settings.MinPositives), nil
	case algo == config.AlgoAuto && positives < t.settings.MinPositives:
		algo = config.AlgoIForest
	case algo == config.AlgoAuto:
		algo = config.AlgoGBDT
	}
	training, holdout := splitByTime(rows, t.settings.Holdout)
	if len(training) == 0 || len(holdout) == 0 {
		return nil, fmt.Sprintf("the %d samples do not part by time into a training and a holdout", len(rows)), nil
	}

	var made *trained
	if algo == config.AlgoGBDT {
		// The newest part of the training tells when to stop.
		fit, valid := splitByTime(training, t.settings.Holdout)
		switch fitPositives := countOf(fit, positive); {
		case fitPositives > 0 && fitPositives < len(fit):
			made, err = t.trainGBDT(ctx, training, fit, valid)
		case fitPositives > 0:
			return nil, "all the samples left for the training are positive", nil
		case p.Model.Algo == config.AlgoGBDT:
			return nil, "no positive samples are left for the training", nil
		default:
			algo = config.AlgoIForest
		}
	}
	if algo == config.AlgoIForest {
		made, skipped, err = t.trainForest(ctx, training)
	}
	if err != nil || skipped != "" {
		return nil, skipped, err
	}
	bundle, err = t.bundle(ctx, made, rows, training, holdout)
	return bundle, "", err
}

// gather reads the sample of a pipeline into memory, from the oldest row to the
// newest. Rows of one moment stay in the order of their keys, so the same sample
// always gives the same rows.
func gather(ctx context.Context, s store.Store, p *Pipeline) ([]example, error) {
	var rows []example
	_, err := ReadSamples(ctx, s, p, func(row *Row) error {
		is := background
		switch {
		case row.Labeled && row.Positive:
			is = positive
		case row.Labeled:
			is = negative
		case p.Label != "":
			known, _, err := readTruth(ctx, s, p, row.Key)
			if err != nil {
				return err
			}
			if known {
				// The usual stream must not have what the model has to tell from it.
				return nil
			}
		}
		rows = append(rows, example{at: row.Time.UnixMilli(), vector: row.Vector, class: is})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(rows, func(a, b example) int { return cmp.Compare(a.at, b.at) })
	return rows, nil
}

func countOf(rows []example, of class) int {
	total := 0
	for i := range rows {
		if rows[i].class == of {
			total++
		}
	}
	return total
}

func only(rows []example, of class) []example {
	var chosen []example
	for _, row := range rows {
		if row.class == of {
			chosen = append(chosen, row)
		}
	}
	return chosen
}

// splitByTime parts rows that are sorted by time: the newest share of them is held out.
// The rows of the moment the border falls on go to the older part all together, so
// every row held out is newer than any other. Either part may be empty.
func splitByTime(rows []example, share float64) (older, heldOut []example) {
	border := len(rows) - int(math.Round(float64(len(rows))*share))
	for border > 0 && border < len(rows) && rows[border].at == rows[border-1].at {
		border++
	}
	return rows[:border], rows[border:]
}

type forestParams struct {
	Trees  int `json:"trees"`
	Sample int `json:"sample"`
	Seed   int `json:"seed"`
}

// trainForest trains on the usual stream alone.
func (t *training) trainForest(ctx context.Context, rows []example) (made *trained, skipped string, err error) {
	usual := only(rows, background)
	if len(usual) < 2 {
		return nil, "no rows of the reservoir are left for the training", nil
	}
	params := forestParams{Trees: t.job.Pipeline.Model.IForest.Trees, Sample: t.job.Pipeline.Model.IForest.Sample, Seed: t.settings.Seed}
	forest, err := iforest.Train(ctx, vectorsOf(usual), iforest.Params{
		Trees: params.Trees, Sample: params.Sample, Seed: params.Seed, MaxNodes: t.options.MaxBundle / minNodeBytes,
	})
	if err != nil {
		return nil, "", fmt.Errorf("%w, and a bundle may have %d bytes", err, t.options.MaxBundle)
	}
	made = &trained{algo: config.AlgoIForest, raw: forest.Score, rows: usual}
	if made.scores, err = scoresOf(ctx, usual, forest.Score); err != nil {
		return nil, "", err
	}
	sorted := slices.Sorted(slices.Values(made.scores))
	if sorted[0] == sorted[len(sorted)-1] {
		// The share of the scores that are not above the only one there is, is 1: such
		// a model would give every event the highest score.
		return nil, "all the rows of the training have the same score: the features do not tell them apart", nil
	}
	made.calibration = calibration{Kind: calibrationECDF, Quantiles: make([]float64, t.settings.CalibrationPoints)}
	for i := range made.calibration.Quantiles {
		made.calibration.Quantiles[i] = metrics.Quantile(sorted, float64(i)/float64(len(made.calibration.Quantiles)-1))
	}
	return made, "", made.encode(forest, params)
}

type gbdtParams struct {
	Objective    string  `json:"objective"`
	Trees        int     `json:"trees"`
	Depth        int     `json:"depth"`
	LearningRate float64 `json:"learning_rate"`
	MinLeaf      int     `json:"min_leaf"`
	Lambda       float64 `json:"lambda"`
	Subsample    float64 `json:"subsample"`
	Colsample    float64 `json:"colsample"`
	Bins         int     `json:"bins"`
	MaxPosWeight float64 `json:"max_pos_weight"`
	EarlyStop    int     `json:"early_stop"`
	Seed         int     `json:"seed"`
}

// trainGBDT trains on fit and stops by valid. rows are the two together.
func (t *training) trainGBDT(ctx context.Context, rows, fit, valid []example) (*trained, error) {
	of := &t.job.Pipeline.Model.GBDT
	params := gbdtParams{
		Objective: gbdt.Logloss, Trees: of.Trees, Depth: of.Depth, LearningRate: of.LearningRate, MinLeaf: of.MinLeaf, Lambda: of.Lambda,
		Subsample: of.Subsample, Colsample: of.Colsample, Bins: of.Bins, MaxPosWeight: of.MaxPosWeight, EarlyStop: of.EarlyStop,
		Seed: t.settings.Seed,
	}
	model, importance, err := gbdt.Train(ctx, setOf(fit), setOf(valid), gbdt.Params{
		Trees: params.Trees, Depth: params.Depth, LearningRate: params.LearningRate, MinLeaf: params.MinLeaf, Lambda: params.Lambda,
		Subsample: params.Subsample, Colsample: params.Colsample, Bins: params.Bins, MaxPosWeight: params.MaxPosWeight,
		EarlyStop: params.EarlyStop, Seed: params.Seed, MaxNodes: t.options.MaxBundle / minNodeBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("%w, and a bundle may have %d bytes", err, t.options.MaxBundle)
	}
	made := &trained{
		algo: config.AlgoGBDT, raw: model.Score, rows: rows, calibration: calibration{Kind: calibrationIdentity}, importance: importance,
	}
	if made.scores, err = scoresOf(ctx, rows, model.Score); err != nil {
		return nil, err
	}
	return made, made.encode(model, params)
}

func (m *trained) encode(weights, params any) error {
	var err error
	if m.weights, err = store.EncodeJSON(weights); err != nil {
		return fmt.Errorf("encode the weights: %w", err)
	}
	if m.params, err = store.EncodeJSON(params); err != nil {
		return fmt.Errorf("encode the parameters: %w", err)
	}
	return nil
}

func vectorsOf(rows []example) [][]float64 {
	vectors := make([][]float64, len(rows))
	for i := range rows {
		vectors[i] = rows[i].vector
	}
	return vectors
}

func positivesOf(rows []example) []bool {
	are := make([]bool, len(rows))
	for i := range rows {
		are[i] = rows[i].class == positive
	}
	return are
}

func setOf(rows []example) gbdt.Set {
	return gbdt.Set{Rows: vectorsOf(rows), Positive: positivesOf(rows)}
}

func scoresOf(ctx context.Context, rows []example, score func(x []float64) float64) ([]float64, error) {
	scores := make([]float64, len(rows))
	for i := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		scores[i] = score(rows[i].vector)
	}
	return scores, nil
}

// bundle puts a model together with all that is told about it. rows are the whole
// sample, training and holdout its two parts.
func (t *training) bundle(ctx context.Context, made *trained, rows, training, holdout []example) ([]byte, error) {
	p := &t.job.Pipeline
	vectors, err := t.checkVectors(made)
	if err != nil {
		return nil, err
	}
	measured, err := t.measure(ctx, made, holdout)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(made.weights)
	encoded, err := store.EncodeJSON(manifest{
		Format:       bundleFormat,
		Name:         p.Name,
		Version:      t.options.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(sum[:4]),
		Algo:         made.algo,
		Pipeline:     p.Name,
		SchemaHash:   p.SchemaHash,
		Features:     p.Features,
		Calibration:  made.calibration,
		Selfcheck:    selfcheck{Vectors: vectors},
		FeatureStats: statsOf(p.Features, only(training, background)),
		Training: &trainingInfo{
			Params:    made.params,
			Window:    &trainingWindow{From: windowTime(rows[0].at), To: windowTime(rows[len(rows)-1].at)},
			Rows:      len(rows),
			Positives: countOf(rows, positive),
		},
		Metrics: measured,
	})
	if err != nil {
		return nil, fmt.Errorf("encode the manifest: %w", err)
	}
	return store.EncodeJSON(bundleFile{Manifest: encoded, Model: made.weights})
}

func windowTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Format(event.TimeLayout)
}

// checkVectors takes rows of the training from the lowest raw score to the highest at
// equal steps, so that both low and high scores are checked.
func (t *training) checkVectors(made *trained) (json.RawMessage, error) {
	order := make([]int, len(made.rows))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(made.scores[a], made.scores[b]) })
	vectors := make([]checkVector, min(t.settings.SelfcheckVectors, len(order), maxSelfcheck))
	for i := range vectors {
		place := 0
		if i > 0 {
			place = i * (len(order) - 1) / (len(vectors) - 1)
		}
		row := order[place]
		result, err := made.calibration.result(made.scores[row])
		if err != nil {
			return nil, err
		}
		vectors[i] = checkVector{X: made.rows[row].vector, Raw: &result.Raw, Calibrated: &result.Calibrated}
	}
	encoded, err := store.EncodeJSON(vectors)
	if err != nil {
		return nil, fmt.Errorf("encode the vectors of the selfcheck: %w", err)
	}
	return encoded, nil
}

// statsOf returns the usual ranges of the features, nil without rows to take them from.
func statsOf(features []string, rows []example) map[string]featureStats {
	if len(rows) == 0 {
		return nil
	}
	stats := make(map[string]featureStats, len(features))
	values := make([]float64, len(rows))
	for place, name := range features {
		for i := range rows {
			values[i] = rows[i].vector[place]
		}
		slices.Sort(values)
		level := func(q float64) *float64 {
			value := metrics.Quantile(values, q)
			return &value
		}
		stats[name] = featureStats{P01: level(0.01), P25: level(0.25), P50: level(0.5), P75: level(0.75), P99: level(0.99)}
	}
	return stats
}

// measure scores the holdout, which the training has never seen.
func (t *training) measure(ctx context.Context, made *trained, holdout []example) (*modelMetrics, error) {
	scores, err := scoresOf(ctx, holdout, made.raw)
	if err != nil {
		return nil, err
	}
	flagged := 0
	for i := range scores {
		result, err := made.calibration.result(scores[i])
		if err != nil {
			return nil, err
		}
		scores[i] = result.Calibrated
		if scores[i] >= t.job.FlagAt {
			flagged++
		}
	}
	are := positivesOf(holdout)
	flagRate := float64(flagged) / float64(len(holdout))
	m := &modelMetrics{
		HoldoutRows: len(holdout), HoldoutPositives: countOf(holdout, positive), FlagAt: &t.job.FlagAt, FlagRate: &flagRate,
	}
	if m.HoldoutPositives > 0 && m.HoldoutPositives < m.HoldoutRows {
		m.K = min(t.settings.TopK, m.HoldoutRows)
		m.PRAUC, m.ROCAUC = numberOrNil(metrics.PRAUC(scores, are)), numberOrNil(metrics.ROCAUC(scores, are))
		m.PrecisionAtK = numberOrNil(metrics.PrecisionAtK(scores, are, m.K))
		precision, recall := metrics.AtThreshold(scores, are, t.job.FlagAt)
		m.Precision, m.Recall = numberOrNil(precision), numberOrNil(recall)
	}
	slices.Sort(scores)
	m.ScoreQuantiles = map[string]float64{
		"p50": metrics.Quantile(scores, 0.5), "p90": metrics.Quantile(scores, 0.9), "p99": metrics.Quantile(scores, 0.99),
	}
	if made.importance != nil {
		m.Importance = make(map[string]float64, len(made.importance))
		for place, share := range made.importance {
			m.Importance[t.job.Pipeline.Features[place]] = share
		}
	}
	return m, nil
}

// numberOrNil leaves out a value that is not defined.
func numberOrNil(value float64) *float64 {
	if !finite(value) {
		return nil
	}
	return &value
}
