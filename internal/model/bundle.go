package model

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"slices"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/ml/gbdt"
	"github.com/MoloF/unifraud/internal/ml/iforest"
	"github.com/MoloF/unifraud/internal/store"
)

const (
	bundleFormat = "unifraud-bundle/1"
	// defaultTolerance is how far a score may be from the recorded one when the
	// bundle does not say.
	defaultTolerance = 1e-9
	// maxSelfcheck is the most vectors of a selfcheck. Every one costs a walk
	// through all the trees or a call of the service: a file of the allowed size
	// could hold so many of them that its check would take minutes.
	maxSelfcheck = 1000
)

var versionPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// bundleFile is a bundle: what the model is, and its weights in the form of its
// algorithm.
type bundleFile struct {
	Manifest json.RawMessage `json:"manifest"`
	Model    json.RawMessage `json:"model"`
}

// manifest says what a model is and what it has learned from. The fields it does
// not have are passed over when a bundle is read: a trainer may add its own.
type manifest struct {
	Format      string      `json:"format"`
	Name        string      `json:"name"`
	Version     string      `json:"version"`
	Algo        string      `json:"algo"`
	Pipeline    string      `json:"pipeline"`
	SchemaHash  string      `json:"schema_hash"`
	Features    []string    `json:"features"`
	Calibration calibration `json:"calibration"`
	Selfcheck   selfcheck   `json:"selfcheck"`
	// FeatureStats are by the names of the features.
	FeatureStats map[string]featureStats `json:"feature_stats,omitempty"`
	Training     *trainingInfo           `json:"training,omitempty"`
	Metrics      *modelMetrics           `json:"metrics,omitempty"`
}

// selfcheck are vectors with the scores the trainer has got for them.
type selfcheck struct {
	Tolerance *float64 `json:"tolerance,omitempty"`
	// Vectors is a list of checkVector.
	Vectors json.RawMessage `json:"vectors"`
}

// checkVector is read by pointers: a score that is not there is not a zero.
type checkVector struct {
	X          []float64 `json:"x"`
	Raw        *float64  `json:"raw"`
	Calibrated *float64  `json:"calibrated"`
}

// featureStats are quantiles of a feature in the training.
type featureStats struct {
	P01 *float64 `json:"p01"`
	P25 *float64 `json:"p25"`
	P50 *float64 `json:"p50"`
	P75 *float64 `json:"p75"`
	P99 *float64 `json:"p99"`
}

// trainingInfo is what a bundle tells about its training. The engine writes it
// for people.
type trainingInfo struct {
	Params    json.RawMessage `json:"params,omitempty"`
	Window    *trainingWindow `json:"window,omitempty"`
	Rows      int             `json:"rows"`
	Positives int             `json:"positives"`
}

// trainingWindow has the times of the oldest and of the newest row.
type trainingWindow struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// modelMetrics are how good a version was on the rows that were held out of its
// training. A field that has nothing to be counted from is nil.
type modelMetrics struct {
	HoldoutRows      int      `json:"holdout_rows"`
	HoldoutPositives int      `json:"holdout_positives"`
	PRAUC            *float64 `json:"pr_auc,omitempty"`
	ROCAUC           *float64 `json:"roc_auc,omitempty"`
	K                int      `json:"k,omitempty"`
	PrecisionAtK     *float64 `json:"precision_at_k,omitempty"`
	FlagAt           *float64 `json:"flag_at,omitempty"`
	Precision        *float64 `json:"precision,omitempty"`
	Recall           *float64 `json:"recall,omitempty"`
	FlagRate         *float64 `json:"flag_rate,omitempty"`
	// ScoreQuantiles are p50, p90 and p99 of the calibrated scores.
	ScoreQuantiles map[string]float64 `json:"score_quantiles,omitempty"`
	// Importance is the share of the gain of every feature, for gbdt.
	Importance map[string]float64 `json:"importance,omitempty"`
}

// Range is what was usual for a feature in the training of a model.
type Range struct {
	P01, P50, P99 float64
}

// scorer is a version that is ready to score. Nothing changes it.
type scorer struct {
	Scorer
	// typical are the usual ranges in the order of the vector, nil when the
	// bundle has none.
	typical []Range
}

// bundle is a bundle on its way through the check.
type bundle struct {
	manifest manifest
	weights  json.RawMessage
}

// parseBundle is the first step: the file is JSON of the format, and what a
// bundle must have is there. A file over the limit is not looked into; 0 sets no
// limit.
func parseBundle(data []byte, limit int) (*bundle, error) {
	if limit > 0 && len(data) > limit {
		return nil, fmt.Errorf("format: the bundle has %d bytes, the limit is %d", len(data), limit)
	}
	var file bundleFile
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("format: %w", withoutValue(err))
	}
	if absent(file.Manifest) {
		return nil, errors.New("format: manifest is missing")
	}
	b := &bundle{weights: file.Model}
	m := &b.manifest
	if err := json.Unmarshal(file.Manifest, m); err != nil {
		return nil, fmt.Errorf("format: manifest: %w", withoutValue(err))
	}
	if m.Format != bundleFormat {
		return nil, fmt.Errorf("format: manifest.format is not %s", bundleFormat)
	}
	for _, field := range []struct {
		name    string
		missing bool
	}{
		{"manifest.name", m.Name == ""},
		{"manifest.version", m.Version == ""},
		{"manifest.algo", m.Algo == ""},
		{"manifest.pipeline", m.Pipeline == ""},
		{"manifest.schema_hash", m.SchemaHash == ""},
		{"manifest.features", m.Features == nil},
		{"manifest.calibration.kind", m.Calibration.Kind == ""},
		{"manifest.selfcheck.vectors", absent(m.Selfcheck.Vectors)},
		{"model", absent(b.weights)},
	} {
		if field.missing {
			return nil, fmt.Errorf("format: %s is missing", field.name)
		}
	}
	if !versionPattern.MatchString(m.Version) {
		return nil, fmt.Errorf("format: manifest.version does not match %s", versionPattern)
	}
	if !slices.Contains(bundleAlgorithms, m.Algo) {
		return nil, fmt.Errorf("format: manifest.algo is not one of %q", bundleAlgorithms)
	}
	return b, nil
}

// bundleAlgorithms are the algorithms a version may have.
var bundleAlgorithms = []string{config.AlgoIForest, config.AlgoGBDT, config.AlgoRemote}

func absent(value json.RawMessage) bool {
	return len(value) == 0 || string(value) == "null"
}

// fits is the second step: the bundle is made for the pipeline as it is now, and
// its version is a new one.
func (b *bundle) fits(p *Pipeline, taken func(version string) bool) error {
	m := &b.manifest
	switch {
	case m.Pipeline != p.Name:
		return fmt.Errorf("schema: manifest.pipeline is not %s", p.Name)
	case m.SchemaHash != p.SchemaHash:
		return fmt.Errorf("schema: manifest.schema_hash is not %s, the one of the pipeline now", p.SchemaHash)
	case len(m.Features) != len(p.Features):
		return fmt.Errorf("schema: manifest.features has %d names, the pipeline has %d features", len(m.Features), len(p.Features))
	case taken(m.Version):
		return errors.New("schema: manifest.version: the pipeline has this version already")
	}
	for i, name := range p.Features {
		if m.Features[i] != name {
			return fmt.Errorf("schema: manifest.features: feature %d is not %s", i, name)
		}
	}
	return nil
}

// build is the third step: the weights are safe to score by, and so is the rest
// of what a score is made of. No tree is walked before its structure is checked.
func (b *bundle) build(timeout time.Duration, workers int) (*scorer, error) {
	m := &b.manifest
	if err := m.Calibration.check(); err != nil {
		return nil, fmt.Errorf("structure: manifest.calibration: %w", err)
	}
	typical, err := m.typical()
	if err != nil {
		return nil, fmt.Errorf("structure: manifest.feature_stats: %w", err)
	}
	built := &scorer{typical: typical}
	features := len(m.Features)
	switch m.Algo {
	case config.AlgoIForest:
		forest, err := readForest(b.weights, features)
		if err != nil {
			return nil, fmt.Errorf("structure: model: %w", err)
		}
		built.Scorer = &forestScorer{forest: forest, features: features, calibration: m.Calibration}
	case config.AlgoGBDT:
		trees, err := readGBDT(b.weights, features)
		if err != nil {
			return nil, fmt.Errorf("structure: model: %w", err)
		}
		built.Scorer = &gbdtScorer{model: trees, features: features, calibration: m.Calibration}
	case config.AlgoRemote:
		var at service
		if err := json.Unmarshal(b.weights, &at); err != nil {
			return nil, fmt.Errorf("structure: model: %w", withoutValue(err))
		}
		if err := at.check(); err != nil {
			return nil, fmt.Errorf("structure: %w", err)
		}
		if built.Scorer, err = newRemote(&at, features, m.Calibration, timeout, workers); err != nil {
			return nil, fmt.Errorf("structure: %w", err)
		}
	}
	return built, nil
}

// typical returns the usual ranges in the order of the vector. A bundle has them
// for every feature or for none.
func (m *manifest) typical() ([]Range, error) {
	if len(m.FeatureStats) == 0 {
		return nil, nil
	}
	ranges := make([]Range, len(m.Features))
	for i, name := range m.Features {
		stats, ok := m.FeatureStats[name]
		if !ok {
			return nil, fmt.Errorf("feature %d is missing", i)
		}
		last := math.Inf(-1)
		for _, quantile := range []*float64{stats.P01, stats.P25, stats.P50, stats.P75, stats.P99} {
			if quantile == nil {
				return nil, fmt.Errorf("feature %d has not all of p01, p25, p50, p75 and p99", i)
			}
			if *quantile < last {
				return nil, fmt.Errorf("feature %d: the quantiles decrease", i)
			}
			last = *quantile
		}
		ranges[i] = Range{P01: *stats.P01, P50: *stats.P50, P99: *stats.P99}
	}
	return ranges, nil
}

func readForest(weights json.RawMessage, features int) (*iforest.Forest, error) {
	var head struct {
		Sample int             `json:"sample"`
		Trees  json.RawMessage `json:"trees"`
	}
	if err := json.Unmarshal(weights, &head); err != nil {
		return nil, withoutValue(err)
	}
	forest := &iforest.Forest{Sample: head.Sample}
	err := decodeList(head.Trees, "trees", "tree", func(tree *iforest.Tree) error {
		forest.Trees = append(forest.Trees, *tree)
		return tree.Validate(features)
	})
	if err != nil {
		return nil, err
	}
	return forest, forest.Validate(features)
}

func readGBDT(weights json.RawMessage, features int) (*gbdt.Model, error) {
	var head struct {
		Objective string          `json:"objective"`
		Base      float64         `json:"base"`
		Trees     json.RawMessage `json:"trees"`
	}
	if err := json.Unmarshal(weights, &head); err != nil {
		return nil, withoutValue(err)
	}
	model := &gbdt.Model{Objective: head.Objective, Base: head.Base}
	err := decodeList(head.Trees, "trees", "tree", func(tree *gbdt.Tree) error {
		model.Trees = append(model.Trees, *tree)
		return tree.Validate(features)
	})
	if err != nil {
		return nil, err
	}
	return model, model.Validate(features)
}

// decodeList reads a list and gives add every item. The first bad item ends it: an
// empty tree is two bytes of a file and a hundred in memory, so a list of them read
// whole would take gigabytes.
func decodeList[T any](list json.RawMessage, name, item string, add func(*T) error) error {
	decoder := json.NewDecoder(bytes.NewReader(list))
	if start, err := decoder.Token(); err != nil || start != json.Delim('[') {
		return fmt.Errorf("%s is not a list", name)
	}
	for place := 0; decoder.More(); place++ {
		value := new(T)
		if err := decoder.Decode(value); err != nil {
			return fmt.Errorf("%s %d: %w", item, place, withoutValue(err))
		}
		if err := add(value); err != nil {
			return fmt.Errorf("%s %d: %w", item, place, err)
		}
	}
	return nil
}

// selfcheck is the fourth step: this build of the engine gives the scores the
// trainer has got. An external model is called for every vector.
func (b *bundle) selfcheck(ctx context.Context, by *scorer) error {
	m := &b.manifest
	tolerance := defaultTolerance
	if m.Selfcheck.Tolerance != nil {
		tolerance = *m.Selfcheck.Tolerance
	}
	if tolerance < 0 {
		return errors.New("selfcheck: tolerance is below zero")
	}
	vectors := 0
	err := decodeList(m.Selfcheck.Vectors, "vectors", "vector", func(v *checkVector) error {
		if vectors++; vectors > maxSelfcheck {
			return fmt.Errorf("a bundle has %d vectors at most", maxSelfcheck)
		}
		// The check may be long, and the one who waits for it may be gone.
		if err := ctx.Err(); err != nil {
			return err
		}
		return v.check(ctx, by, len(m.Features), tolerance)
	})
	if err != nil {
		return fmt.Errorf("selfcheck: %w", err)
	}
	if vectors == 0 {
		return errors.New("selfcheck: there are no vectors")
	}
	return nil
}

func (v *checkVector) check(ctx context.Context, by *scorer, features int, tolerance float64) error {
	if len(v.X) != features {
		return fmt.Errorf("x has %d values, the model has %d features", len(v.X), features)
	}
	if v.Raw == nil || v.Calibrated == nil {
		return errors.New("raw or calibrated is missing")
	}
	got, err := by.Score(ctx, v.X)
	if err != nil {
		return err
	}
	for _, score := range []struct {
		name      string
		got, want float64
	}{{"raw", got.Raw, *v.Raw}, {"calibrated", got.Calibrated, *v.Calibrated}} {
		if math.Abs(score.got-score.want) > tolerance {
			return fmt.Errorf("%s %v, want %v", score.name, score.got, score.want)
		}
	}
	return nil
}

// withoutValue tells what is wrong with JSON that comes from outside. The errors
// of encoding/json cite pieces of it.
func withoutValue(err error) error {
	var syntax *json.SyntaxError
	var kind *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax):
		return fmt.Errorf("not JSON from byte %d on", syntax.Offset)
	case errors.As(err, &kind) && kind.Field != "":
		return fmt.Errorf("the field %s has a value of a wrong type", kind.Field)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("the text is cut off")
	}
	return errors.New("not an object with the fields it must have")
}

// bundleKey is the key of the bytes of a bundle.
func bundleKey(pipeline, version string) []byte {
	return store.Key(store.PrefixBundle, pipeline, version)
}
