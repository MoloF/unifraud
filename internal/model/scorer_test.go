package model

import (
	"math"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/ml/gbdt"
	"github.com/MoloF/unifraud/internal/store"
)

func TestMemberScore_wrongLength(t *testing.T) {
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		b := newBench(t, usual(t))
		if err := b.upload(bundleOf(t, b.pipeline(), "v1", algo)); err != nil {
			t.Fatal(err)
		}
		for _, x := range [][]float64{nil, {1}, {1, 2, 3}} {
			if scored := b.models.Set().Members[0].Score(t.Context(), x); scored != (Scored{Failure: FailureSchema}) {
				t.Errorf("%s: a vector of %d values gives %+v, want %s", algo, len(x), scored, FailureSchema)
			}
		}
	}
}

// The sum of the leaves may leave the range of numbers, though every one of them is in it.
func TestMemberScore_notFinite(t *testing.T) {
	leaf := func(value float64) gbdt.Tree {
		return gbdt.Tree{Feature: []int{-1}, Threshold: []float64{0}, Left: []int{0}, Right: []int{0}, Value: []float64{value}}
	}
	model := &gbdt.Model{Objective: gbdt.Logloss, Trees: []gbdt.Tree{leaf(math.MaxFloat64), leaf(math.MaxFloat64), leaf(-math.MaxFloat64)}}
	if err := model.Validate(1); err != nil {
		t.Fatal(err)
	}
	for trees, want := range map[int]Scored{2: {Result: Result{Raw: 1, Calibrated: 1}}, 3: {Result: Result{Raw: 1, Calibrated: 1}}} {
		part := &gbdt.Model{Trees: model.Trees[:trees]}
		member := Member{scorer: &scorer{Scorer: &gbdtScorer{model: part, features: 1, calibration: calibration{Kind: calibrationIdentity}}}}
		if scored := member.Score(t.Context(), []float64{0}); scored != want {
			t.Errorf("%d trees give %+v, want %+v", trees, scored, want)
		}
	}
	member := Member{scorer: &scorer{Scorer: &gbdtScorer{model: &gbdt.Model{Base: math.NaN()}, features: 1, calibration: calibration{Kind: calibrationIdentity}}}}
	if scored := member.Score(t.Context(), []float64{0}); scored != (Scored{Failure: failureError}) {
		t.Errorf("a score that is not a number gives %+v, want %s", scored, failureError)
	}
}

func TestMemberScore_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	b := newBench(t, usual(t))
	for version, algo := range map[string]string{"v1": config.AlgoIForest, "v2": config.AlgoGBDT} {
		if err := b.upload(bundleOf(t, b.pipeline(), version, algo)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, x := t.Context(), []float64{3, 30}
	members := b.models.Set().Members
	if len(members) != 2 {
		t.Fatalf("the set has %d members, want 2", len(members))
	}
	if allocations := testing.AllocsPerRun(1000, func() {
		for i := range members {
			if scored := members[i].Score(ctx, x); scored.Failure != "" {
				t.Fatal(scored.Failure)
			}
		}
	}); allocations != 0 {
		t.Errorf("a vector costs %v allocations, want none", allocations)
	}
}

// A decision the reservoir lets go must cost no allocation: on a stream that has run for
// long nearly every one is such.
func TestModelsAdd_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	b := newBench(t, usual(t))
	if err := b.upload(bundleOf(t, b.pipeline(), "v1", config.AlgoIForest)); err != nil {
		t.Fatal(err)
	}
	b.decide(stream(1)...)
	b.models.reservoir.counts.seen = 1 << 50
	b.apply(func(writes *store.Batch) error {
		d := stream(1)[0]
		d.Scores = []Scored{{Result: Result{Raw: 0.5, Calibrated: 0.5}}}
		if err := b.models.Add(writes, &d); err != nil {
			return err
		}
		if allocations := testing.AllocsPerRun(1000, func() {
			if err := b.models.Add(writes, &d); err != nil {
				t.Fatal(err)
			}
		}); allocations != 0 {
			t.Errorf("a decision costs %v allocations, want none", allocations)
		}
		return b.models.Put(writes)
	})
}
