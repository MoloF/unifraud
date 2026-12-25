package gbdt

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// usual are the parameters a pipeline has by default.
var usual = Params{
	Trees: 200, Depth: 4, LearningRate: 0.1, MinLeaf: 20, Lambda: 1, Subsample: 0.8, Colsample: 0.8,
	Bins: 64, MaxPosWeight: 50, EarlyStop: 20, Seed: 1,
}

// The first tree of a few rows is counted by hand from the formulas of the
// gain, the leaf, the weight and the base.
func TestTrain_firstTree(t *testing.T) {
	for _, tt := range []struct {
		name         string
		positive     []bool
		minLeaf      int
		maxPosWeight float64
		base         float64
		threshold    float64
		left, right  float64
	}{
		// p = 0.5, g = 0.5 and -0.5, h = 0.25.
		{"equal classes", []bool{false, false, true, true}, 1, 50, 0, 2, -0.1 / 1.5, 0.1 / 1.5},
		// w = 3 makes the classes equal; the positive row has g = -1.5 and
		// h = 0.75, as much as the three others.
		{"rare positive rows", []bool{false, false, false, true}, 1, 50, 0, 3, -0.15 / 1.75, 0.15 / 1.75},
		// w = 2, p = 0.4; g = 0.4 and -1.2, h = 0.24 and 0.48.
		{"ceiling of the weight", []bool{false, false, false, true}, 1, 2, math.Log(2.0 / 3), 3, -0.12 / 1.72, 0.12 / 1.48},
		{"fewest rows of a leaf", []bool{false, false, false, true}, 2, 2, math.Log(2.0 / 3), 2, -0.08 / 1.48, 0.08 / 1.72},
	} {
		t.Run(tt.name, func(t *testing.T) {
			train := Set{Rows: [][]float64{{0}, {1}, {2}, {3}}, Positive: tt.positive}
			model, importance, err := Train(t.Context(), train, Set{}, Params{
				Trees: 1, Depth: 1, LearningRate: 0.1, MinLeaf: tt.minLeaf, Lambda: 1, Subsample: 1, Colsample: 1,
				Bins: 64, MaxPosWeight: tt.maxPosWeight, EarlyStop: 1, Seed: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(model.Base-tt.base) > 1e-15 {
				t.Errorf("the base is %v, want %v", model.Base, tt.base)
			}
			tree := model.Trees[0]
			if !slices.Equal(tree.Feature, []int{0, -1, -1}) || tree.Threshold[0] != tt.threshold {
				t.Fatalf("the tree is %+v, want one cut at %v", tree, tt.threshold)
			}
			if math.Abs(tree.Value[1]-tt.left) > 1e-15 || math.Abs(tree.Value[2]-tt.right) > 1e-15 {
				t.Errorf("the leaves are %v and %v, want %v and %v", tree.Value[1], tree.Value[2], tt.left, tt.right)
			}
			if !slices.Equal(importance, []float64{1}) {
				t.Errorf("the importance is %v, want all of it in the only feature", importance)
			}
		})
	}
}

// Two trainings at once show both that the seed decides everything and that
// they share nothing but the rows, which stay as they were.
func TestTrain_repeats(t *testing.T) {
	sets := func() (Set, Set) {
		rng := rand.New(rand.NewPCG(3, 0))
		return noisySet(rng, 2000, 6), noisySet(rng, 500, 6)
	}
	train, valid := sets()
	texts := make([][]byte, 2)
	var wait sync.WaitGroup
	for i := range texts {
		wait.Go(func() {
			model, importance, err := Train(t.Context(), train, valid, usual)
			if err != nil {
				t.Error(err)
				return
			}
			if texts[i], err = json.Marshal([]any{model, importance}); err != nil {
				t.Error(err)
			}
		})
	}
	wait.Wait()
	if t.Failed() {
		return
	}
	if !bytes.Equal(texts[0], texts[1]) {
		t.Error("two trainings with one seed gave different models")
	}
	if wantTrain, wantValid := sets(); !reflect.DeepEqual(train, wantTrain) || !reflect.DeepEqual(valid, wantValid) {
		t.Error("the training changed its sets")
	}
	other := usual
	other.Seed = 2
	model, importance, err := Train(t.Context(), train, valid, other)
	if err != nil {
		t.Fatal(err)
	}
	text, err := json.Marshal([]any{model, importance})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(text, texts[0]) {
		t.Error("another seed gave the same model")
	}
}

// exclusiveOr is rows whose label is positive when the signs of the first two
// features differ: neither of them tells anything alone.
func exclusiveOr(rng *rand.Rand, count, features int) Set {
	set := Set{Rows: make([][]float64, count), Positive: make([]bool, count)}
	for i := range set.Rows {
		row := make([]float64, features)
		for feature := range row {
			row[feature] = rng.NormFloat64()
		}
		set.Rows[i] = row
		set.Positive[i] = (row[0] > 0) != (row[1] > 0)
	}
	return set
}

func TestTrain_exclusiveOr(t *testing.T) {
	for _, tt := range []struct {
		name       string
		features   int
		validation bool
	}{
		{"two features", 2, false},
		{"two features with a validation set", 2, true},
		{"three more features of noise", 5, false},
		{"three more features of noise with a validation set", 5, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(4, 0))
			train, held := exclusiveOr(rng, 4000, tt.features), exclusiveOr(rng, 1500, tt.features)
			var valid Set
			if tt.validation {
				valid = exclusiveOr(rng, 1000, tt.features)
			}
			model, _, err := Train(t.Context(), train, valid, usual)
			if err != nil {
				t.Fatal(err)
			}
			got := rocAUC(model, held)
			t.Logf("ROC-AUC %.4f, %d trees", got, len(model.Trees))
			if got < 0.95 {
				t.Errorf("ROC-AUC of the held out rows is %v, want 0.95 or more", got)
			}
		})
	}
}

// rocAUC is the share of the pairs of a positive and a negative row that the
// model puts in the right order.
func rocAUC(model *Model, set Set) float64 {
	scores := make([]float64, len(set.Rows))
	for i, row := range set.Rows {
		scores[i] = model.Score(row)
	}
	won, pairs := 0.0, 0.0
	for i := range scores {
		for j := range scores {
			if !set.Positive[i] || set.Positive[j] {
				continue
			}
			pairs++
			switch {
			case scores[i] > scores[j]:
				won++
			case scores[i] == scores[j]:
				won += 0.5
			}
		}
	}
	return won / pairs
}

// countdown is a context that is canceled after it was looked at a number of
// times.
type countdown struct {
	context.Context
	left int
}

func (c *countdown) Err() error {
	if c.left == 0 {
		return context.Canceled
	}
	c.left--
	return nil
}

func TestTrain_earlyStop(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 0))
	train, valid := noisySet(rng, 1000, 6), noisySet(rng, 500, 6)
	full, _, err := Train(t.Context(), train, Set{}, usual)
	if err != nil {
		t.Fatal(err)
	}
	if len(full.Trees) != usual.Trees {
		t.Fatalf("%d trees without a validation set, want %d", len(full.Trees), usual.Trees)
	}
	// The validation set takes no part in the growing, so the model with it is
	// a beginning of the full one: the one the loss, counted here by its
	// definition, was the lowest at.
	negatives := len(train.Positive) - trueCount(train.Positive)
	weight := min(float64(negatives)/float64(trueCount(train.Positive)), usual.MaxPosWeight)
	best, lowest := 0, math.Inf(1)
	for trees := 1; trees <= usual.Trees && trees-best <= usual.EarlyStop; trees++ {
		beginning := Model{Objective: Logloss, Base: full.Base, Trees: full.Trees[:trees]}
		loss := 0.0
		for i, row := range valid.Rows {
			if valid.Positive[i] {
				loss -= weight * math.Log(beginning.Score(row))
			} else {
				loss -= math.Log(1 - beginning.Score(row))
			}
		}
		if loss < lowest {
			best, lowest = trees, loss
		}
	}
	if best <= 1 || best+usual.EarlyStop >= usual.Trees {
		t.Fatalf("the lowest loss is at the tree %d: the set does not show the stop", best)
	}

	// The context lets exactly as many trees be built as the stop needs.
	model, _, err := Train(&countdown{Context: t.Context(), left: best + usual.EarlyStop}, train, valid, usual)
	if err != nil {
		t.Fatalf("the training went on past the stop: %v", err)
	}
	if !reflect.DeepEqual(model.Trees, full.Trees[:best]) {
		t.Errorf("the model has %d trees, want the first %d of the full one", len(model.Trees), best)
	}

	// The last tree allowed comes before the stop: what follows the best one
	// is still cut off.
	short := usual
	short.Trees = best + 5
	model, _, err = Train(t.Context(), train, valid, short)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(model.Trees, full.Trees[:best]) {
		t.Errorf("the model of %d trees at most has %d, want the first %d of the full one", short.Trees, len(model.Trees), best)
	}
}

func trueCount(positive []bool) int {
	count := 0
	for _, is := range positive {
		if is {
			count++
		}
	}
	return count
}

func TestTrain_canceled(t *testing.T) {
	train := noisySet(rand.New(rand.NewPCG(6, 0)), 500, 3)
	model, _, err := Train(&countdown{Context: t.Context(), left: 3}, train, Set{}, usual)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("the error is %v, want the one of the context", err)
	}
	if model != nil {
		t.Error("a canceled training gave a model")
	}
}

func TestTrain_shape(t *testing.T) {
	train := noisySet(rand.New(rand.NewPCG(7, 0)), 1000, 7)
	params := usual
	params.Trees, params.Subsample, params.Colsample = 30, 1, 0.3
	model, _, err := Train(t.Context(), train, Set{}, params)
	if err != nil {
		t.Fatal(err)
	}
	if err := model.Validate(7); err != nil {
		t.Fatalf("the trained model is rejected: %v", err)
	}
	for i, tree := range model.Trees {
		depths, rows := make([]int, len(tree.Feature)), make([]int, len(tree.Feature))
		used := map[int]bool{}
		for node, feature := range tree.Feature {
			if feature >= 0 {
				depths[tree.Left[node]], depths[tree.Right[node]] = depths[node]+1, depths[node]+1
				used[feature] = true
			}
		}
		for _, row := range train.Rows {
			node := 0
			for tree.Feature[node] >= 0 {
				if row[tree.Feature[node]] < tree.Threshold[node] {
					node = tree.Left[node]
				} else {
					node = tree.Right[node]
				}
			}
			rows[node]++
		}
		for node, feature := range tree.Feature {
			if feature < 0 && (rows[node] < params.MinLeaf || depths[node] > params.Depth) {
				t.Fatalf("tree %d: the leaf %d has %d rows at the depth %d", i, node, rows[node], depths[node])
			}
		}
		// 0.3 of 7 features rounded up.
		if len(used) > 3 {
			t.Fatalf("tree %d cuts by %d features, want 3 at most", i, len(used))
		}
	}
}

func TestTrain_constantFeatures(t *testing.T) {
	train := noisySet(rand.New(rand.NewPCG(8, 0)), 500, 3)
	for _, row := range train.Rows {
		row[1] = 42
	}
	model, importance, err := Train(t.Context(), train, Set{}, usual)
	if err != nil {
		t.Fatal(err)
	}
	for i, tree := range model.Trees {
		if slices.Contains(tree.Feature, 1) {
			t.Fatalf("tree %d cuts by a feature that is the same in every row", i)
		}
	}
	if importance[1] != 0 {
		t.Errorf("the importance of a feature without cuts is %v", importance[1])
	}

	for _, row := range train.Rows {
		clear(row)
	}
	model, importance, err = Train(t.Context(), train, Set{}, usual)
	if err != nil {
		t.Fatal(err)
	}
	if err := model.Validate(3); err != nil {
		t.Fatalf("the model of rows that are all the same is rejected: %v", err)
	}
	if len(model.Trees) != usual.Trees {
		t.Errorf("%d trees, want %d", len(model.Trees), usual.Trees)
	}
	for i, tree := range model.Trees {
		if len(tree.Feature) != 1 {
			t.Fatalf("tree %d has %d nodes, want a single leaf", i, len(tree.Feature))
		}
	}
	if !slices.Equal(importance, make([]float64, 3)) {
		t.Errorf("the importance is %v, want zeros", importance)
	}
}

// Most rows have zero in the feature and the rest have a value of their own
// each, so all the plain quantiles of it are zero.
func TestTrain_rareValues(t *testing.T) {
	rng := rand.New(rand.NewPCG(10, 0))
	train := Set{Rows: make([][]float64, 20000), Positive: make([]bool, 20000)}
	for i := range train.Rows {
		train.Rows[i] = []float64{rng.NormFloat64(), 0}
		if i%200 == 0 {
			train.Rows[i][1] = 1 + rng.Float64()
			train.Positive[i] = true
		}
	}
	model, importance, err := Train(t.Context(), train, Set{}, usual)
	if err != nil {
		t.Fatal(err)
	}
	usualRow, rareRow := model.Score([]float64{0, 0}), model.Score([]float64{0, 1.5})
	if usualRow > 0.05 || rareRow < 0.95 {
		t.Errorf("the scores are %v without the value and %v with it", usualRow, rareRow)
	}
	if importance[1] < 0.95 {
		t.Errorf("the importance is %v, want nearly all of it in the second feature", importance)
	}
}

func TestTrain_importance(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 0))
	train, valid := exclusiveOr(rng, 3000, 4), exclusiveOr(rng, 1000, 4)
	_, importance, err := Train(t.Context(), train, valid, usual)
	if err != nil {
		t.Fatal(err)
	}
	total := 0.0
	for _, share := range importance {
		total += share
	}
	if math.Abs(total-1) > 1e-12 {
		t.Errorf("the shares %v add up to %v, want 1", importance, total)
	}
	if signal := importance[0] + importance[1]; signal < 0.8 {
		t.Errorf("the shares are %v, want most of them in the first two features", importance)
	}
}

// Whatever a checked config and finite rows are, the model is one its own
// check accepts.
func TestTrain_hardInput(t *testing.T) {
	huge := Set{Rows: [][]float64{{-math.MaxFloat64}, {math.MaxFloat64}, {0}, {math.SmallestNonzeroFloat64}}, Positive: []bool{true, false, true, false}}
	// One row can not be told from the rows of the other class.
	mixed := Set{Rows: make([][]float64, 200), Positive: make([]bool, 200)}
	for i := range mixed.Rows {
		mixed.Rows[i] = []float64{float64(i % 2)}
		mixed.Positive[i] = i%2 == 0 || i == 1
	}
	small := Params{Trees: 50, Depth: 4, LearningRate: 0.1, MinLeaf: 1, Subsample: 1, Colsample: 1, Bins: 2, MaxPosWeight: 50, EarlyStop: 5, Seed: 1}
	for _, tt := range []struct {
		name   string
		set    Set
		change func(p *Params)
	}{
		{"ends of the range of numbers", huge, func(p *Params) { p.Lambda = 1 }},
		{"no lambda", mixed, func(*Params) {}},
		{"no lambda until the model is sure of every row", huge, func(p *Params) { p.Trees, p.LearningRate, p.Bins = 2000, 1, 64 }},
		{"steps too long", mixed, func(p *Params) { p.Trees, p.LearningRate = 500, 1e300 }},
		{"depth and bins without a limit", mixed, func(p *Params) { p.Depth, p.Bins, p.Lambda = math.MaxInt, math.MaxInt, 1 }},
		{"weight without a limit", mixed, func(p *Params) { p.MaxPosWeight = math.MaxFloat64 }},
		{"smallest shares", mixed, func(p *Params) { p.Subsample, p.Colsample = 1e-300, 1e-300 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			params := small
			tt.change(&params)
			for _, valid := range []Set{{}, tt.set} {
				model, importance, err := Train(t.Context(), tt.set, valid, params)
				if err != nil {
					t.Fatal(err)
				}
				if err := model.Validate(1); err != nil {
					t.Fatalf("the trained model is rejected: %v", err)
				}
				for _, row := range tt.set.Rows {
					if score := model.Score(row); !(score >= 0 && score <= 1) {
						t.Fatalf("the score of %v is %v", row, score)
					}
				}
				if !finite(importance[0]) {
					t.Errorf("the importance is %v", importance)
				}
			}
		})
	}
}

func TestTrain_badSets(t *testing.T) {
	sound := Set{Rows: [][]float64{{1, 2}, {3, 4}}, Positive: []bool{true, false}}
	for _, tt := range []struct {
		name         string
		train, valid Set
		want         string
	}{
		{"no rows", Set{}, Set{}, "0 training rows"},
		{"one row", Set{Rows: [][]float64{{1}}, Positive: []bool{true}}, Set{}, "1 training rows"},
		{"no positive rows", Set{Rows: sound.Rows, Positive: []bool{false, false}}, Set{}, "0 positive and 2 negative"},
		{"no negative rows", Set{Rows: sound.Rows, Positive: []bool{true, true}}, Set{}, "2 positive and 0 negative"},
		{"fewer labels than rows", Set{Rows: sound.Rows, Positive: []bool{true}}, Set{}, "training set: 2 rows and 1 labels"},
		{"short row", Set{Rows: [][]float64{{1, 2}, {3}}, Positive: sound.Positive}, Set{}, "training set: row 1 has 1 features"},
		{"NaN", Set{Rows: [][]float64{{1, 2}, {3, math.NaN()}}, Positive: sound.Positive}, Set{}, "training set: row 1: feature 1"},
		{"validation set of other features", sound, Set{Rows: [][]float64{{1}}, Positive: []bool{true}}, "validation set: row 0 has 1 features"},
		{"validation set with infinity", sound, Set{Rows: [][]float64{{1, math.Inf(1)}}, Positive: []bool{true}}, "validation set: row 0: feature 1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := Train(t.Context(), tt.train, tt.valid, usual)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the error is %v, want it to name %q", err, tt.want)
			}
		})
	}
}

func TestPick(t *testing.T) {
	rng := rand.New(rand.NewPCG(12, 0))
	for _, tt := range []struct {
		name  string
		count int
		share float64
		want  int
	}{
		{"all", 10, 1, 10},
		{"rounded up", 7, 0.3, 3},
		{"at least one", 1000, 1e-9, 1},
		{"of nothing", 0, 0.8, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			picked := pick(rng, tt.count, tt.share)
			if len(picked) != tt.want {
				t.Fatalf("%d of %d picked, want %d", len(picked), tt.count, tt.want)
			}
			for i, number := range picked {
				if number < 0 || int(number) >= tt.count || (i > 0 && number <= picked[i-1]) {
					t.Fatalf("picked %v, want different numbers in ascending order", picked)
				}
			}
		})
	}
	// Every number has the same chance: 0.4 of 20000 tries, within five
	// standard deviations.
	times := make([]int, 10)
	for range 20000 {
		for _, number := range pick(rng, len(times), 0.4) {
			times[number]++
		}
	}
	for number, got := range times {
		if got < 7650 || got > 8350 {
			t.Errorf("the number %d was picked %d times of 20000, want about 8000", number, got)
		}
	}
}

// The number of trees is not bounded by the config, so the memory of a model is
// bounded by the caller.
func TestTrain_maxNodes(t *testing.T) {
	train := noisySet(rand.New(rand.NewPCG(9, 0)), 500, 3)
	params := usual
	params.Trees = 10
	model, _, err := Train(t.Context(), train, Set{}, params)
	if err != nil {
		t.Fatal(err)
	}
	nodes := 0
	for _, tree := range model.Trees {
		nodes += len(tree.Feature)
	}

	params.MaxNodes = nodes
	if _, _, err := Train(t.Context(), train, Set{}, params); err != nil {
		t.Errorf("a model at the limit gave the error: %v", err)
	}
	params.MaxNodes = nodes - 1
	params.Trees = 1 << 60
	model, _, err = Train(t.Context(), train, Set{}, params)
	if model != nil || err == nil || !strings.Contains(err.Error(), "the first 10 trees") {
		t.Errorf("the model over the limit is %v with the error %v, want none and an error with the number of trees", model != nil, err)
	}
}
