package iforest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
)

// usual are the parameters a pipeline has by default.
var usual = Params{Trees: 100, Sample: 256, Seed: 1}

// cloud is a dense crowd of rows around zero.
func cloud(rng *rand.Rand, count, features int) [][]float64 {
	rows := make([][]float64, count)
	for i := range rows {
		rows[i] = make([]float64, features)
		for feature := range rows[i] {
			rows[i][feature] = rng.NormFloat64()
		}
	}
	return rows
}

// Two trainings at once show both that the seed decides everything and that
// they share nothing but the rows, which stay as they were.
func TestTrain_repeats(t *testing.T) {
	rows := cloud(rand.New(rand.NewPCG(3, 0)), 1000, 4)
	untouched := cloud(rand.New(rand.NewPCG(3, 0)), 1000, 4)
	texts := make([][]byte, 2)
	var wait sync.WaitGroup
	for i := range texts {
		wait.Go(func() {
			forest, err := Train(t.Context(), rows, usual)
			if err != nil {
				t.Error(err)
				return
			}
			if texts[i], err = json.Marshal(forest); err != nil {
				t.Error(err)
			}
		})
	}
	wait.Wait()
	if t.Failed() {
		return
	}
	if !bytes.Equal(texts[0], texts[1]) {
		t.Error("two trainings with one seed gave different forests")
	}
	for i := range rows {
		if !slices.Equal(rows[i], untouched[i]) {
			t.Fatalf("the training changed row %d", i)
		}
	}
	other := usual
	other.Seed = 2
	forest, err := Train(t.Context(), rows, other)
	if err != nil {
		t.Fatal(err)
	}
	text, err := json.Marshal(forest)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(text, texts[0]) {
		t.Error("another seed gave the same forest")
	}
}

func TestTrain_outliers(t *testing.T) {
	rng := rand.New(rand.NewPCG(4, 0))
	const features, crowd = 5, 5000
	rows := cloud(rng, crowd, features)
	// The outliers are far from the crowd in every feature, each on a side of
	// its own. A row that stands out in one feature of many is isolated no
	// sooner than a corner of the crowd: that is a limit of the algorithm, and
	// not what this test is about.
	outliers := make([][]float64, 20)
	for i := range outliers {
		outliers[i] = make([]float64, features)
		for feature := range outliers[i] {
			outliers[i][feature] = 8 + 7*rng.Float64()
			if rng.IntN(2) == 0 {
				outliers[i][feature] *= -1
			}
		}
	}
	forest, err := Train(t.Context(), append(rows[:crowd:crowd], outliers...), usual)
	if err != nil {
		t.Fatal(err)
	}
	scores := make([]float64, crowd)
	for i, row := range rows {
		scores[i] = forest.Score(row)
	}
	slices.Sort(scores)
	for _, outlier := range outliers {
		score := forest.Score(outlier)
		below, _ := slices.BinarySearch(scores, score)
		if share := float64(below) / crowd; share <= 0.99 {
			t.Errorf("the outlier %v has the score %v, above %v of the crowd, want more than 0.99", outlier, score, share)
		}
	}
}

func TestTrain_shape(t *testing.T) {
	limits := math.MaxFloat64
	for _, tt := range []struct {
		name   string
		rows   [][]float64
		params Params
		sample int
		// depth is the deepest level a leaf may stand at.
		depth int
	}{
		{"sample of the rows", cloud(rand.New(rand.NewPCG(5, 0)), 600, 3), Params{Trees: 20, Sample: 256, Seed: 1}, 256, 8},
		{"sample not a power of two", cloud(rand.New(rand.NewPCG(5, 0)), 600, 3), Params{Trees: 20, Sample: 257, Seed: 1}, 257, 9},
		{"fewer rows than the sample", cloud(rand.New(rand.NewPCG(5, 0)), 100, 3), usual, 100, 7},
		{"two rows", [][]float64{{1}, {2}}, usual, 2, 1},
		{"neighbouring numbers", [][]float64{{1}, {math.Nextafter(1, 2)}}, usual, 2, 1},
		{"ends of the range of numbers", [][]float64{{-limits}, {limits}, {0}}, usual, 3, 2},
		{"one row stands out", [][]float64{{0}, {0}, {0}, {9}}, usual, 4, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			forest, err := Train(t.Context(), tt.rows, tt.params)
			if err != nil {
				t.Fatal(err)
			}
			if forest.Sample != tt.sample || len(forest.Trees) != tt.params.Trees {
				t.Fatalf("%d trees on %d rows, want %d on %d", len(forest.Trees), forest.Sample, tt.params.Trees, tt.sample)
			}
			if err := forest.Validate(len(tt.rows[0])); err != nil {
				t.Fatalf("the trained forest is rejected: %v", err)
			}
			for i, tree := range forest.Trees {
				depths := make([]int, len(tree.Feature))
				rows := 0
				for node, feature := range tree.Feature {
					if feature >= 0 {
						depths[tree.Left[node]], depths[tree.Right[node]] = depths[node]+1, depths[node]+1
						continue
					}
					rows += tree.Size[node]
					if tree.Size[node] == 0 {
						t.Fatalf("tree %d: the leaf %d has no rows", i, node)
					}
					if depths[node] > tt.depth {
						t.Fatalf("tree %d: the leaf %d is at the depth %d, want %d at most", i, node, depths[node], tt.depth)
					}
				}
				if rows != tt.sample {
					t.Fatalf("tree %d: %d rows in the leaves, want %d", i, rows, tt.sample)
				}
			}
		})
	}
}

func TestBetween(t *testing.T) {
	next := math.Nextafter(1, 2)
	for _, tt := range []struct {
		name             string
		low, high, share float64
		want             float64
	}{
		{"share of the way", 2, 10, 0.25, 4},
		{"never the lower end", 2, 10, 0, math.Nextafter(2, 10)},
		{"nothing between the ends", 1, next, 0.3, next},
		{"ends of the range of numbers", -math.MaxFloat64, math.MaxFloat64, 0.5, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := between(tt.low, tt.high, tt.share); got != tt.want {
				t.Errorf("the point is %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTrain_constantFeature(t *testing.T) {
	rows := cloud(rand.New(rand.NewPCG(6, 0)), 500, 3)
	for _, row := range rows {
		row[1] = 42
	}
	forest, err := Train(t.Context(), rows, usual)
	if err != nil {
		t.Fatal(err)
	}
	for i, tree := range forest.Trees {
		if slices.Contains(tree.Feature, 1) {
			t.Fatalf("tree %d cuts by a feature that is the same in every row", i)
		}
	}
}

func TestTrain_sameRows(t *testing.T) {
	rows := make([][]float64, 1000)
	for i := range rows {
		rows[i] = []float64{0, 7}
	}
	forest, err := Train(t.Context(), rows, usual)
	if err != nil {
		t.Fatal(err)
	}
	for i, tree := range forest.Trees {
		if len(tree.Feature) != 1 || tree.Size[0] != usual.Sample {
			t.Fatalf("tree %d has %d nodes, want a single leaf of %d rows", i, len(tree.Feature), usual.Sample)
		}
	}
	if one, other := forest.Score(rows[0]), forest.Score([]float64{1e9, -1e9}); one != other {
		t.Errorf("the scores are %v and %v, want the same", one, other)
	}
}

func TestTrain_badRows(t *testing.T) {
	for _, tt := range []struct {
		name string
		rows [][]float64
		want string
	}{
		{"no rows", nil, "0 rows"},
		{"one row", [][]float64{{1}}, "1 rows"},
		{"short row", [][]float64{{1, 2}, {3, 4}, {5}}, "row 2 has 1 features"},
		{"long row", [][]float64{{1}, {3, 4}}, "row 1 has 2 features"},
		{"NaN", [][]float64{{1, 2}, {3, math.NaN()}}, "row 1: feature 1"},
		{"infinity", [][]float64{{math.Inf(-1), 2}, {3, 4}}, "row 0: feature 0"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Train(t.Context(), tt.rows, usual)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the error is %v, want it to name %q", err, tt.want)
			}
		})
	}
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

func TestTrain_canceled(t *testing.T) {
	rows := cloud(rand.New(rand.NewPCG(7, 0)), 100, 2)
	// The context lets three trees be built out of a hundred.
	ctx := &countdown{Context: t.Context(), left: 3}
	forest, err := Train(ctx, rows, usual)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("the error is %v, want the one of the context", err)
	}
	if forest != nil {
		t.Error("a canceled training gave a forest")
	}
	// A context looked at once per tree lets all the trees be built.
	if _, err := Train(&countdown{Context: t.Context(), left: usual.Trees}, rows, usual); err != nil {
		t.Errorf("the context is looked at more often than once per tree: %v", err)
	}
}

func BenchmarkTrain(b *testing.B) {
	rows := cloud(rand.New(rand.NewPCG(8, 0)), 50000, 30)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Train(b.Context(), rows, usual); err != nil {
			b.Fatal(err)
		}
	}
}

// The number of trees is not bounded by the config, so the memory of a forest is
// bounded by the caller.
func TestTrain_maxNodes(t *testing.T) {
	rows := cloud(rand.New(rand.NewPCG(8, 0)), 300, 3)
	params := usual
	params.Trees = 10
	forest, err := Train(t.Context(), rows, params)
	if err != nil {
		t.Fatal(err)
	}
	nodes := 0
	for _, tree := range forest.Trees {
		nodes += len(tree.Feature)
	}

	params.MaxNodes = nodes
	if _, err := Train(t.Context(), rows, params); err != nil {
		t.Errorf("a forest at the limit gave the error: %v", err)
	}
	params.MaxNodes = nodes - 1
	params.Trees = 1 << 60
	forest, err = Train(t.Context(), rows, params)
	if forest != nil || err == nil || !strings.Contains(err.Error(), "the first 10 trees") {
		t.Errorf("the forest over the limit is %v with the error %v, want none and an error with the number of trees", forest != nil, err)
	}
}
