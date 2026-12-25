package iforest

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

// oneCut is a forest of one tree with one cut: feature 0 at 4.5.
func oneCut() *Forest {
	return &Forest{Sample: 256, Trees: []Tree{{
		Feature:   []int{0, -1, -1},
		Threshold: []float64{4.5, 0, 0},
		Left:      []int{1, 0, 0},
		Right:     []int{2, 0, 0},
		Size:      []int{0, 3, 1},
	}}}
}

func TestForestScore(t *testing.T) {
	// 2^(-(1+c(3))/c(256)) and 2^(-1/c(256)), counted apart from this code.
	const left, right = 0.8612683538985646, 0.9345794551089786
	for _, tt := range []struct {
		name string
		x    []float64
		want float64
	}{
		{"below the threshold", []float64{1}, left},
		{"equal to the threshold", []float64{4.5}, right},
		{"above the threshold", []float64{100}, right},
		{"features past the forest are not read", []float64{1, 7, 7}, left},
		{"no such feature", nil, right},
		{"not a number", []float64{math.NaN()}, right},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := oneCut().Score(tt.x); math.Abs(got-tt.want) > 1e-12 {
				t.Errorf("the score is %v, want %v", got, tt.want)
			}
		})
	}
}

// The JSON is what a bundle keeps, so its names are a contract with the
// trainers outside.
func TestForest_json(t *testing.T) {
	const want = `{"sample":256,"trees":[{"feature":[0,-1,-1],"threshold":[4.5,0,0],"left":[1,0,0],"right":[2,0,0],"size":[0,3,1]}]}`
	got, err := json.Marshal(oneCut())
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Errorf("the forest is\n%s, want\n%s", got, want)
	}
}

func TestForest_roundTrip(t *testing.T) {
	forest, rows := trained(t, 5)
	text, err := json.Marshal(forest)
	if err != nil {
		t.Fatal(err)
	}
	var restored Forest
	if err := json.Unmarshal(text, &restored); err != nil {
		t.Fatal(err)
	}
	if err := restored.Validate(5); err != nil {
		t.Fatalf("the restored forest is rejected: %v", err)
	}
	for i, row := range rows {
		before, after := forest.Score(row), restored.Score(row)
		if math.Float64bits(before) != math.Float64bits(after) {
			t.Fatalf("row %d: the score is %v, %v after the JSON", i, before, after)
		}
	}
}

func TestForestScore_shortVector(t *testing.T) {
	forest, rows := trained(t, 5)
	for length := range 5 {
		if score := forest.Score(rows[0][:length]); !(score > 0 && score <= 1) {
			t.Errorf("the score of %d features of 5 is %v, want a number from 0 to 1", length, score)
		}
	}
}

func TestForestValidate(t *testing.T) {
	const features = 2
	if err := oneCut().Validate(features); err != nil {
		t.Fatalf("a sound forest is rejected: %v", err)
	}
	for _, tt := range []struct {
		name  string
		spoil func(f *Forest, tree *Tree)
		// want is the place and the reason the error must name.
		want string
	}{
		{"no trees", func(f *Forest, _ *Tree) { f.Trees = nil }, "no trees"},
		{"sample of one row", func(f *Forest, _ *Tree) { f.Sample = 1 }, "sample is 1"},
		{"no sample", func(f *Forest, _ *Tree) { f.Sample = 0 }, "sample is 0"},
		{"negative sample", func(f *Forest, _ *Tree) { f.Sample = math.MinInt }, "sample is -"},
		{"tree without nodes", func(_ *Forest, tree *Tree) { *tree = Tree{} }, "tree 0: no nodes"},
		{"second tree is broken", func(f *Forest, _ *Tree) { f.Trees = append(f.Trees, Tree{}) }, "tree 1: no nodes"},
		{"short feature", func(_ *Forest, tree *Tree) { tree.Feature = tree.Feature[:2] }, "tree 0: arrays of different lengths"},
		{"short threshold", func(_ *Forest, tree *Tree) { tree.Threshold = tree.Threshold[:2] }, "tree 0: arrays of different lengths"},
		{"short left", func(_ *Forest, tree *Tree) { tree.Left = tree.Left[:2] }, "tree 0: arrays of different lengths"},
		{"short right", func(_ *Forest, tree *Tree) { tree.Right = nil }, "tree 0: arrays of different lengths"},
		{"long size", func(_ *Forest, tree *Tree) { tree.Size = append(tree.Size, 1) }, "tree 0: arrays of different lengths"},
		{"left child past the tree", func(_ *Forest, tree *Tree) { tree.Left[0] = 3 }, "tree 0: node 0: child 3"},
		{"right child far past the tree", func(_ *Forest, tree *Tree) { tree.Right[0] = math.MaxInt }, "tree 0: node 0: child"},
		{"negative child", func(_ *Forest, tree *Tree) { tree.Left[0] = -1 }, "tree 0: node 0: child -1"},
		{"node is its own child", func(_ *Forest, tree *Tree) { tree.Left[0] = 0 }, "tree 0: node 0: child 0"},
		{"child before its parent", func(_ *Forest, tree *Tree) {
			tree.Feature[1], tree.Left[1], tree.Right[1] = 0, 2, 0
		}, "tree 0: node 1: child 0"},
		{"feature past the schema", func(_ *Forest, tree *Tree) { tree.Feature[0] = features }, "tree 0: node 0: feature 2 of 2"},
		{"feature below a leaf", func(_ *Forest, tree *Tree) { tree.Feature[2] = -2 }, "tree 0: node 2: feature -2"},
		{"NaN in a threshold", func(_ *Forest, tree *Tree) { tree.Threshold[0] = math.NaN() }, "tree 0: node 0: the threshold"},
		{"infinity in a threshold", func(_ *Forest, tree *Tree) { tree.Threshold[0] = math.Inf(1) }, "tree 0: node 0: the threshold"},
		{"infinity in a leaf", func(_ *Forest, tree *Tree) { tree.Threshold[1] = math.Inf(-1) }, "tree 0: node 1: the threshold"},
		{"negative size", func(_ *Forest, tree *Tree) { tree.Size[1] = -3 }, "tree 0: node 1: the size is -3"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			forest := oneCut()
			tt.spoil(forest, &forest.Trees[0])
			err := forest.Validate(features)
			if err == nil {
				t.Fatal("the broken forest passed")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the error is %q, want it to name %q", err, tt.want)
			}
		})
	}
}

// Whatever the JSON is, the check ends without a panic, and a forest that
// passed it scores any vector with a number.
func FuzzForestValidate(f *testing.F) {
	for _, seed := range []string{
		`{"sample":256,"trees":[{"feature":[0,-1,-1],"threshold":[4.5,0,0],"left":[1,0,0],"right":[2,0,0],"size":[0,3,1]}]}`,
		`{"sample":2,"trees":[{"feature":[-1],"threshold":[0],"left":[0],"right":[0],"size":[9223372036854775807]}]}`,
		`{"sample":256,"trees":[{"feature":[0,1,-1],"threshold":[1,1,0],"left":[1,0,0],"right":[2,2,0],"size":[0,0,1]}]}`,
		`{"sample":256,"trees":[{"feature":[0,-1,-1],"threshold":[4.5,0,0],"left":[7,0,0],"right":[-2,0,0],"size":[0,3,1]}]}`,
		`{"sample":256,"trees":[{"feature":[9,-1,-1],"threshold":[4.5,0,0],"left":[1,0,0],"right":[2,0,0],"size":[0,3,1]}]}`,
		`{"sample":256,"trees":[{"feature":[0,-1],"threshold":[4.5],"left":[],"size":null}]}`,
		`{"sample":256,"trees":[{}]}`,
		`{"sample":256,"trees":[]}`,
		`{"sample":0,"trees":null}`,
		`null`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, text []byte) {
		const features = 2
		var forest Forest
		if json.Unmarshal(text, &forest) != nil || forest.Validate(features) != nil {
			return
		}
		for _, x := range [][]float64{nil, {0}, {5, -5}, {math.NaN(), math.Inf(1)}} {
			if score := forest.Score(x); !(score >= 0 && score <= 1) {
				t.Fatalf("the score of %v is %v", x, score)
			}
		}
	})
}

func TestForestScore_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	forest, rows := trained(t, 30)
	if got := testing.AllocsPerRun(1000, func() { forest.Score(rows[0]) }); got != 0 {
		t.Errorf("a score takes %v allocations, want none", got)
	}
}

func BenchmarkForestScore(b *testing.B) {
	forest, rows := trained(b, 30)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		forest.Score(rows[i%len(rows)])
		i++
	}
}

// trained is a forest of the default size with the rows it learned from.
func trained(tb testing.TB, features int) (*Forest, [][]float64) {
	tb.Helper()
	rows := cloud(rand.New(rand.NewPCG(1, 0)), 2000, features)
	forest, err := Train(tb.Context(), rows, usual)
	if err != nil {
		tb.Fatal(err)
	}
	return forest, rows
}
