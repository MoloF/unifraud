package gbdt

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

// oneCut is a model of one tree with one cut: feature 0 at 4.5.
func oneCut() *Model {
	return &Model{Objective: "logloss", Base: -0.5, Trees: []Tree{{
		Feature:   []int{0, -1, -1},
		Threshold: []float64{4.5, 0, 0},
		Left:      []int{1, 0, 0},
		Right:     []int{2, 0, 0},
		Value:     []float64{0, -1.5, 2.5},
	}}}
}

func TestModelScore(t *testing.T) {
	// 1/(1+e^2) and 1/(1+e^-2), counted apart from this code.
	const left, right = 0.11920292202211755, 0.8807970779778823
	for _, tt := range []struct {
		name string
		x    []float64
		want float64
	}{
		{"below the threshold", []float64{1}, left},
		{"equal to the threshold", []float64{4.5}, right},
		{"above the threshold", []float64{100}, right},
		{"features past the model are not read", []float64{1, 7, 7}, left},
		{"no such feature", nil, right},
		{"not a number", []float64{math.NaN()}, right},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := oneCut().Score(tt.x); math.Abs(got-tt.want) > 1e-15 {
				t.Errorf("the score is %v, want %v", got, tt.want)
			}
		})
	}
}

// A sum past the range of numbers is still a probability, never NaN.
func TestModelScore_hugeValues(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value float64
		want  float64
	}{
		{"for", math.MaxFloat64, 1},
		{"against", -math.MaxFloat64, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			leaf := Tree{Feature: []int{-1}, Threshold: []float64{0}, Left: []int{0}, Right: []int{0}, Value: []float64{tt.value}}
			back := leaf
			back.Value = []float64{-tt.value}
			model := &Model{Objective: Logloss, Trees: []Tree{leaf, leaf, back}}
			if err := model.Validate(1); err != nil {
				t.Fatal(err)
			}
			if got := model.Score([]float64{0}); got != tt.want {
				t.Errorf("the score is %v, want %v", got, tt.want)
			}
		})
	}
}

// The JSON is what a bundle keeps, so its names are a contract with the
// trainers outside.
func TestModel_json(t *testing.T) {
	const want = `{"objective":"logloss","base":-0.5,"trees":[{"feature":[0,-1,-1],"threshold":[4.5,0,0],"left":[1,0,0],"right":[2,0,0],"value":[0,-1.5,2.5]}]}`
	got, err := json.Marshal(oneCut())
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Errorf("the model is\n%s, want\n%s", got, want)
	}
}

func TestModel_roundTrip(t *testing.T) {
	model, rows := trained(t)
	text, err := json.Marshal(model)
	if err != nil {
		t.Fatal(err)
	}
	var restored Model
	if err := json.Unmarshal(text, &restored); err != nil {
		t.Fatal(err)
	}
	if err := restored.Validate(len(rows[0])); err != nil {
		t.Fatalf("the restored model is rejected: %v", err)
	}
	for i, row := range rows {
		before, after := model.Score(row), restored.Score(row)
		if math.Float64bits(before) != math.Float64bits(after) {
			t.Fatalf("row %d: the score is %v, %v after the JSON", i, before, after)
		}
	}
}

func TestModelScore_shortVector(t *testing.T) {
	model, rows := trained(t)
	for length := range rows[0] {
		if score := model.Score(rows[0][:length]); !(score >= 0 && score <= 1) {
			t.Errorf("the score of %d features of %d is %v, want a number from 0 to 1", length, len(rows[0]), score)
		}
	}
}

func TestModelValidate(t *testing.T) {
	const features = 2
	if err := oneCut().Validate(features); err != nil {
		t.Fatalf("a sound model is rejected: %v", err)
	}
	for _, tt := range []struct {
		name  string
		spoil func(m *Model, tree *Tree)
		// want is the place and the reason the error must name.
		want string
	}{
		{"another objective", func(m *Model, _ *Tree) { m.Objective = "squared" }, "the objective is not logloss"},
		{"no objective", func(m *Model, _ *Tree) { m.Objective = "" }, "the objective is not logloss"},
		{"NaN in the base", func(m *Model, _ *Tree) { m.Base = math.NaN() }, "the base"},
		{"infinity in the base", func(m *Model, _ *Tree) { m.Base = math.Inf(-1) }, "the base"},
		{"no trees", func(m *Model, _ *Tree) { m.Trees = nil }, "no trees"},
		{"tree without nodes", func(_ *Model, tree *Tree) { *tree = Tree{} }, "tree 0: no nodes"},
		{"second tree is broken", func(m *Model, _ *Tree) { m.Trees = append(m.Trees, Tree{}) }, "tree 1: no nodes"},
		{"short feature", func(_ *Model, tree *Tree) { tree.Feature = tree.Feature[:2] }, "tree 0: arrays of different lengths"},
		{"short threshold", func(_ *Model, tree *Tree) { tree.Threshold = tree.Threshold[:2] }, "tree 0: arrays of different lengths"},
		{"short left", func(_ *Model, tree *Tree) { tree.Left = tree.Left[:2] }, "tree 0: arrays of different lengths"},
		{"short right", func(_ *Model, tree *Tree) { tree.Right = nil }, "tree 0: arrays of different lengths"},
		{"long value", func(_ *Model, tree *Tree) { tree.Value = append(tree.Value, 1) }, "tree 0: arrays of different lengths"},
		{"left child past the tree", func(_ *Model, tree *Tree) { tree.Left[0] = 3 }, "tree 0: node 0: child 3"},
		{"right child far past the tree", func(_ *Model, tree *Tree) { tree.Right[0] = math.MaxInt }, "tree 0: node 0: child"},
		{"negative child", func(_ *Model, tree *Tree) { tree.Left[0] = -1 }, "tree 0: node 0: child -1"},
		{"node is its own child", func(_ *Model, tree *Tree) { tree.Left[0] = 0 }, "tree 0: node 0: child 0"},
		{"child before its parent", func(_ *Model, tree *Tree) {
			tree.Feature[1], tree.Left[1], tree.Right[1] = 0, 2, 0
		}, "tree 0: node 1: child 0"},
		{"feature past the schema", func(_ *Model, tree *Tree) { tree.Feature[0] = features }, "tree 0: node 0: feature 2 of 2"},
		{"feature below a leaf", func(_ *Model, tree *Tree) { tree.Feature[2] = -2 }, "tree 0: node 2: feature -2"},
		{"NaN in a threshold", func(_ *Model, tree *Tree) { tree.Threshold[0] = math.NaN() }, "tree 0: node 0: the threshold"},
		{"infinity in a threshold", func(_ *Model, tree *Tree) { tree.Threshold[0] = math.Inf(1) }, "tree 0: node 0: the threshold"},
		{"NaN in a leaf", func(_ *Model, tree *Tree) { tree.Value[1] = math.NaN() }, "tree 0: node 1: the value"},
		{"infinity in a leaf", func(_ *Model, tree *Tree) { tree.Value[2] = math.Inf(-1) }, "tree 0: node 2: the value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			model := oneCut()
			tt.spoil(model, &model.Trees[0])
			err := model.Validate(features)
			if err == nil {
				t.Fatal("the broken model passed")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the error is %q, want it to name %q", err, tt.want)
			}
		})
	}
}

// Whatever the JSON is, the check ends without a panic, and a model that
// passed it scores any vector with a number.
func FuzzModelValidate(f *testing.F) {
	for _, seed := range []string{
		`{"objective":"logloss","base":-4.82,"trees":[{"feature":[0,-1,-1],"threshold":[4.5,0,0],"left":[1,0,0],"right":[2,0,0],"value":[0,3,-1]}]}`,
		`{"objective":"logloss","base":1e308,"trees":[{"feature":[-1],"threshold":[0],"left":[0],"right":[0],"value":[1.7e308]}]}`,
		`{"objective":"logloss","trees":[{"feature":[0,1,-1],"threshold":[1,1,0],"left":[1,0,0],"right":[2,2,0],"value":[0,0,1]}]}`,
		`{"objective":"logloss","trees":[{"feature":[0,-1,-1],"threshold":[4.5,0,0],"left":[7,0,0],"right":[-2,0,0],"value":[0,3,1]}]}`,
		`{"objective":"logloss","trees":[{"feature":[9,-1,-1],"threshold":[4.5,0,0],"left":[1,0,0],"right":[2,0,0],"value":[0,3,1]}]}`,
		`{"objective":"logloss","trees":[{"feature":[0,-1],"threshold":[4.5],"left":[],"value":null}]}`,
		`{"objective":"logloss","trees":[{}]}`,
		`{"objective":"logloss","trees":[]}`,
		`{"objective":"squared","trees":null}`,
		`null`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, text []byte) {
		const features = 2
		var model Model
		if json.Unmarshal(text, &model) != nil || model.Validate(features) != nil {
			return
		}
		for _, x := range [][]float64{nil, {0}, {5, -5}, {math.NaN(), math.Inf(1)}} {
			if score := model.Score(x); !(score >= 0 && score <= 1) {
				t.Fatalf("the score of %v is %v", x, score)
			}
		}
	})
}

func TestModelScore_allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	model, rows := trained(t)
	if got := testing.AllocsPerRun(1000, func() { model.Score(rows[0]) }); got != 0 {
		t.Errorf("a score takes %v allocations, want none", got)
	}
}

// trained is a model with the default parameters and the rows it learned from.
func trained(tb testing.TB) (*Model, [][]float64) {
	tb.Helper()
	train := noisySet(rand.New(rand.NewPCG(1, 0)), 3000, 10)
	model, _, err := Train(tb.Context(), train, Set{}, usual)
	if err != nil {
		tb.Fatal(err)
	}
	return model, train.Rows
}
