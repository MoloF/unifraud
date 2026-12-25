package gbdt

import (
	"errors"
	"fmt"
	"math"
)

// Logloss is the only objective: the model predicts the probability of a
// positive row.
const Logloss = "logloss"

// Model is a trained model. Its JSON is the form the model is kept in. A model
// that did not come from Train is checked by Validate before the first Score.
// Nothing changes it after that, so any number of goroutines may score at once.
type Model struct {
	Objective string `json:"objective"`
	// Base is the sum the trees add to: the log-odds of a row before the first
	// tree.
	Base  float64 `json:"base"`
	Trees []Tree  `json:"trees"`
}

// Tree is a tree in flat arrays of one length: element i of each belongs to
// node i, node 0 is the root.
type Tree struct {
	// Feature is the place in the vector a node compares, -1 in a leaf.
	Feature []int `json:"feature"`
	// Threshold parts the rows: a row goes left when its value is below it.
	Threshold []float64 `json:"threshold"`
	// Left and Right are the children of a node, always after the node itself.
	Left  []int `json:"left"`
	Right []int `json:"right"`
	// Value is what a leaf adds to the sum.
	Value []float64 `json:"value"`
}

// Score is the probability that a vector is positive, from 0 to 1. A feature
// the vector does not have, or has as NaN, sends it to the right.
func (m *Model) Score(x []float64) float64 {
	sum := m.Base
	for i := range m.Trees {
		sum += m.Trees[i].leaf(x)
	}
	return probability(sum)
}

// leaf returns the value of the leaf the vector falls into.
func (t *Tree) leaf(x []float64) float64 {
	node := 0
	for t.Feature[node] >= 0 {
		feature := t.Feature[node]
		if feature < len(x) && x[feature] < t.Threshold[node] {
			node = t.Left[node]
		} else {
			node = t.Right[node]
		}
	}
	return t.Value[node]
}

func probability(logOdds float64) float64 {
	return 1 / (1 + math.Exp(-logOdds))
}

// Validate checks that a model from outside can score vectors of the given
// number of features: every walk stays inside its tree and ends, every score
// is a number. It looks at the arrays and never walks a tree.
func (m *Model) Validate(features int) error {
	if m.Objective != Logloss {
		return fmt.Errorf("the objective is not %s", Logloss)
	}
	if !finite(m.Base) {
		return errors.New("the base is not a finite number")
	}
	if len(m.Trees) == 0 {
		return errors.New("the model has no trees")
	}
	for i := range m.Trees {
		if err := m.Trees[i].Validate(features); err != nil {
			return fmt.Errorf("tree %d: %w", i, err)
		}
	}
	return nil
}

// Validate checks one tree the way Validate of the whole does: a reader of a long
// list can stop at the first tree that is wrong.
func (t *Tree) Validate(features int) error {
	nodes := len(t.Feature)
	if nodes == 0 {
		return errors.New("no nodes")
	}
	if len(t.Threshold) != nodes || len(t.Left) != nodes || len(t.Right) != nodes || len(t.Value) != nodes {
		return fmt.Errorf("arrays of different lengths: feature %d, threshold %d, left %d, right %d, value %d",
			nodes, len(t.Threshold), len(t.Left), len(t.Right), len(t.Value))
	}
	for node, feature := range t.Feature {
		if feature < -1 || feature >= features {
			return fmt.Errorf("node %d: feature %d of %d", node, feature, features)
		}
		if !finite(t.Threshold[node]) {
			return fmt.Errorf("node %d: the threshold is not a finite number", node)
		}
		if !finite(t.Value[node]) {
			return fmt.Errorf("node %d: the value is not a finite number", node)
		}
		if feature == -1 {
			continue
		}
		// A child after its parent makes every walk end.
		for _, child := range [2]int{t.Left[node], t.Right[node]} {
			if child <= node || child >= nodes {
				return fmt.Errorf("node %d: child %d, want one from %d to %d", node, child, node+1, nodes-1)
			}
		}
	}
	return nil
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
