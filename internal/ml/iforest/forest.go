package iforest

import (
	"errors"
	"fmt"
	"math"
)

// Forest is a trained model. Its JSON is the form the model is kept in. A
// forest that did not come from Train is checked by Validate before the first
// Score. Nothing changes it after that, so any number of goroutines may score
// at once.
type Forest struct {
	// Sample is the number of rows a tree was built on.
	Sample int    `json:"sample"`
	Trees  []Tree `json:"trees"`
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
	// Size is the number of rows that ended in a leaf.
	Size []int `json:"size"`
}

// Score is how unusual a vector is, on the scale of the forest: about 0.5 for
// a usual one, closer to 1 for an unusual one. A feature the vector does not
// have, or has as NaN, sends it to the right.
func (f *Forest) Score(x []float64) float64 {
	total := 0.0
	for i := range f.Trees {
		total += f.Trees[i].path(x)
	}
	mean := total / float64(len(f.Trees))
	return math.Exp2(-mean / averagePath(f.Sample))
}

// path is the number of cuts it takes to isolate the vector: those of the tree
// and those the rows of the leaf would still need.
func (t *Tree) path(x []float64) float64 {
	node, depth := 0, 0
	for t.Feature[node] >= 0 {
		feature := t.Feature[node]
		if feature < len(x) && x[feature] < t.Threshold[node] {
			node = t.Left[node]
		} else {
			node = t.Right[node]
		}
		depth++
	}
	return float64(depth) + averagePath(t.Size[node])
}

// averagePath is the average length of the way to a leaf in a random tree of n
// rows.
func averagePath(n int) float64 {
	const eulerGamma = 0.5772156649
	switch {
	case n <= 1:
		return 0
	case n == 2:
		return 1
	}
	last := float64(n - 1)
	return 2*(math.Log(last)+eulerGamma) - 2*last/float64(n)
}

// Validate checks that a forest from outside can score vectors of the given
// number of features: every walk stays inside its tree and ends, every score
// is a number. It looks at the arrays and never walks a tree.
func (f *Forest) Validate(features int) error {
	// A tree of one row has no way to measure the scores by.
	if f.Sample < 2 {
		return fmt.Errorf("sample is %d, want 2 or more", f.Sample)
	}
	if len(f.Trees) == 0 {
		return errors.New("the forest has no trees")
	}
	for i := range f.Trees {
		if err := f.Trees[i].Validate(features); err != nil {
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
	if len(t.Threshold) != nodes || len(t.Left) != nodes || len(t.Right) != nodes || len(t.Size) != nodes {
		return fmt.Errorf("arrays of different lengths: feature %d, threshold %d, left %d, right %d, size %d",
			nodes, len(t.Threshold), len(t.Left), len(t.Right), len(t.Size))
	}
	for node, feature := range t.Feature {
		if feature < -1 || feature >= features {
			return fmt.Errorf("node %d: feature %d of %d", node, feature, features)
		}
		if math.IsNaN(t.Threshold[node]) || math.IsInf(t.Threshold[node], 0) {
			return fmt.Errorf("node %d: the threshold is not a finite number", node)
		}
		if feature == -1 {
			if t.Size[node] < 0 {
				return fmt.Errorf("node %d: the size is %d", node, t.Size[node])
			}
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
