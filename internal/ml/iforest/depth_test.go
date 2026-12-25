package iforest

import (
	"math"
	"math/bits"
	"math/rand/v2"
	"testing"
)

// A node is cut while it has different rows and the depth is under ceil(log2(sample)): no
// leaf above the last level has more than one row of a cloud, where no two are the same.
// Shallower trees would still tell the farthest rows, and nothing else.
func TestTrain_cutsToTheEnd(t *testing.T) {
	for _, sample := range []int{2, 3, 4, 5, 100, 256, 257} {
		forest, err := Train(t.Context(), cloud(rand.New(rand.NewPCG(11, 0)), 1000, 3), Params{Trees: 25, Sample: sample, Seed: 1})
		if err != nil {
			t.Fatal(err)
		}
		last := int(math.Ceil(math.Log2(float64(sample))))
		if last != bits.Len(uint(sample-1)) {
			t.Fatalf("the depth for %d rows is %d by one way and %d by another", sample, last, bits.Len(uint(sample-1)))
		}
		deepest := 0
		for i, tree := range forest.Trees {
			depths := make([]int, len(tree.Feature))
			for node, feature := range tree.Feature {
				if feature >= 0 {
					depths[tree.Left[node]], depths[tree.Right[node]] = depths[node]+1, depths[node]+1
					continue
				}
				deepest = max(deepest, depths[node])
				if depths[node] < last && tree.Size[node] != 1 {
					t.Fatalf("sample %d, tree %d: a leaf at the depth %d of %d has %d rows", sample, i, depths[node], last, tree.Size[node])
				}
			}
		}
		if deepest != last {
			t.Errorf("sample %d: the deepest leaf is at %d, want %d", sample, deepest, last)
		}
	}
}
