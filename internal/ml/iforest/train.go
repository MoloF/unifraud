package iforest

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
)

// Params are the parameters of the training. They come from a checked config
// and have no defaults here.
type Params struct {
	// Trees is the number of trees.
	Trees int
	// Sample is the number of rows a tree is built on, all of them when there
	// are fewer.
	Sample int
	// Seed starts the random numbers: the same rows and the same seed give the
	// same forest.
	Seed int
	// MaxNodes is the most nodes the trees may have together; 0 sets no limit. A
	// bigger forest is an error: without the limit the number of trees alone could
	// ask for more memory than there is.
	MaxNodes int
}

// Train builds a forest on rows of one length. It runs in the goroutine of the
// caller, looks at the context before every tree and keeps no reference to the
// rows.
func Train(ctx context.Context, rows [][]float64, params Params) (*Forest, error) {
	if err := check(rows); err != nil {
		return nil, fmt.Errorf("train an isolation forest: %w", err)
	}
	sample := min(params.Sample, len(rows))
	// The depth of a balanced tree of the sample. Usual rows would only be cut
	// further below it, and their way is already long.
	maxDepth := bits.Len(uint(sample - 1))
	rng := rand.New(rand.NewPCG(uint64(params.Seed), 0))
	forest := &Forest{Sample: sample}
	nodes := 0
	for range params.Trees {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("train an isolation forest: %w", err)
		}
		forest.Trees = append(forest.Trees, grow(rng, pick(rng, rows, sample), maxDepth))
		nodes += len(forest.Trees[len(forest.Trees)-1].Feature)
		if params.MaxNodes > 0 && nodes > params.MaxNodes {
			return nil, fmt.Errorf("train an isolation forest: the first %d trees of %d have more than %d nodes", len(forest.Trees), params.Trees, params.MaxNodes)
		}
	}
	return forest, nil
}

func check(rows [][]float64) error {
	if len(rows) < 2 {
		return fmt.Errorf("%d rows, want 2 or more", len(rows))
	}
	for i, row := range rows {
		if len(row) != len(rows[0]) {
			return fmt.Errorf("row %d has %d features, row 0 has %d", i, len(row), len(rows[0]))
		}
		for feature, value := range row {
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return fmt.Errorf("row %d: feature %d is not a finite number", i, feature)
			}
		}
	}
	return nil
}

// pick takes a random sample of the rows without replacement: any set of this
// size is as likely as any other.
func pick(rng *rand.Rand, rows [][]float64, sample int) [][]float64 {
	picked := make([][]float64, 0, sample)
	for i, row := range rows {
		if rng.IntN(len(rows)-i) < sample-len(picked) {
			picked = append(picked, row)
		}
	}
	return picked
}

// grow builds a tree on the rows and changes their order: the rows of a node
// always lie side by side. The nodes are numbered as they are cut, level by
// level, so a child comes after its parent.
func grow(rng *rand.Rand, rows [][]float64, maxDepth int) Tree {
	type span struct{ from, to, depth int }
	var tree Tree
	nodes := []span{{0, len(rows), 0}}
	for node := 0; node < len(nodes); node++ {
		from, to, depth := nodes[node].from, nodes[node].to, nodes[node].depth
		feature, threshold := -1, 0.0
		if depth < maxDepth {
			feature, threshold = randomCut(rng, rows[from:to])
		}
		if feature < 0 {
			tree.add(-1, 0, 0, 0, to-from)
			continue
		}
		middle := from + partition(rows[from:to], feature, threshold)
		left := len(nodes)
		nodes = append(nodes, span{from, middle, depth + 1}, span{middle, to, depth + 1})
		tree.add(feature, threshold, left, left+1, 0)
	}
	return tree
}

func (t *Tree) add(feature int, threshold float64, left, right, size int) {
	t.Feature = append(t.Feature, feature)
	t.Threshold = append(t.Threshold, threshold)
	t.Left = append(t.Left, left)
	t.Right = append(t.Right, right)
	t.Size = append(t.Size, size)
}

// randomCut chooses a feature among those that differ between the rows and a
// threshold between its minimum and its maximum. The feature is -1 when all
// the rows are the same.
func randomCut(rng *rand.Rand, rows [][]float64) (int, float64) {
	low, high := append([]float64(nil), rows[0]...), append([]float64(nil), rows[0]...)
	for _, row := range rows[1:] {
		for feature, value := range row {
			low[feature] = min(low[feature], value)
			high[feature] = max(high[feature], value)
		}
	}
	var differ []int
	for feature := range low {
		if low[feature] < high[feature] {
			differ = append(differ, feature)
		}
	}
	if len(differ) == 0 {
		return -1, 0
	}
	feature := differ[rng.IntN(len(differ))]
	return feature, between(low[feature], high[feature], rng.Float64())
}

// between returns the point at a share of the way from low to high. It is
// above low and not above high, so a cut there leaves rows on both sides.
func between(low, high, share float64) float64 {
	// The halves keep the distance finite between values of any size.
	point := 2 * (low/2 + share*(high/2-low/2))
	return min(max(point, math.Nextafter(low, high)), high)
}

// partition moves the rows below the threshold to the front and returns their
// number.
func partition(rows [][]float64, feature int, threshold float64) int {
	below := 0
	for i := range rows {
		if rows[i][feature] < threshold {
			rows[below], rows[i] = rows[i], rows[below]
			below++
		}
	}
	return below
}
